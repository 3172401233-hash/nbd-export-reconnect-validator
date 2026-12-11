"""End-to-end replay of the reported rolling-upgrade incident."""

import time
import unittest

from nbd_service import (
    NbdClient,
    NbdServer,
    RequestUndecided,
    StaleGeneration,
    Volume,
)


BLOCK = 4096


class RollingUpgradeScenarioTest(unittest.TestCase):
    def test_full_incident_scenario(self):
        server = NbdServer()
        server.create_export("vol", BLOCK * 4)

        # Two connections on the old (generation 0) service.
        client_a = NbdClient(server, client_id="tenant-a")
        conn_a = client_a.open("vol")
        conn_b = client_a.open("vol")
        stale_token_a = conn_a.token
        stale_token_b = conn_b.token

        # 1. A write succeeds on the old service.
        write_reply = conn_a.write(0, b"durable" + b"\x00" * (BLOCK - 7))
        self.assertTrue(write_reply.ok)

        # 2. A flush lands on the old service's media but the reply is lost
        #    because the client disconnects before confirmation.
        old_volume = server.volume("vol")
        old_volume.inject_undecided_flush()
        flush_request_id = conn_a._next_request_id()
        with self.assertRaises(RequestUndecided):
            server.flush(conn_a.token, flush_request_id)
        # The flush actually reached the old media.
        self.assertFalse(old_volume.flush_pending())

        # 3. Rolling upgrade lands within the 3-second switch budget; the new
        #    service serves a fresh volume under the same export name.
        new_volume = Volume(BLOCK * 8)
        start = time.perf_counter()
        new_generation = server.rollover("vol", BLOCK * 8, new_volume)
        self.assertLess(time.perf_counter() - start, 3.0)
        self.assertEqual(new_generation, 1)

        # 4. Multiple connections reconnect to the updated export.
        conn_a.reconnect()
        conn_b.reconnect()
        self.assertEqual(conn_a.generation_id, 1)

        # 5. A late old-connection write using the OLD device size is fenced.
        with self.assertRaises(StaleGeneration):
            server.write(
                stale_token_a, 99, BLOCK * 6,
                b"evil" + b"\x00" * (BLOCK - 4),
            )
        self.assertEqual(new_volume.read(BLOCK * 6, BLOCK), b"\x00" * BLOCK)

        # 6. The lost flush is retried on the new service. The flush already
        #    made the old generation's data durable, and flushes are barriers:
        #    the retry is acknowledged as a no-op success rather than lost or
        #    surfaced as a fake media error. The new volume is never flushed by
        #    a stale request id.
        self.assertTrue(server.flush(conn_a.token, flush_request_id))
        self.assertEqual(new_volume.flushes, 0)

        # 7. The other old connection sends a late disconnect: it must not
        #    remove the new client's export.
        with self.assertRaises(StaleGeneration):
            server.disconnect(stale_token_b)
        self.assertTrue(server.export_exists("vol"))

        # 8. New-generation I/O works, including the larger device geometry.
        reply = conn_b.write(BLOCK * 7, b"fresh" + b"\x00" * (BLOCK - 5))
        self.assertTrue(reply.ok)
        self.assertEqual(reply.generation_id, 1)
        self.assertTrue(
            new_volume.read(BLOCK * 7, BLOCK).startswith(b"fresh")
        )

    def test_client_automatic_retry_after_rollover(self):
        server = NbdServer()
        server.create_export("vol", BLOCK * 2)
        client = NbdClient(server, client_id="c1")
        conn = client.open("vol")
        server.rollover("vol", BLOCK * 2)
        # High-level call transparently reconnects and completes on the new
        # generation without losing the client's request sequence.
        reply = conn.write(0, b"auto" + b"\x00" * (BLOCK - 4))
        self.assertTrue(reply.ok)
        self.assertEqual(reply.generation_id, 1)


if __name__ == "__main__":
    unittest.main()

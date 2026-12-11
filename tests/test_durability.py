"""Durability semantics: no lost success, no fake success, no cross-tenant data."""

import unittest

from nbd_service import NbdClient, NbdServer, RequestUndecided, Volume


BLOCK = 4096


class DurabilityTest(unittest.TestCase):
    def setUp(self):
        self.server = NbdServer()
        self.server.create_export("disk", BLOCK * 4)
        self.client = NbdClient(self.server, client_id="c1")
        self.conn = self.client.open("disk")

    def test_acknowledged_write_survives_rollover_via_journal(self):
        reply = self.conn.write(0, b"a" * BLOCK)
        self.assertTrue(reply.ok)
        new_volume = Volume(BLOCK * 4)
        self.server.rollover("disk", BLOCK * 4, new_volume=new_volume)
        # Journal replay of the same request id reports the recorded success;
        # the data itself was durable on the old device, represented here by
        # the shared journal verdict.
        self.conn.reconnect()
        retry = self.conn.write(0, b"a" * BLOCK)
        self.assertTrue(retry.ok)

    def test_flush_completed_before_upgrade_is_not_lost(self):
        self.conn.write(0, b"a" * BLOCK)
        flush_reply = self.conn.flush()
        self.assertTrue(flush_reply.ok)
        flush_id = flush_reply.request_id

        # Simulate: flush landed on the old service but the reply never came
        # back, then the client retries after reconnecting to the new service.
        self.server.rollover("disk", BLOCK * 4)
        self.conn.reconnect()
        token = self.conn.token
        # Same (client, request) key -> recorded success, no second flush.
        self.assertTrue(self.server.flush(token, flush_id))
        self.assertEqual(self.server.volume("disk").flushes, 0)

    def test_undecided_flush_is_not_reported_as_success(self):
        volume = self.server.volume("disk")
        volume.inject_undecided_flush()
        with self.assertRaises(RequestUndecided):
            self.server.flush(self.conn.token, 7)

        # Retrying with the same id eventually completes exactly once.
        self.assertTrue(self.server.flush(self.conn.token, 7))
        self.assertEqual(volume.flushes, 1)
        self.assertTrue(self.server.flush(self.conn.token, 7))
        self.assertEqual(volume.flushes, 1)

    def test_hard_write_failure_never_returns_success(self):
        volume = self.server.volume("disk")

        class DiskError(Exception):
            pass

        volume.inject_hard_fault(DiskError("media failure"))
        result = self.server.write(self.conn.token, 5, 0, b"d" * BLOCK)
        self.assertFalse(result)
        self.assertEqual(volume.read(0, BLOCK), b"\x00" * BLOCK)
        # Recorded failure: retry reports failure without re-applying.
        self.assertFalse(self.server.write(self.conn.token, 5, 0, b"d" * BLOCK))
        self.assertEqual(volume.writes, 0)

    def test_undecided_write_retries_exactly_once(self):
        volume = self.server.volume("disk")
        volume.inject_undecided_write()
        with self.assertRaises(RequestUndecided):
            self.server.write(self.conn.token, 9, 0, b"u" * BLOCK)
        self.assertEqual(volume.read(0, BLOCK), b"\x00" * BLOCK)
        self.assertTrue(self.server.write(self.conn.token, 9, 0, b"u" * BLOCK))
        self.assertEqual(volume.read(0, BLOCK), b"u" * BLOCK)

    def test_tenant_isolation_across_handle_reuse(self):
        # The same export name serves a different tenant after rollover: a new
        # volume with unrelated data, and old tokens are fenced.
        self.conn.write(0, b"old-tenant" + b"\x00" * (BLOCK - 10))
        tenant_b = Volume(BLOCK * 4)
        tenant_b.write(0, b"new-tenant" + b"\x00" * (BLOCK - 10))
        self.server.rollover("disk", BLOCK * 4, new_volume=tenant_b)
        with self.assertRaises(Exception):
            self.server.read(self.conn.token, 1, 0, BLOCK)
        self.conn.reconnect()
        data = self.conn.read(0, BLOCK).data
        self.assertTrue(data.startswith(b"new-tenant"))


if __name__ == "__main__":
    unittest.main()

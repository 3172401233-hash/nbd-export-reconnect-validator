"""Exactly-once semantics via the durable journal."""

import threading
import unittest

from nbd_service import NbdClient, NbdServer


BLOCK = 4096


class IdempotencyTest(unittest.TestCase):
    def setUp(self):
        self.server = NbdServer()
        self.server.create_export("disk", BLOCK * 4)
        self.conn = NbdClient(self.server, client_id="c1").open("disk")

    def test_write_retry_applied_at_most_once(self):
        self.assertTrue(self.server.write(self.conn.token, 1, 0, b"a" * BLOCK))
        volume = self.server.volume("disk")
        before = volume.writes
        for _ in range(5):
            self.assertTrue(self.server.write(self.conn.token, 1, 0, b"a" * BLOCK))
        self.assertEqual(volume.writes, before)

    def test_trim_retry_applied_at_most_once(self):
        self.server.write(self.conn.token, 1, 0, b"a" * BLOCK)
        self.assertTrue(self.server.trim(self.conn.token, 2, 0, BLOCK))
        volume = self.server.volume("disk")
        self.assertEqual(volume.trims, 1)
        for _ in range(3):
            self.assertTrue(self.server.trim(self.conn.token, 2, 0, BLOCK))
        self.assertEqual(volume.trims, 1)

    def test_flush_retry_does_not_reflush(self):
        self.assertTrue(self.server.flush(self.conn.token, 3))
        for _ in range(4):
            self.assertTrue(self.server.flush(self.conn.token, 3))
        self.assertEqual(self.server.volume("disk").flushes, 1)

    def test_distinct_request_ids_are_independent(self):
        self.assertTrue(self.server.write(self.conn.token, 1, 0, b"a" * BLOCK))
        self.assertTrue(self.server.write(self.conn.token, 2, BLOCK, b"b" * BLOCK))
        self.assertEqual(self.server.volume("disk").writes, 2)

    def test_distinct_clients_same_request_id_are_independent(self):
        other = NbdClient(self.server, client_id="c2").open("disk")
        self.assertTrue(self.server.write(self.conn.token, 1, 0, b"a" * BLOCK))
        self.assertTrue(self.server.write(other.token, 1, BLOCK, b"b" * BLOCK))
        volume = self.server.volume("disk")
        self.assertEqual(volume.writes, 2)
        self.assertEqual(volume.read(0, BLOCK), b"a" * BLOCK)
        self.assertEqual(volume.read(BLOCK, BLOCK), b"b" * BLOCK)

    def test_concurrent_duplicate_requests_resolve_once(self):
        errors = []
        results = []

        def worker():
            try:
                results.append(
                    self.server.write(self.conn.token, 42, 0, b"z" * BLOCK)
                )
            except Exception as exc:  # pragma: no cover - debugging aid
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 8)
        self.assertTrue(all(results))
        self.assertEqual(self.server.volume("disk").writes, 1)
        self.assertEqual(self.server.journal_size("disk"), 1)


if __name__ == "__main__":
    unittest.main()

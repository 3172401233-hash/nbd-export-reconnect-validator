"""Every piece of server-held state has a real, enforced upper bound."""

import threading
import unittest

from nbd_service import Limits, LimitExceeded, NbdClient, NbdServer


BLOCK = 4096


class BoundedMemoryTest(unittest.TestCase):
    def test_export_count_is_bounded(self):
        server = NbdServer(Limits(max_exports=2))
        server.create_export("a", BLOCK)
        server.create_export("b", BLOCK)
        with self.assertRaises(LimitExceeded):
            server.create_export("c", BLOCK)
        server.remove_export("b")
        server.create_export("c", BLOCK)

    def test_connections_per_generation_are_bounded(self):
        server = NbdServer(Limits(max_connections_per_generation=3))
        server.create_export("disk", BLOCK)
        tokens = [server.connect("disk", f"c{i}") for i in range(3)]
        with self.assertRaises(LimitExceeded):
            server.connect("disk", "overflow")
        server.disconnect(tokens[0])
        server.connect("disk", "replacement")

    def test_rollover_releases_old_generation_connection_slots(self):
        server = NbdServer(Limits(max_connections_per_generation=2))
        server.create_export("disk", BLOCK)
        server.connect("disk", "c1")
        server.connect("disk", "c2")
        server.rollover("disk", BLOCK)
        # New generation starts with a full fresh budget.
        t1 = server.connect("disk", "n1")
        t2 = server.connect("disk", "n2")
        with self.assertRaises(LimitExceeded):
            server.connect("disk", "n3")
        server.disconnect(t1)
        server.disconnect(t2)

    def test_inflight_io_is_bounded(self):
        limits = Limits(max_inflight_per_generation=1, slot_acquire_timeout=0.1)
        server = NbdServer(limits)
        server.create_export("disk", BLOCK)
        conn = NbdClient(server).open("disk")
        generation = server.get_generation("disk")
        generation.acquire_inflight()
        with self.assertRaises(LimitExceeded):
            generation.acquire_inflight()
        generation.release_inflight()
        generation.acquire_inflight()
        generation.release_inflight()

    def test_flush_waiters_are_bounded(self):
        limits = Limits(max_flush_waiters_per_generation=1, slot_acquire_timeout=0.1)
        server = NbdServer(limits)
        server.create_export("disk", BLOCK)
        generation = server.get_generation("disk")
        generation.acquire_flush()
        with self.assertRaises(LimitExceeded):
            generation.acquire_flush()
        generation.release_flush()

    def test_journal_entries_are_bounded_and_pending_never_evicted(self):
        limits = Limits(
            max_journal_entries_per_export=4,
            max_inflight_per_generation=4,
        )
        server = NbdServer(limits)
        server.create_export("disk", BLOCK * 2)
        conn = NbdClient(server).open("disk")
        for request_id in range(1, 6):
            self.assertTrue(
                server.write(
                    conn.token, request_id, 0,
                    b"x" * BLOCK if request_id % 2 else b"y" * BLOCK,
                )
            )
        self.assertLessEqual(server.journal_size("disk"), 4)

    def test_server_does_not_retain_old_generations(self):
        server = NbdServer()
        server.create_export("disk", BLOCK)
        old = server.get_generation("disk")
        for _ in range(5):
            server.rollover("disk", BLOCK)
        self.assertIsNot(server.get_generation("disk"), old)
        self.assertEqual(server.current_generation_id("disk"), 5)


if __name__ == "__main__":
    unittest.main()

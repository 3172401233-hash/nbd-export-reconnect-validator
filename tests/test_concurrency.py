"""Concurrency: unaffected exports keep serving; upgrades are race-free."""

import threading
import time
import unittest

from nbd_service import NbdClient, NbdServer, StaleGeneration


BLOCK = 4096


class ConcurrencyTest(unittest.TestCase):
    def setUp(self):
        self.server = NbdServer()
        self.server.create_export("rolling", BLOCK * 4)
        self.server.create_export("steady", BLOCK * 4)

    def test_unaffected_export_serves_throughout_rollover(self):
        steady = NbdClient(self.server, client_id="steady").open("steady")
        errors = []
        stop = threading.Event()

        def traffic():
            request_id = 0
            while not stop.is_set():
                request_id += 1
                try:
                    reply = steady.write(0, request_id.to_bytes(2, "big")
                                         + b"\x00" * (BLOCK - 2))
                    if not reply.ok:
                        errors.append("not ok")
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

        worker = threading.Thread(target=traffic)
        worker.start()
        for generation in range(1, 6):
            self.server.rollover("rolling", BLOCK * 4)
        stop.set()
        worker.join()
        self.assertEqual(errors, [])
        self.assertEqual(self.server.current_generation_id("rolling"), 5)
        self.assertEqual(self.server.current_generation_id("steady"), 0)

    def test_requests_in_flight_during_rollover_are_fenced(self):
        conn = NbdClient(self.server, client_id="c1").open("rolling")
        observed = []
        ready = threading.Event()
        proceed = threading.Event()

        def stale_writer():
            request_id = 0
            for request_id in range(1, 101):
                self.server.write(
                    conn.token, request_id, 0, b"s" * BLOCK,
                )
            ready.set()
            proceed.wait(timeout=2.0)
            # Rollover has happened: these must all be fenced.
            for request_id in range(101, 120):
                try:
                    self.server.write(
                        conn.token, request_id, 0, b"s" * BLOCK,
                    )
                except StaleGeneration:
                    observed.append("fenced")

        thread = threading.Thread(target=stale_writer)
        thread.start()
        ready.wait(timeout=2.0)
        self.server.rollover("rolling", BLOCK * 4)
        proceed.set()
        thread.join()
        self.assertIn("fenced", observed)
        # New volume untouched by any stale write.
        self.assertEqual(
            self.server.volume("rolling").read(0, BLOCK), b"\x00" * BLOCK
        )

    def test_reconnecting_clients_all_progress_after_rollover(self):
        clients = [
            NbdClient(self.server, client_id=f"c{i}").open("rolling")
            for i in range(4)
        ]
        self.server.rollover("rolling", BLOCK * 4)
        barrier = threading.Barrier(len(clients))
        errors = []

        def worker(connection, index):
            try:
                barrier.wait()
                connection.reconnect()
                reply = connection.write(0, bytes([index]) * BLOCK)
                self.assertTrue(reply.ok)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(conn, i))
            for i, conn in enumerate(clients)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(self.server.connection_count("rolling"), 4)

    def test_repeated_rollovers_keep_invariants(self):
        conn = NbdClient(self.server, client_id="c1").open("rolling")
        for generation in range(1, 11):
            self.server.rollover("rolling", BLOCK * 4)
            with self.assertRaises(StaleGeneration):
                self.server.read(conn.token, 1, 0, BLOCK)
            conn.reconnect()
            self.assertTrue(conn.read(0, BLOCK).ok)
        self.assertEqual(self.server.current_generation_id("rolling"), 10)


if __name__ == "__main__":
    unittest.main()

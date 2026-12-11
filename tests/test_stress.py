"""High-concurrency stress: mixed I/O interleaved with repeated rollovers."""

import threading
import unittest

from nbd_service import NbdClient, NbdServer, StaleGeneration


BLOCK = 4096


class StressTest(unittest.TestCase):
    def test_mixed_io_across_repeated_generations(self):
        server = NbdServer()
        server.create_export("hot", BLOCK * 16)
        server.create_export("cold", BLOCK * 16)
        clients = [
            NbdClient(server, client_id=f"c{i}").open("hot")
            for i in range(6)
        ]
        cold = NbdClient(server, client_id="cold").open("cold")
        errors = []
        stop = threading.Event()

        def traffic(connection):
            request_id = 0
            while not stop.is_set():
                request_id += 1
                try:
                    reply = connection.write(
                        (request_id % 16) * BLOCK,
                        bytes([request_id % 256]) * BLOCK,
                    )
                    if not reply.ok:
                        errors.append("negative success")
                    connection.flush()
                except StaleGeneration:
                    connection.reconnect()
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

        def upgrades():
            for _ in range(8):
                server.rollover("hot", BLOCK * 16)

        def cold_traffic():
            for request_id in range(200):
                cold.write((request_id % 4) * BLOCK, b"c" * BLOCK)

        workers = [threading.Thread(target=traffic, args=(c,)) for c in clients]
        for worker in workers:
            worker.start()
        cold_worker = threading.Thread(target=cold_traffic)
        cold_worker.start()
        upgrade_worker = threading.Thread(target=upgrades)
        upgrade_worker.start()
        upgrade_worker.join()
        stop.set()
        for worker in workers:
            worker.join()
        cold_worker.join()

        self.assertEqual(errors, [])
        self.assertEqual(server.current_generation_id("hot"), 8)
        # Unaffected export never changed generation and served every request.
        self.assertEqual(server.current_generation_id("cold"), 0)
        self.assertEqual(server.volume("cold").writes, 200)
        # Bounded state never exceeded the configured ceiling.
        self.assertLessEqual(
            server.connection_count("hot"),
            server.limits.max_connections_per_generation,
        )


if __name__ == "__main__":
    unittest.main()

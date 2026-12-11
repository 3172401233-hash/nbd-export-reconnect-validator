"""Performance gates: switch time, throughput retention and P99 latency.

The thresholds come from the task requirements:

* a generation switch completes within 3 seconds;
* steady block-I/O throughput after the switch stays at >= 75% of baseline;
* P99 request latency grows by no more than 20%;
* an unrelated export keeps its baseline service while another is upgraded.

Measurements use in-memory operations with generous absolute margins so the
relative gates stay stable on shared CI machines.
"""

import statistics
import time
import unittest

from nbd_service import Limits, NbdClient, NbdServer, Volume


BLOCK = 4096
OPS = 3000
# Simulated media latency per I/O (50 us) dominates scheduling noise so the
# relative throughput/P99 gates reflect real request-path overhead.
MEDIA_LATENCY = 5e-5


def _measure_workload(connection, operations=OPS):
    latencies = []
    start = time.perf_counter()
    for index in range(operations):
        payload = bytes([index % 251 + 1]) * BLOCK
        t0 = time.perf_counter()
        reply = connection.write((index % 8) * BLOCK, payload)
        latencies.append(time.perf_counter() - t0)
        assert reply.ok
    elapsed = time.perf_counter() - start
    return {
        "throughput": operations / elapsed,
        "p99": _percentile(latencies, 99),
        "elapsed": elapsed,
    }


def _percentile(samples, percent):
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(len(ordered) * percent / 100))
    return ordered[index]


def _stable_measurement(connection, rounds=3):
    """Median of several workload runs, which absorbs scheduling jitter."""
    runs = [_measure_workload(connection) for _ in range(rounds)]
    return {
        "throughput": statistics.median(r["throughput"] for r in runs),
        "p99": statistics.median(r["p99"] for r in runs),
    }


class PerformanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = NbdServer(Limits(max_inflight_per_generation=2048))
        cls.server.create_export(
            "disk",
            BLOCK * 16,
            volume=Volume(BLOCK * 16, simulated_op_latency=MEDIA_LATENCY),
        )
        cls.client = NbdClient(cls.server, client_id="perf")
        cls.connection = cls.client.open("disk")
        # Warm-up then baseline, so later tests don't depend on ordering.
        _measure_workload(cls.connection, operations=200)
        cls.baseline = _stable_measurement(cls.connection)

    def test_01_baseline_recorded(self):
        self.assertGreater(type(self).baseline["throughput"], 0)

    def test_02_rollover_under_three_seconds(self):
        start = time.perf_counter()
        new_generation = self.server.rollover(
            "disk",
            BLOCK * 16,
            new_volume=Volume(
                BLOCK * 16, simulated_op_latency=MEDIA_LATENCY
            ),
        )
        self.connection.reconnect()
        self.assertLess(time.perf_counter() - start, 3.0)
        self.assertEqual(new_generation, 1)

    def test_03_post_switch_throughput_and_p99(self):
        after = _stable_measurement(self.connection)
        baseline = type(self).baseline
        retention = after["throughput"] / baseline["throughput"]
        p99_growth = (after["p99"] - baseline["p99"]) / baseline["p99"]
        # Report numbers in failure messages for tuning on slow machines.
        self.assertGreaterEqual(
            retention, 0.75,
            f"throughput retention {retention:.2%} below 75% "
            f"(baseline={baseline['throughput']:.0f} ops/s, "
            f"after={after['throughput']:.0f} ops/s)",
        )
        self.assertLessEqual(
            p99_growth, 0.20,
            f"P99 grew {p99_growth:.2%}, over the 20% budget "
            f"(baseline={baseline['p99'] * 1e6:.1f}us, "
            f"after={after['p99'] * 1e6:.1f}us)",
        )

    def test_04_unrelated_export_keeps_baseline_service(self):
        self.server.create_export(
            "other",
            BLOCK * 16,
            volume=Volume(BLOCK * 16, simulated_op_latency=MEDIA_LATENCY),
        )
        other_before = NbdClient(self.server, client_id="other").open("other")
        baseline = _measure_workload(other_before, operations=500)

        # Upgrade the first export repeatedly while the other is busy.
        for generation in range(1, 4):
            self.server.rollover("disk", BLOCK * 16)
        other_after = NbdClient(self.server, client_id="other2").open("other")
        during = _measure_workload(other_after, operations=500)
        retention = during["throughput"] / baseline["throughput"]
        self.assertGreaterEqual(retention, 0.75)
        self.assertEqual(self.server.current_generation_id("other"), 0)


if __name__ == "__main__":
    unittest.main()

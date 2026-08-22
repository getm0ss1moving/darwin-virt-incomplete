#!/usr/bin/env python3
"""Offline regression tests for the data-parallel HIL runner."""

from __future__ import annotations

import importlib.util
import sys
import threading
import time
import unittest
from pathlib import Path


RUNNER = Path(__file__).with_name("hil_data_parallel_throughput.py")
SPEC = importlib.util.spec_from_file_location("hil_data_parallel_throughput", RUNNER)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class FakeClient:
    def __init__(self, output: list[list[int]], delay_s: float = 0.02) -> None:
        self.output = output
        self.delay_s = delay_s
        self.calls: list[tuple[str, int, int]] = []
        self.lock = threading.Lock()

    def task_input_spike(self, ticks, task_id, time):
        with self.lock:
            self.calls.append(("input", task_id, len(ticks)))
        time_module.sleep(self.delay_s)
        return task_id + 100

    def task_output_spike(self, task_id, data_id):
        with self.lock:
            self.calls.append(("output", task_id, data_id))
        time_module.sleep(self.delay_s)
        return self.output


time_module = time


class DataParallelRunnerTest(unittest.TestCase):
    def test_percentiles_and_summary(self) -> None:
        values = [1.0, 2.0, 3.0, 4.0]
        self.assertEqual(MODULE.percentile(values, 0.0), 1.0)
        self.assertEqual(MODULE.percentile(values, 1.0), 4.0)
        self.assertAlmostEqual(MODULE.percentile(values, 0.5), 2.5)
        summary = MODULE.latency_summary(values)
        self.assertEqual(summary["mean_ms"], 2.5)
        self.assertLessEqual(summary["p95_ms"], summary["p99_ms"])

    def test_builtin_inputs_are_distinct_and_deterministic(self) -> None:
        dense = MODULE.build_builtin_ticks("dense", 8, 1, 2)
        alternating = MODULE.build_builtin_ticks("alternating", 8, 1, 2)
        self.assertNotEqual(dense, alternating)
        self.assertNotEqual(MODULE.ticks_digest(dense), MODULE.ticks_digest(alternating))
        self.assertEqual(sum(map(len, dense)), 16)
        self.assertEqual(sum(map(len, alternating)), 8)

    def test_dp_pair_overlaps_clients_and_keeps_outputs_separate(self) -> None:
        clients = (FakeClient([[11]]), FakeClient([[22]]))
        ticks = (
            MODULE.build_builtin_ticks("dense", 4, 1, 2),
            MODULE.build_builtin_ticks("alternating", 4, 1, 2),
        )
        serial = MODULE.run_serial_pair(clients, (1, 2), ticks)
        parallel = MODULE.run_dp_pair(clients, (1, 2), ticks)
        self.assertLess(parallel["pair_ms"], serial["pair_ms"] * 0.75)
        self.assertEqual(parallel["tasks"][0]["output"], [[11]])
        self.assertEqual(parallel["tasks"][1]["output"], [[22]])
        summary = MODULE.summarize_runs([parallel])
        self.assertGreater(summary["aggregate_samples_per_s"], 0.0)

    def test_cli_rejects_a_window_over_64_writes(self) -> None:
        original = sys.argv
        sys.argv = [
            str(RUNNER),
            "--model", "/tmp/model",
            "--repeats", "7",
            "--output", "/tmp/report.json",
        ]
        try:
            with self.assertRaises(SystemExit):
                MODULE.parse_args()
        finally:
            sys.argv = original


if __name__ == "__main__":
    unittest.main()

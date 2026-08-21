#!/usr/bin/env python3
"""Offline regression tests for the TickDomain bulk 2x HIL runner."""

import importlib.util
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).with_name("hil_tick_domain_bulk_2x.py")
SPEC = importlib.util.spec_from_file_location("hil_tick_domain_bulk_2x", MODULE_PATH)
assert SPEC and SPEC.loader
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class TickDomainBulk2xTests(unittest.TestCase):
    def test_member_window_uses_different_equal_length_streams(self) -> None:
        inputs = MODULE.member_window(8)
        self.assertEqual(len(inputs[MODULE.MEMBER_A]), 8)
        self.assertEqual(len(inputs[MODULE.MEMBER_B]), 8)
        self.assertNotEqual(inputs[MODULE.MEMBER_A], inputs[MODULE.MEMBER_B])
        self.assertTrue(all(tick == [0, 1024] for tick in inputs[MODULE.MEMBER_A]))
        self.assertEqual(inputs[MODULE.MEMBER_B][0], [8192, 9216])
        self.assertEqual(inputs[MODULE.MEMBER_B][1], [])

    def test_verify_pair_requires_bit_exact_and_observable_members(self) -> None:
        inputs = MODULE.member_window(2)
        outputs = {
            MODULE.MEMBER_A: [[4097], [4097]],
            MODULE.MEMBER_B: [[12289], []],
        }
        MODULE.verify_pair(inputs, {"outputs": outputs}, {"outputs": outputs})

        divergent = {
            MODULE.MEMBER_A: [[4097], []],
            MODULE.MEMBER_B: [[12289], []],
        }
        with self.assertRaisesRegex(AssertionError, "bit-exact divergence"):
            MODULE.verify_pair(inputs, {"outputs": outputs}, {"outputs": divergent})

    def test_statistics_and_digest_are_deterministic(self) -> None:
        self.assertEqual(MODULE.percentile([1.0, 3.0], 0.5), 2.0)
        self.assertEqual(MODULE.latency_summary([1.0, 3.0])["mean_ms"], 2.0)
        self.assertEqual(MODULE.stream_digest([[1], []]), MODULE.stream_digest([[1], []]))
        self.assertNotEqual(MODULE.stream_digest([[1], []]), MODULE.stream_digest([[], [1]]))

    def test_window_validation_rejects_non_positive(self) -> None:
        with self.assertRaisesRegex(ValueError, "positive"):
            MODULE.member_window(0)

    def test_reconcile_budget_sends_no_spk(self) -> None:
        self.assertEqual(MODULE.estimated_hardware_writes([4, 8, 16], True), 4)
        self.assertEqual(MODULE.estimated_hardware_writes([4, 8, 16], False), 41)


if __name__ == "__main__":
    unittest.main()

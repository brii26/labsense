"""Retrain gate: no drift or a recent retrain blocks; drift after the gap starts it."""

import unittest
from datetime import datetime, timedelta

from src.drift.detector import DriftResult
from src.drift.gate import should_retrain

NOW = datetime(2004, 3, 21, 12, 0)


def result(drifted: bool) -> DriftResult:
    return DriftResult(0.5 if drifted else 0.1, drifted, {}, {}, [])


class RetrainGateTest(unittest.TestCase):
    def test_no_drift_does_not_retrain(self):
        self.assertFalse(should_retrain(result(False), None, NOW)[0])

    def test_drift_with_no_earlier_retrain_starts(self):
        self.assertTrue(should_retrain(result(True), None, NOW)[0])

    def test_drift_inside_the_gap_does_not_start(self):
        self.assertFalse(should_retrain(result(True), NOW - timedelta(hours=3), NOW)[0])

    def test_drift_after_the_gap_starts(self):
        self.assertTrue(should_retrain(result(True), NOW - timedelta(hours=4), NOW)[0])


if __name__ == "__main__":
    unittest.main()

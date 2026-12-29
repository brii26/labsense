"""Drift check: same distribution is no drift, a shifted one is, empty features are named."""

import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from src.drift.detector import (
    CURRENT_ROWS,
    DRIFTED_FEATURES,
    USABLE_FEATURES,
    check_feature_drift,
)
from src.training.train import FEATURES


def frame(seed: int, shift: float = 0.0, features: list[str] | None = None) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    data = {f: rng.normal(20.0, 1.0, 600) for f in FEATURES}
    for f in features if features is not None else FEATURES:
        data[f] = data[f] + shift
    return pd.DataFrame(data)


class DriftTest(unittest.TestCase):
    def test_same_distribution_is_no_drift(self):
        result = check_feature_drift(frame(1), frame(2))
        self.assertLess(result.drift_share, 0.3)
        self.assertFalse(result.is_drifted)

    def test_shifted_features_are_drift(self):
        result = check_feature_drift(frame(1), frame(2, shift=4.0))
        self.assertGreater(result.drift_share, 0.3)
        self.assertTrue(result.is_drifted)
        self.assertTrue(all(result.psi[f] > 0.2 for f in result.drifted))

    def test_one_shifted_feature_is_below_the_share_threshold(self):
        result = check_feature_drift(frame(1), frame(2, shift=4.0, features=["temperature_mean"]))
        self.assertEqual(result.drifted, ["temperature_mean"])
        self.assertFalse(result.is_drifted)
        self.assertEqual(DRIFTED_FEATURES._value.get(), 1)
        self.assertEqual(USABLE_FEATURES._value.get(), len(FEATURES))
        self.assertEqual(CURRENT_ROWS._value.get(), 600)

    def test_an_empty_feature_is_skipped_and_named(self):
        current = frame(2)
        current["temp_diff_nb"] = np.nan
        result = check_feature_drift(frame(1), current)
        self.assertEqual(result.skipped, ["temp_diff_nb"])
        self.assertNotIn("temp_diff_nb", result.psi)

    def test_the_report_is_written_as_json(self):
        with tempfile.TemporaryDirectory() as d:
            check_feature_drift(frame(1), frame(2), report_dir=Path(d))
            files = list(Path(d).glob("drift-*.json"))
            self.assertEqual(len(files), 1)
            self.assertIn('"drift_share"', files[0].read_text())


if __name__ == "__main__":
    unittest.main()

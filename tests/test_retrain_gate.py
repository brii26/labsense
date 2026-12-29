"""Retrain gate: cooldown, F1 + recall promotion gate, and drifted stream-day adaptation."""

import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from src.drift.detector import DriftResult
from src.drift.gate import evaluate_and_promote, should_retrain
from src.drift.run_retrain import build_retrain_tables
from src.features.windows import add_temp_diff_nb, fit_sensor_baselines, nearest
from src.training.registry import promote, register, stages
from src.training.track import log_run, use_store
from src.training.train import FEATURES, MODEL_FEATURES, clean_window_table, window_table
from src.training.tune import FIRST, fit, tune_model

NOW = datetime(2004, 3, 21, 12, 0)
VERSIONS = {"train": "a", "validation": "b", "canary": "c"}


def result(drifted: bool) -> DriftResult:
    return DriftResult(0.5 if drifted else 0.1, drifted, {}, {}, [])


def _drifted_fleet_lines(day: str, hours: int, seed: int, sensor_offsets: dict[int, float]):
    rng = np.random.default_rng(seed)
    lines = []
    for minute in range(0, hours * 60, 5):
        h, m = divmod(minute, 60)
        ts = f"{day} {h:02d}:{m:02d}:00.0"
        room = 21.0 + np.sin(minute / 120.0)
        for s in range(1, 7):
            temp = room + sensor_offsets.get(s, 0.0) + rng.normal(0.0, 0.15)
            lines.append(f"{ts} {minute + 1} {s} {temp:.3f} 40.0 500.0 2.7")
    return lines


def _neighbours() -> dict[int, list[int]]:
    xy = pd.DataFrame({"x": range(6), "y": [0.0] * 6}, index=pd.Index(range(1, 7), name="moteid"))
    return nearest(xy, k=5)


def _scored_table(pos_correct: int, pos_total: int, fp: int) -> pd.DataFrame:
    """Synthetic table where temp_diff_nb=5 flags positive and 0.5 flags negative at thr=0.5."""
    rows = []
    for _ in range(pos_correct):
        rows.append({f: 0.0 for f in FEATURES} | {"temp_diff_nb": 5.0, "label": 1})
    for _ in range(pos_total - pos_correct):
        rows.append({f: 0.0 for f in FEATURES} | {"temp_diff_nb": 0.5, "label": 1})
    for _ in range(fp):
        rows.append({f: 0.0 for f in FEATURES} | {"temp_diff_nb": 5.0, "label": 0})
    for _ in range(60):
        rows.append({f: 0.0 for f in FEATURES} | {"temp_diff_nb": 0.5, "label": 0})
    return pd.DataFrame(rows)


class RetrainGateTest(unittest.TestCase):
    def test_no_drift_does_not_retrain(self):
        self.assertFalse(should_retrain(result(False), None, NOW)[0])

    def test_drift_with_no_earlier_retrain_starts(self):
        self.assertTrue(should_retrain(result(True), None, NOW)[0])

    def test_drift_inside_the_gap_does_not_start(self):
        self.assertFalse(should_retrain(result(True), NOW - timedelta(hours=3), NOW)[0])

    def test_drift_after_the_gap_starts(self):
        self.assertTrue(should_retrain(result(True), NOW - timedelta(hours=4), NOW)[0])

    def test_evaluate_and_promote_enforces_delta_and_safety_floor(self):
        train_clean = _scored_table(20, 20, 0)
        mid_canary = _scored_table(17, 20, 3)  # recall=0.85, F1=0.85
        better_canary = _scored_table(20, 20, 0)  # recall=1.0, F1=1.0
        tiny_gain_canary = _scored_table(17, 20, 2)  # recall=0.85, F1=0.8718 -> +0.0218
        same_canary = _scored_table(17, 20, 3)  # +0.00 -> refused

        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            # Broken model below safety floor is refused even with empty production
            broken = register(
                log_run(
                    "broken",
                    FIRST | {"threshold": 1.01},
                    {"train": train_clean, "validation": train_clean, "canary": better_canary},
                    VERSIONS,
                )
            )
            ok, why = evaluate_and_promote(broken)
            self.assertFalse(ok)
            self.assertIn("safety floor", why)

            # Valid baseline model enters production
            v1 = register(
                log_run(
                    "v1",
                    FIRST,
                    {"train": train_clean, "validation": train_clean, "canary": mid_canary},
                    VERSIONS,
                )
            )
            promote(v1)

            # Equal F1 (delta 0.00 < 0.02) is refused
            v_same = register(
                log_run(
                    "v_same",
                    FIRST,
                    {"train": train_clean, "validation": train_clean, "canary": same_canary},
                    VERSIONS,
                )
            )
            self.assertFalse(evaluate_and_promote(v_same, min_f1_delta=0.02)[0])
            self.assertEqual(stages()["production"], v1)

            # Genuine improvement (>= +0.02 F1) is promoted and archives old production
            v_better = register(
                log_run(
                    "v_better",
                    FIRST,
                    {"train": train_clean, "validation": train_clean, "canary": tiny_gain_canary},
                    VERSIONS,
                )
            )
            ok, _ = evaluate_and_promote(v_better, min_f1_delta=0.02)
            self.assertTrue(ok)
            self.assertEqual(stages()["production"], v_better)
            self.assertEqual(stages()["archived"], v1)

    def test_retrain_with_recent_stream_data_clears_stream_day_false_positives(self):
        near = _neighbours()
        train_lines = _drifted_fleet_lines("2004-03-01", 10, seed=1, sensor_offsets={})
        valid_lines = _drifted_fleet_lines("2004-03-02", 8, seed=2, sensor_offsets={})
        canary_lines = _drifted_fleet_lines("2004-03-18", 8, seed=3, sensor_offsets={})
        # On stream day 2004-03-21, sensors 1 and 2 have drifted +4.0 C relative baseline
        drifted_offsets = {1: 4.0, 2: 4.0}
        stream_day = _drifted_fleet_lines("2004-03-21", 8, seed=4, sensor_offsets=drifted_offsets)

        # Old model trained only on train_lines flags drifted sensors heavily (> 20%)
        old_baselines = fit_sensor_baselines(clean_window_table(train_lines, near))
        old_train = window_table(train_lines, 7, 10, near, sensor_baselines=old_baselines)
        old_model = fit(old_train, FIRST)
        stream_clean_old = add_temp_diff_nb(
            clean_window_table(stream_day, near).drop(
                columns=["temp_diff_nb", "temp_diff_nb_trend"]
            ),
            near,
            sensor_baselines=old_baselines,
        )
        old_flag_rate = float(
            (old_model.predict_proba(stream_clean_old[MODEL_FEATURES])[:, 1] >= 0.5).mean()
        )
        self.assertGreater(old_flag_rate, 0.20)

        # Retrain using recent gated stream day + tuned model + refreshed baselines
        tables, _versions, new_baselines = build_retrain_tables(
            train_lines, valid_lines, canary_lines, stream_day, near, faults=8
        )
        best, _f1, _study = tune_model(tables["train"], tables["validation"], n_trials=4, seed=0)
        new_model = fit(tables["train"], best)
        stream_clean_new = add_temp_diff_nb(
            clean_window_table(stream_day, near).drop(
                columns=["temp_diff_nb", "temp_diff_nb_trend"]
            ),
            near,
            sensor_baselines=new_baselines,
        )
        new_flag_rate = float(
            (
                new_model.predict_proba(stream_clean_new[MODEL_FEATURES])[:, 1]
                >= best["threshold"]
            ).mean()
        )
        self.assertLessEqual(new_flag_rate, 0.02)


if __name__ == "__main__":
    unittest.main()

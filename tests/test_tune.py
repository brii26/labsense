import unittest
from datetime import datetime

import numpy as np
import pandas as pd

from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    fit_sensor_baselines,
    nearest,
)
from src.quality.gate import COLUMNS
from src.streamer.scenario import Fault
from src.training.baselines import compare_models
from src.training.labels import apply_and_label
from src.training.train import FEATURES, MODEL_FEATURES, clean_window_table, window_table
from src.training.tune import FIRST, choose_threshold, f1_at, fit, tune_model


def separable() -> pd.DataFrame:
    """Faulty windows sit 5 degrees from their neighbours, so any sane model scores F1 1.0."""
    rows = [{f: 0.0 for f in FEATURES} | {"temp_diff_nb": 0.5, "label": 0} for _ in range(60)]
    rows += [{f: 0.0 for f in FEATURES} | {"temp_diff_nb": 5.0, "label": 1} for _ in range(20)]
    return pd.DataFrame(rows)


def _synthetic_fleet_lines(day: str, hours: int, seed: int) -> list[str]:
    rng = np.random.default_rng(seed)
    lines = []
    for minute in range(0, hours * 60, 5):
        h, m = divmod(minute, 60)
        ts = f"{day} {h:02d}:{m:02d}:00.0"
        room = 21.0 + np.sin(minute / 120.0)
        for s in range(1, 7):
            temp = room + (3.0 if s == 6 else 0.0) + rng.normal(0.0, 0.15)
            lines.append(f"{ts} {minute + 1} {s} {temp:.3f} 40.0 500.0 2.7")
    return lines


def _fleet_neighbours() -> dict[int, list[int]]:
    xy = pd.DataFrame({"x": range(6), "y": [0.0] * 6}, index=pd.Index(range(1, 7), name="moteid"))
    return nearest(xy, k=5)


class TuneHelpersTest(unittest.TestCase):
    def test_a_fitted_model_scores_f1_one_on_separable_data(self):
        table = separable()
        self.assertEqual(f1_at(fit(table, FIRST), table, 0.5), 1.0)

    def test_a_threshold_of_one_predicts_nothing_so_f1_is_zero(self):
        table = separable()
        self.assertEqual(f1_at(fit(table, FIRST), table, 1.01), 0.0)

    def test_choose_threshold_preserves_minimum_recall_constraint(self):
        # 10 positives (probs 0.35..0.95) and 100 negatives (probs 0.01..0.30)
        y = np.array([0] * 100 + [1] * 10)
        probs = np.concatenate([np.linspace(0.01, 0.30, 100), np.linspace(0.35, 0.95, 10)])
        thr, f1, rec = choose_threshold(y, probs, min_recall=0.80)
        self.assertGreaterEqual(rec, 0.80)
        self.assertGreaterEqual(f1, 0.85)
        self.assertLessEqual(thr, 0.50)

    def test_tuned_model_catches_sustained_c01_offset_c03_drift_and_baselines_compare(self):
        near = _fleet_neighbours()
        train_lines = _synthetic_fleet_lines("2004-03-01", 12, seed=1)
        valid_lines = _synthetic_fleet_lines("2004-03-02", 10, seed=2)
        baselines = fit_sensor_baselines(clean_window_table(train_lines, near))
        train = window_table(
            train_lines, seed=7, faults=10, neighbours=near, sensor_baselines=baselines
        )
        valid = window_table(
            valid_lines, seed=13, faults=8, neighbours=near, sensor_baselines=baselines
        )

        best, _best_f1, _study = tune_model(train, valid, n_trials=4, min_recall=0.80, seed=0)
        model = fit(train, best)

        # C01: +5.0 C offset on sensor 1 for 90 minutes (18 windows)
        c01_lines = _synthetic_fleet_lines("2004-03-16", 6, seed=3)
        c01_fault = Fault("C01", "offset", 1, datetime(2004, 3, 16, 2, 0), 90, {"celsius": 5.0})
        c01_df = apply_and_label(
            pd.DataFrame(
                [
                    (
                        int(x.split()[3]),
                        f"{x.split()[0]} {x.split()[1]}",
                        int(x.split()[2]),
                        float(x.split()[4]),
                        float(x.split()[5]),
                        float(x.split()[6]),
                        float(x.split()[7]),
                    )
                    for x in c01_lines
                ],
                columns=COLUMNS,
            ),
            [c01_fault],
        )
        c01_win = add_temp_diff_nb(
            add_more_features(aggregate(c01_df), c01_df), near, sensor_baselines=baselines
        )
        c01_preds = model.predict_proba(c01_win[MODEL_FEATURES])[:, 1] >= best["threshold"]
        c01_win["pred"] = c01_preds
        active = c01_win[
            (c01_win["moteid"] == 1)
            & (c01_win["window_start"] >= pd.Timestamp("2004-03-16 02:00"))
            & (c01_win["window_start"] < pd.Timestamp("2004-03-16 03:30"))
        ]
        self.assertGreaterEqual(int(active["pred"].sum()), 15)  # >= 80% of 18 windows
        others = c01_win[c01_win["moteid"] != 1]
        self.assertEqual(int(others["pred"].sum()), 0)  # including warm microclimate sensor 6

        # C03: +0.5 C/hour slow drift on sensor 2 for 10 hours
        c03_lines = _synthetic_fleet_lines("2004-03-16", 12, seed=4)
        c03_fault = Fault(
            "C03",
            "drift",
            2,
            datetime(2004, 3, 16, 1, 0),
            600,
            {"celsius_per_hour": 0.5, "max_celsius": 5.0},
        )
        c03_df = apply_and_label(
            pd.DataFrame(
                [
                    (
                        int(x.split()[3]),
                        f"{x.split()[0]} {x.split()[1]}",
                        int(x.split()[2]),
                        float(x.split()[4]),
                        float(x.split()[5]),
                        float(x.split()[6]),
                        float(x.split()[7]),
                    )
                    for x in c03_lines
                ],
                columns=COLUMNS,
            ),
            [c03_fault],
        )
        c03_win = add_temp_diff_nb(
            add_more_features(aggregate(c03_df), c03_df), near, sensor_baselines=baselines
        )
        c03_win["pred"] = model.predict_proba(c03_win[MODEL_FEATURES])[:, 1] >= best["threshold"]
        s2_flagged = c03_win[(c03_win["moteid"] == 2) & c03_win["pred"]]
        self.assertGreaterEqual(len(s2_flagged), 40)
        first_hit_hours = (
            s2_flagged["window_start"].min() - pd.Timestamp("2004-03-16 01:00")
        ).total_seconds() / 3600.0
        self.assertLessEqual(first_hit_hours, 6.5)

        # Comparison baselines (#7): rule_baseline, isolation_forest, xgboost
        rows = compare_models(train, valid, best)
        self.assertEqual(
            [r["model"] for r in rows], ["rule_baseline", "isolation_forest", "xgboost"]
        )
        xgb_row = rows[2]
        self.assertGreaterEqual(xgb_row["recall"], 0.80)
        self.assertGreaterEqual(xgb_row["f1"], 0.75)


if __name__ == "__main__":
    unittest.main()

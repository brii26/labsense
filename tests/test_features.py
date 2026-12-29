import unittest

import pandas as pd

from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    apply_sensor_baselines,
    fit_sensor_baselines,
    nearest,
)
from src.quality.gate import COLUMNS


def locations() -> pd.DataFrame:
    # seven sensors on a line: sensor 1 sits at x=0, sensor 7 at x=6
    return pd.DataFrame({"x": range(7), "y": [0.0] * 7}, index=pd.Index(range(1, 8), name="moteid"))


class NeighbourTest(unittest.TestCase):
    def test_nearest_five_by_distance(self):
        self.assertEqual(sorted(nearest(locations())[1]), [2, 3, 4, 5, 6])
        self.assertNotIn(7, nearest(locations())[1])

    def test_temp_diff_nb_equals_the_hand_calculation(self):
        # sensor 1 reads 25.0; its 5 nearest (2 to 6) read 20, 21, 22, 23, 24 -> mean 22.0
        # sensor 7 is farther away and reads 99.0, so it must not enter the mean
        temps = {1: 25.0, 2: 20.0, 3: 21.0, 4: 22.0, 5: 23.0, 6: 24.0, 7: 99.0}
        rows = [(s, "2004-03-16 14:01:00", 1, t, 35.0, 900.0, 2.6) for s, t in temps.items()]
        table = aggregate(pd.DataFrame(rows, columns=COLUMNS))
        out = add_temp_diff_nb(table, nearest(locations())).set_index("moteid")
        self.assertAlmostEqual(out.loc[1, "temp_diff_nb"], 25.0 - 22.0)
        print(f"sensor 1: temperature 25.0, mean of its 5 nearest 22.0, temp_diff_nb = "
              f"{out.loc[1, 'temp_diff_nb']}")

    def test_missing_neighbours_are_left_out(self):
        rows = [(1, "2004-03-16 14:01:00", 1, 25.0, 35.0, 900.0, 2.6),
                (2, "2004-03-16 14:01:00", 1, 21.0, 35.0, 900.0, 2.6)]
        out = add_temp_diff_nb(aggregate(pd.DataFrame(rows, columns=COLUMNS)), nearest(locations()))
        self.assertAlmostEqual(out.set_index("moteid").loc[1, "temp_diff_nb"], 4.0)

    def test_median_ignores_single_broken_neighbour(self):
        # Neighbour 6 spikes to 55.0 C; median of (20, 21, 22, 23, 55) stays 22.0
        temps = {1: 22.0, 2: 20.0, 3: 21.0, 4: 22.0, 5: 23.0, 6: 55.0, 7: 22.0}
        rows = [(s, "2004-03-16 14:01:00", 1, t, 35.0, 900.0, 2.6) for s, t in temps.items()]
        out = add_temp_diff_nb(aggregate(pd.DataFrame(rows, columns=COLUMNS)), nearest(locations()))
        self.assertAlmostEqual(out.set_index("moteid").loc[1, "temp_diff_nb"], 0.0)

    def test_sensor_baseline_centers_warm_spot_without_hiding_real_faults(self):
        # Sensor 1 sits in a naturally +4.0 C warmer microclimate during training and holdout
        near = nearest(locations())
        train_rows = [
            (s, f"2004-03-01 12:{m:02d}:00", m, 24.0 if s == 1 else 20.0, 35.0, 900.0, 2.6)
            for m in (0, 5, 10)
            for s in range(1, 7)
        ]
        train_table = add_temp_diff_nb(aggregate(pd.DataFrame(train_rows, columns=COLUMNS)), near)
        baselines = fit_sensor_baselines(train_table)
        self.assertAlmostEqual(baselines[1], 4.0)

        # Clean holdout with same +4.0 C warm spot centers back to 0.0
        holdout_rows = [
            (s, f"2004-03-16 14:{m:02d}:00", m, 24.0 if s == 1 else 20.0, 35.0, 900.0, 2.6)
            for m in (0, 5)
            for s in range(1, 7)
        ]
        clean_holdout = add_temp_diff_nb(
            aggregate(pd.DataFrame(holdout_rows, columns=COLUMNS)), near, sensor_baselines=baselines
        )
        s1_clean = clean_holdout[clean_holdout["moteid"] == 1]["temp_diff_nb"]
        self.assertTrue((s1_clean.abs() < 1e-9).all())

        # Room-wide +4.0 C shift (C05) stays centered at 0.0
        shifted_rows = [
            (s, "2004-03-16 14:00:00", 1, 28.0 if s == 1 else 24.0, 35.0, 900.0, 2.6)
            for s in range(1, 7)
        ]
        c05 = apply_sensor_baselines(
            add_temp_diff_nb(aggregate(pd.DataFrame(shifted_rows, columns=COLUMNS)), near),
            baselines,
        )
        self.assertAlmostEqual(c05.set_index("moteid").loc[1, "temp_diff_nb"], 0.0)

        # Real +5.0 C fault on top of the warm spot still reads +5.0 C
        fault_rows = [
            (s, "2004-03-16 14:00:00", 1, 29.0 if s == 1 else 20.0, 35.0, 900.0, 2.6)
            for s in range(1, 7)
        ]
        faulted = add_temp_diff_nb(
            aggregate(pd.DataFrame(fault_rows, columns=COLUMNS)), near, sensor_baselines=baselines
        )
        self.assertAlmostEqual(faulted.set_index("moteid").loc[1, "temp_diff_nb"], 5.0)


class MoreFeaturesTest(unittest.TestCase):
    def test_std_range_and_delta_match_hand_values(self):
        # window 14:00: temperatures 20 and 22 -> std 1.414, humidity 30 and 36 -> range 6
        # window 14:05: one reading at 23.0 -> delta to the previous mean 21.0 is 2.0
        rows = [
            (1, "2004-03-16 14:01:00", 1, 20.0, 30.0, 900.0, 2.6),
            (1, "2004-03-16 14:02:00", 2, 22.0, 36.0, 900.0, 2.6),
            (1, "2004-03-16 14:06:00", 3, 23.0, 33.0, 900.0, 2.6),
            (1, "2004-03-16 14:21:00", 4, 25.0, 33.0, 900.0, 2.6),  # gap: no previous window
        ]
        df = pd.DataFrame(rows, columns=COLUMNS)
        out = add_more_features(aggregate(df), df).set_index("window_start")
        first, second, after_gap = out.iloc[0], out.iloc[1], out.iloc[2]
        self.assertAlmostEqual(first["temperature_std"], 2**0.5)
        self.assertAlmostEqual(first["humidity_range"], 6.0)
        self.assertTrue(pd.isna(first["temp_delta_prev"]))
        self.assertAlmostEqual(second["temp_delta_prev"], 2.0)
        self.assertTrue(pd.isna(after_gap["temp_delta_prev"]))


if __name__ == "__main__":
    unittest.main()

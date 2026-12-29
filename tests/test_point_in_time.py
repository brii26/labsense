import unittest

import pandas as pd

from src.features.pit import build, future_dependence
from src.features.windows import add_temp_diff_nb, nearest
from src.quality.gate import COLUMNS


def readings() -> pd.DataFrame:
    rows = [
        (s, f"2004-03-16 14:{m:02d}:00", m, 20.0 + s + m / 10, 35.0 + m % 7, 900.0, 2.6)
        for s in (1, 2)
        for m in range(0, 30)
    ]
    return pd.DataFrame(rows, columns=COLUMNS)


def leaky(df: pd.DataFrame) -> pd.DataFrame:
    """A deliberate leak: the window's mean also includes the NEXT window's mean."""
    out = build(df)
    nxt = out.groupby("moteid")["temperature_mean"].shift(-1)
    out["temperature_mean"] = (out["temperature_mean"] + nxt.fillna(out["temperature_mean"])) / 2
    return out


class PointInTimeTest(unittest.TestCase):
    def test_clean_features_do_not_depend_on_the_future(self):
        leaks = future_dependence(build, readings(), "2004-03-16 14:20:00")
        print(f"clean builder: {len(leaks)} feature rows changed when later data was removed")
        self.assertTrue(leaks.empty)

    def test_a_deliberate_leak_is_caught(self):
        leaks = future_dependence(leaky, readings(), "2004-03-16 14:20:00")
        print(f"leaky builder: {len(leaks)} feature rows changed when later data was removed")
        print(leaks.head(3).to_string(index=False))
        self.assertFalse(leaks.empty)

    def test_neighbour_trend_and_baselines_are_point_in_time_safe(self):
        xy = pd.DataFrame({"x": [0.0, 1.0], "y": [0.0, 0.0]}, index=pd.Index([1, 2], name="moteid"))
        near = nearest(xy, k=1)
        baselines = {1: -1.0, 2: 1.0}

        def build_full(df: pd.DataFrame) -> pd.DataFrame:
            return add_temp_diff_nb(build(df), near, sensor_baselines=baselines)

        df = readings()
        t = pd.to_datetime(df["timestamp"], format="mixed")
        cut = pd.Timestamp("2004-03-16 14:20:00")
        full = build_full(df)
        full = full[full["window_start"] + pd.Timedelta("5min") <= cut]
        early = build_full(df[t < cut])
        both = full.merge(early, on=["moteid", "window_start"], suffixes=("", "_early"))
        for col in ("temp_diff_nb", "temp_diff_nb_trend"):
            a, b = both[col], both[col + "_early"]
            same = ((a - b).abs() < 1e-9) | (a.isna() & b.isna())
            self.assertTrue(same.all(), f"future leak in {col}")


if __name__ == "__main__":
    unittest.main()

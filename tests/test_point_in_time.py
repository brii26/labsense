import unittest

import pandas as pd

from src.features.pit import build, future_dependence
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


if __name__ == "__main__":
    unittest.main()

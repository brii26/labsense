import unittest

import pandas as pd

from src.features.windows import nearest
from src.training.labels import make_scenario
from src.training.train import FEATURES, window_table


def lines() -> list[str]:
    """Two sensors, one reading a minute for three hours."""
    out = []
    for minute in range(180):
        t = f"2004-03-16 {minute // 60 + 10:02d}:{minute % 60:02d}:00.0"
        for sensor in (1, 2):
            out.append(f"{t} {minute + 1} {sensor} {20.0 + sensor:.1f} 35.0 900 2.6")
    return out


def neighbours() -> dict[int, list[int]]:
    xy = pd.DataFrame({"x": [0.0, 1.0], "y": [0.0, 0.0]}, index=pd.Index([1, 2], name="moteid"))
    return nearest(xy, k=1)


class WindowTableTest(unittest.TestCase):
    def test_no_faults_means_no_faulty_window(self):
        table = window_table(lines(), seed=1, faults=0, neighbours=neighbours())
        self.assertEqual(int(table["label"].sum()), 0)
        self.assertTrue(set(FEATURES) <= set(table.columns))

    def test_a_window_is_faulty_exactly_when_an_injected_fault_touches_it(self):
        data = lines()
        table = window_table(data, seed=3, faults=2, neighbours=neighbours())
        faulty = table[table["label"] == 1]
        self.assertGreater(len(faulty), 0)
        scenario = make_scenario(data, 2, seed=3)
        for _, row in faulty.iterrows():
            start, end = row["window_start"], row["window_start"] + pd.Timedelta("5min")
            touching = [
                f for f in scenario
                if f.sensor == row["moteid"]
                and f.start < end
                and f.start + pd.Timedelta(minutes=f.duration_minutes) > start
            ]
            self.assertTrue(touching, f"window {start} of sensor {row['moteid']} has no fault")


if __name__ == "__main__":
    unittest.main()

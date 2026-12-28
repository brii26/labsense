import unittest

import pandas as pd

from src.features.windows import add_temp_diff_nb, aggregate, nearest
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


if __name__ == "__main__":
    unittest.main()

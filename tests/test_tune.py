import unittest

import pandas as pd

from src.training.train import FEATURES
from src.training.tune import FIRST, f1_at, fit


def separable() -> pd.DataFrame:
    """Faulty windows sit 5 degrees above the rest, so any sane model scores F1 1.0."""
    rows = [{f: 0.0 for f in FEATURES} | {"temperature_mean": 20.0, "label": 0} for _ in range(60)]
    rows += [{f: 0.0 for f in FEATURES} | {"temperature_mean": 25.0, "label": 1} for _ in range(20)]
    return pd.DataFrame(rows)


class TuneHelpersTest(unittest.TestCase):
    def test_a_fitted_model_scores_f1_one_on_separable_data(self):
        table = separable()
        self.assertEqual(f1_at(fit(table, FIRST), table, 0.5), 1.0)

    def test_a_threshold_of_one_predicts_nothing_so_f1_is_zero(self):
        table = separable()
        self.assertEqual(f1_at(fit(table, FIRST), table, 1.01), 0.0)


if __name__ == "__main__":
    unittest.main()

import tempfile
import unittest
from pathlib import Path

from src.serving.model import load_production, score
from src.training.registry import promote, register
from src.training.track import log_run, use_store
from src.training.train import FEATURES
from src.training.tune import FIRST
from tests.test_tune import separable

VERSIONS = {"train": "a", "validation": "b", "canary": "c"}


def window(temperature: float, sensor: int) -> dict:
    return {f: 0.0 for f in FEATURES} | {"temperature_mean": temperature, "moteid": sensor}


class ServingTest(unittest.TestCase):
    def test_the_production_version_is_the_one_loaded_and_scores_are_per_sensor(self):
        table = separable()
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            tables = {"train": table, "validation": table, "canary": table}
            run = log_run("m", FIRST, tables, VERSIONS)
            register(run)  # version 1, candidate only
            second = register(run)
            promote(second)
            model, version, threshold = load_production()
            answers = score(model, threshold, [window(20.0, 3), window(25.0, 9)])
        self.assertEqual(version, second)
        self.assertEqual(threshold, 0.5)
        self.assertEqual([a["moteid"] for a in answers], [3, 9])
        self.assertEqual([a["is_fault"] for a in answers], [False, True])
        self.assertTrue(all(0.0 <= a["fault_score"] <= 1.0 for a in answers))
        print(answers)


if __name__ == "__main__":
    unittest.main()

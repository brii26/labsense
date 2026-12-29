import tempfile
import unittest
from pathlib import Path

from src.training.promote import promote_if_better
from src.training.registry import promote, register, stages
from src.training.track import log_run, use_store
from src.training.tune import FIRST
from tests.test_tune import separable

VERSIONS = {"train": "a", "validation": "b", "canary": "c"}


class GateTest(unittest.TestCase):
    def logged(self, name: str, threshold: float) -> int:
        table = separable()
        tables = {"train": table, "validation": table, "canary": table}
        run = log_run(name, FIRST | {"threshold": threshold}, tables, VERSIONS)
        return register(run)

    def test_a_weaker_challenger_is_refused_and_production_stays(self):
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            good = self.logged("good", 0.5)  # canary F1 1.0
            promote(good)
            weak = self.logged("weak", 1.01)  # predicts nothing, F1 0.0
            ok, why = promote_if_better(weak)
            print(why)
            self.assertFalse(ok)
            self.assertEqual(stages(), {"candidate": weak, "production": good, "archived": None})

    def test_an_equal_challenger_is_promoted_and_the_old_one_archived(self):
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            first = self.logged("first", 0.5)
            promote(first)
            second = self.logged("second", 0.5)
            ok, why = promote_if_better(second)
            print(why)
            self.assertTrue(ok)
            self.assertEqual(stages(), {"candidate": None, "production": second, "archived": first})

    def test_with_nothing_in_production_the_first_model_is_promoted(self):
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            ok, _ = promote_if_better(self.logged("only", 0.5))
            self.assertTrue(ok)

    def test_broken_model_below_safety_floor_is_refused_even_when_production_is_empty(self):
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            broken = self.logged("broken", 1.01)  # F1 0.0, recall 0.0
            ok, why = promote_if_better(broken)
            self.assertFalse(ok)
            self.assertIn("safety floor", why)
            self.assertEqual(stages()["production"], None)


if __name__ == "__main__":
    unittest.main()

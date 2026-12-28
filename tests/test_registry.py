import tempfile
import unittest
from pathlib import Path

from src.training.registry import promote, register, stages
from src.training.track import log_run, use_store
from src.training.tune import FIRST
from tests.test_tune import separable


class RegistryTest(unittest.TestCase):
    def test_versions_walk_through_candidate_production_and_archived_and_none_is_lost(self):
        table = separable()
        tables = {"train": table, "validation": table, "canary": table}
        versions = {"train": "a", "validation": "b", "canary": "c"}
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            run = log_run("r", FIRST, tables, versions)
            v1 = register(run)
            self.assertEqual(stages(), {"candidate": v1, "production": None, "archived": None})
            promote(v1)
            self.assertEqual(stages(), {"candidate": None, "production": v1, "archived": None})
            v2 = register(run)
            promote(v2)
            self.assertEqual(stages(), {"candidate": None, "production": v2, "archived": v1})
            v3 = register(run)
            self.assertEqual(stages(), {"candidate": v3, "production": v2, "archived": v1})
            print(stages())


if __name__ == "__main__":
    unittest.main()

import json
import tempfile
import unittest
from pathlib import Path

from src.streamer.scenario import ScenarioError, load_scenario

GOOD = {
    "id": "C01",
    "type": "offset",
    "sensor": 48,
    "start": "2004-03-10T06:00:00",
    "duration_minutes": 120,
    "params": {"celsius": 3.0},
}


class ScenarioTest(unittest.TestCase):
    def load(self, content):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        p = Path(d.name) / "s.json"
        p.write_text(content if isinstance(content, str) else json.dumps(content))
        return load_scenario(p)

    def test_valid_file_loads(self):
        (fault,) = self.load([GOOD])
        self.assertEqual((fault.id, fault.type, fault.sensor), ("C01", "offset", 48))
        self.assertEqual(fault.params["celsius"], 3.0)

    def test_bad_type_is_refused_with_the_valid_types(self):
        with self.assertRaisesRegex(ScenarioError, "unknown type 'melt'.*offset"):
            self.load([{**GOOD, "type": "melt"}])

    def test_missing_param_is_named(self):
        with self.assertRaisesRegex(ScenarioError, r"needs params \['celsius'\]"):
            self.load([{**GOOD, "params": {}}])

    def test_bad_start_and_duplicate_id_and_bad_json(self):
        with self.assertRaisesRegex(ScenarioError, "not an ISO"):
            self.load([{**GOOD, "start": "yesterday"}])
        with self.assertRaisesRegex(ScenarioError, "unique"):
            self.load([GOOD, GOOD])
        with self.assertRaisesRegex(ScenarioError, "not valid JSON"):
            self.load("{")

    def test_all_sensors_allowed(self):
        (fault,) = self.load([{**GOOD, "type": "shift_all", "sensor": "all"}])
        self.assertEqual(fault.sensor, "all")


if __name__ == "__main__":
    unittest.main()

import json
import tempfile
import unittest
from pathlib import Path

from src.streamer.check_truth import check_line
from src.streamer.inject import TruthLog, inject
from src.streamer.scenario import parse_fault

RAW = {
    "id": "C01",
    "type": "offset",
    "sensor": 48,
    "start": "2004-03-16T00:10:00",
    "duration_minutes": 10,
    "params": {"celsius": 2.0},
}
BASE = [f"2004-03-16 00:{m:02d}:00.0 {m} 48 20.0000 40.0 45.0 2.7" for m in range(0, 30, 2)]


class TruthLogTest(unittest.TestCase):
    def run_stream(self):
        faults = [parse_fault(RAW, 0)]
        truth = TruthLog(seed=42)
        live = []
        for line in BASE:
            truth.observe(line, faults)
            live.append(inject(line, faults))
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "truth.jsonl"
            truth.write(path)
            entries = [json.loads(x) for x in path.read_text().splitlines()]
        return entries, [x.split() for x in live]

    def test_one_line_per_fault_with_sensor_type_start_end(self):
        (entry,), _ = self.run_stream()
        self.assertEqual(
            (entry["sensor"], entry["type"], entry["start"], entry["end"]),
            (48, "offset", "2004-03-16T00:10:00", "2004-03-16T00:20:00"),
        )
        self.assertEqual((entry["rows"], entry["seed"]), (5, 42))

    def test_check_passes_on_the_real_stream_and_fails_on_a_tampered_one(self):
        (entry,), live = self.run_stream()
        base = [x.split() for x in BASE]
        self.assertIsNone(check_line(entry, base, live))
        live[0][4] = "99.0"
        self.assertIn("expected +0.0000", check_line(entry, base, live))

    def test_a_fault_that_never_hit_a_row_is_not_logged(self):
        truth = TruthLog(seed=1)
        truth.observe(BASE[0], [parse_fault(RAW, 0)])
        self.assertEqual(truth.hits, {})


if __name__ == "__main__":
    unittest.main()

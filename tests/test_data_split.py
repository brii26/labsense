import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from src.data.split_dataset import (
    artifact_hash,
    generate_synthetic_faults,
    load_split_config,
    manifest_hashes,
    split_by_time,
)
from src.quality.gate import COLUMNS

SAMPLE_DAYS = [
    ("2004-03-01", "train"),
    ("2004-03-11", "train"),
    ("2004-03-13", "validation"),
    ("2004-03-16", "holdout"),
    ("2004-03-19", "canary"),
    ("2004-03-21", "stream"),
]


class DataSplitTest(unittest.TestCase):
    def test_split_by_time_has_no_overlap_and_writes_manifest(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            raw = root / "data_shared.txt"
            locs = root / "mote_locs.txt"
            locs.write_text("1 1.0 2.0\n2 3.0 4.0\n")
            lines = [
                f"{day} 12:00:00.0 {i} 1 21.0 40.0 100.0 2.7"
                for i, (day, _) in enumerate(SAMPLE_DAYS, 1)
            ]
            lines.append("2004-03-01 12:01:00.0 99 1 21.0")  # short row ignored
            raw.write_text("\n".join(lines) + "\n")

            out_dir = root / "splits"
            paths = split_by_time(raw, out_dir, Path("configs/data_split.yaml"), locs)
            self.assertEqual(set(paths), {"train", "validation", "holdout", "canary", "stream"})
            self.assertEqual(len(paths["train"].read_text().splitlines()), 2)
            for name in ("validation", "holdout", "canary", "stream"):
                self.assertEqual(len(paths[name].read_text().splitlines()), 1)
            self.assertTrue((root / "mote_locs.txt").exists())

            manifest = json.loads((out_dir / "manifest.json").read_text())
            hashes = manifest_hashes(paths)
            for name, digest in hashes.items():
                self.assertEqual(manifest["splits"][name]["sha256"], digest)
                self.assertEqual(artifact_hash(paths[name]), digest)

    def test_overlapping_split_config_is_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            bad = Path(d) / "bad.yaml"
            bad.write_text(
                "splits:\n"
                "  a: {start: '2004-03-01', end: '2004-03-10'}\n"
                "  b: {start: '2004-03-10', end: '2004-03-12'}\n"
            )
            with self.assertRaises(ValueError):
                load_split_config(bad)

    def test_generate_synthetic_faults_marks_natural_and_seeded_faults(self):
        rows = []
        for minute in range(180):
            ts = f"2004-03-18 {10 + minute // 60:02d}:{minute % 60:02d}:00"
            for mote in (1, 2):
                temp = 21.0 + (minute % 5) * 0.2
                volt = 2.7
                if minute == 5 and mote == 1:
                    temp = 75.0  # natural high temp fault
                if minute == 6 and mote == 2:
                    volt = 2.1  # natural low voltage fault
                rows.append((mote, ts, minute + 1, temp, 40.0, 100.0, volt))
        df = pd.DataFrame(rows, columns=COLUMNS)

        labelled_a, truth_a = generate_synthetic_faults(df, seed=42, count=8)
        labelled_b, truth_b = generate_synthetic_faults(df, seed=42, count=8)
        self.assertTrue(labelled_a.equals(labelled_b))
        self.assertTrue(truth_a.equals(truth_b))
        self.assertEqual(int(labelled_a["natural_fault"].sum()), 2)
        self.assertGreater(int(labelled_a["synthetic_fault"].sum()), 0)
        self.assertTrue((labelled_a["is_fault"] == (
            labelled_a["natural_fault"] | labelled_a["synthetic_fault"]
        )).all())
        self.assertFalse(truth_a.empty)


if __name__ == "__main__":
    unittest.main()

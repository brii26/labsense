import tempfile
import unittest
from pathlib import Path

from src.streamer.replay import paced_run, pick_start, replay

LINES = [f"2004-02-28 00:{i:02d}:00.0 {i} {i % 2 + 1} 20.0 40.0 45.0 2.7" for i in range(20)]


class ReplayTest(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.path = Path(d.name) / "data.txt"
        self.path.write_text("\n".join(LINES) + "\n")

    def test_same_seed_same_rows(self):
        self.assertEqual(replay(self.path, 1, 3, 7), replay(self.path, 1, 3, 7))

    def test_rows_belong_to_one_sensor_and_header_logs_seed(self):
        out = replay(self.path, 2, 3, 7)
        self.assertIn("seed=7", out[0])
        self.assertTrue(all(r.split()[3] == "2" for r in out[1:]))
        self.assertEqual(len(out) - 1, 3)

    def test_start_leaves_room_for_count(self):
        for seed in range(50):
            self.assertLessEqual(pick_start(10, 4, seed), 6)

    def test_paced_run_speedup_with_fake_clock(self):
        clock = [0.0]
        rows = [f"2004-02-28 00:{m:02d}:00.0 {m} 1 20 40 45 2.7" for m in range(0, 30)]

        def sleep(s):
            clock[0] += s

        data, wall, speedup = paced_run(
            rows, 60, 10, emit=lambda _: None, now=lambda: clock[0], sleep=sleep
        )
        self.assertAlmostEqual(speedup, 60.0)
        self.assertLessEqual(wall, 10)
        self.assertEqual(data, wall * 60)

    def test_unknown_sensor_fails(self):
        with self.assertRaises(ValueError):
            replay(self.path, 99, 3, 7)


if __name__ == "__main__":
    unittest.main()

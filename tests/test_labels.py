import unittest
from datetime import datetime

from src.streamer.scenario import Fault
from src.training.labels import apply_and_label, make_scenario, mismatches, to_frame

LINES = [
    "2004-03-16 14:00:00.0 1 7 20.0 35.0 900 2.6",
    "2004-03-16 14:05:00.0 2 7 20.0 35.0 900 2.6",  # inside the fault on sensor 7
    "2004-03-16 14:10:00.0 3 7 20.0 35.0 900 2.6",  # inside
    "2004-03-16 14:20:00.0 4 7 20.0 35.0 900 2.6",  # the fault ended at 14:15
    "2004-03-16 14:05:00.0 2 9 21.0 35.0 900 2.6",  # inside the window, other sensor
]
FAULT = Fault("T1", "offset", 7, datetime(2004, 3, 16, 14, 4), 11, {"celsius": 5.0})


class LabelTest(unittest.TestCase):
    def labelled(self):
        return apply_and_label(to_frame(LINES), [FAULT])

    def test_rows_inside_the_window_of_that_sensor_are_faulty_and_the_rest_normal(self):
        out = self.labelled()
        self.assertEqual(list(out["label"]), [0, 1, 1, 0, 0])
        self.assertEqual(list(out["temperature"]), [20.0, 25.0, 25.0, 20.0, 21.0])
        print(out[["moteid", "timestamp", "temperature", "label", "fault_id"]].to_string())

    def test_the_check_finds_no_mismatch_when_labels_come_from_the_faults(self):
        problems = mismatches(LINES, [FAULT], self.labelled())
        print(f"mismatches: {len(problems)}")
        self.assertEqual(problems, [])

    def test_the_check_catches_a_wrong_label(self):
        out = self.labelled()
        out.loc[3, "label"] = 1  # a row nothing changed, wrongly marked faulty
        problems = mismatches(LINES, [FAULT], out)
        print(problems)
        self.assertEqual(len(problems), 1)
        self.assertIn("row 3", problems[0])

    def test_two_overlapping_faults_on_one_sensor_both_count_their_rows(self):
        second = Fault("T2", "offset", 7, datetime(2004, 3, 16, 14, 9), 5, {"celsius": 2.0})
        out = apply_and_label(to_frame(LINES), [FAULT, second])
        self.assertEqual(out.loc[2, "fault_id"], "T1;T2")
        self.assertEqual(out.loc[2, "temperature"], 27.0)  # both offsets, as the streamer does
        self.assertEqual(mismatches(LINES, [FAULT, second], out), [])

    def test_a_scenario_is_the_same_for_the_same_seed(self):
        a = make_scenario(LINES, 3, seed=1)
        self.assertEqual(a, make_scenario(LINES, 3, seed=1))
        self.assertNotEqual(a, make_scenario(LINES, 3, seed=2))
        self.assertEqual({f.sensor for f in a} - {7, 9}, set())

    def test_drift_fault_labels_match_streamer_injection(self):
        drift_lines = [
            f"2004-03-16 {14 + m // 60:02d}:{m % 60:02d}:00.0 {m} 7 20.0 35.0 900 2.6"
            for m in range(0, 120, 15)
        ]
        drift = Fault(
            "D1",
            "drift",
            7,
            datetime(2004, 3, 16, 14, 0),
            120,
            {"celsius_per_hour": 1.0, "max_celsius": 1.2},
        )
        out = apply_and_label(to_frame(drift_lines), [drift])
        self.assertEqual(out.loc[0, "label"], 0)  # t == start has delta 0.0
        self.assertTrue((out.loc[1:, "label"] == 1).all())
        self.assertAlmostEqual(out.loc[4, "temperature"], 21.0)  # 1 hour -> +1.0 C
        self.assertAlmostEqual(out.loc[7, "temperature"], 21.2)  # capped at +1.2 C
        self.assertEqual(mismatches(drift_lines, [drift], out), [])

    def test_make_scenario_anchors_faults_on_discontinuous_days(self):
        discontinuous = [
            "2004-02-28 01:00:00.0 1 7 20.0 35.0 900 2.6",
            "2004-02-28 01:05:00.0 2 7 20.0 35.0 900 2.6",
            "2004-03-21 10:00:00.0 3 7 22.0 35.0 900 2.6",
            "2004-03-21 10:05:00.0 4 7 22.0 35.0 900 2.6",
        ]
        faults = make_scenario(discontinuous, 10, seed=5)
        days = {f.start.strftime("%Y-%m-%d") for f in faults}
        self.assertTrue(days <= {"2004-02-28", "2004-03-21"}, days)


if __name__ == "__main__":
    unittest.main()

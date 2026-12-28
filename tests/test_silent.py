"""A silent fault drops the sensor's rows inside its window and nothing else."""

import unittest
from datetime import datetime

from src.streamer.inject import inject, silenced
from src.streamer.scenario import Fault

FAULT = Fault("C06", "silent", 48, datetime(2004, 3, 16, 14, 10), 60.0)


def row(time: str, mote: int) -> str:
    return f"2004-03-16 {time} 1 {mote} 20.0 38.0 40.0 2.7"


class SilentTest(unittest.TestCase):
    def test_rows_of_the_sensor_in_the_window_are_dropped(self):
        self.assertTrue(silenced(row("14:10:00.000000", 48), [FAULT]))
        self.assertTrue(silenced(row("15:09:59.000000", 48), [FAULT]))

    def test_other_sensors_and_other_times_are_kept(self):
        self.assertFalse(silenced(row("14:30:00.000000", 47), [FAULT]))
        self.assertFalse(silenced(row("14:09:59.000000", 48), [FAULT]))
        self.assertFalse(silenced(row("15:10:00.000000", 48), [FAULT]))

    def test_inject_leaves_the_row_text_alone(self):
        line = row("14:30:00.000000", 48)
        self.assertEqual(inject(line, [FAULT]), line)


if __name__ == "__main__":
    unittest.main()

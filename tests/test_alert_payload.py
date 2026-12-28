import json
import unittest
from datetime import datetime
from pathlib import Path

from pydantic import ValidationError

from src.alert_receiver.payload import Alert, alert_id

SAMPLE = json.loads((Path(__file__).parent / "alert-sample.json").read_text())


class PayloadTest(unittest.TestCase):
    def test_the_documented_sample_is_a_valid_alert(self):
        alert = Alert.model_validate(SAMPLE)
        self.assertEqual(alert.moteid, 7)
        self.assertEqual(alert.location.x, 21.5)
        self.assertEqual(alert.alert_id, alert_id(7, datetime(2004, 3, 20, 0, 35)))

    def test_an_unknown_field_a_bad_sensor_or_a_score_above_one_is_refused(self):
        for change in ({"extra": 1}, {"moteid": 99}, {"fault_score": 1.5}):
            with self.assertRaises(ValidationError, msg=str(change)):
                Alert.model_validate(SAMPLE | change)

    def test_the_same_sensor_and_window_give_the_same_id(self):
        window = datetime(2004, 3, 20, 0, 35)
        self.assertEqual(alert_id(7, window), alert_id(7, window))
        self.assertNotEqual(alert_id(7, window), alert_id(8, window))


if __name__ == "__main__":
    unittest.main()

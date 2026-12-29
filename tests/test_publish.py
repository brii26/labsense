import json
import unittest
from datetime import UTC, datetime

from src.ingestion.contract import parse
from src.streamer.publish import to_message


class MessageTest(unittest.TestCase):
    def test_key_is_the_sensor_id_and_matches_the_body(self):
        sent_at = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
        key, value = to_message(
            "2004-03-16 14:03:45.357532 50531 48 21.4192 35.5072 920 2.49546",
            send_time=sent_at,
        )
        body = json.loads(value)
        self.assertEqual((key, body["moteid"]), ("48", 48))
        self.assertEqual(body["temperature"], 21.4192)
        self.assertEqual(body["timestamp"], "2004-03-16T14:03:45.357532")
        self.assertEqual(body["send_time"], sent_at.isoformat())
        parsed = parse(value)
        self.assertEqual(parsed.send_time, sent_at)

    def test_short_row_has_nulls_not_a_crash(self):
        key, value = to_message("2004-03-16 14:03:45.357532 50531 48 21.4192")
        self.assertEqual(key, "48")
        self.assertIsNone(json.loads(value)["voltage"])

    def test_row_without_a_sensor_has_no_key(self):
        self.assertIsNone(to_message("2004-03-16 14:03:45.357532")[0])

    def test_non_numeric_fields_pass_through_to_contract_dlq(self):
        from pydantic import ValidationError

        key, value = to_message("2004-03-16 14:03:45.0 10 48 bad_temp 35.0 900.0 2.6")
        self.assertEqual(key, "48")
        self.assertEqual(json.loads(value)["temperature"], "bad_temp")
        with self.assertRaises(ValidationError):
            parse(value)


if __name__ == "__main__":
    unittest.main()

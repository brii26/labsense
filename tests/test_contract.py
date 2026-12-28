import json
import unittest

from pydantic import ValidationError

from src.ingestion.contract import error_reason, parse

GOOD = {
    "moteid": 48,
    "timestamp": "2004-03-16T14:03:45.357532",
    "epoch": 50531,
    "temperature": 21.4,
    "humidity": 35.5,
    "light": 920.0,
    "voltage": 2.49,
}


def reason(**change) -> str:
    body = {**GOOD, **change}
    body = {k: v for k, v in body.items() if v != "DROP"}
    try:
        parse(json.dumps(body))
    except ValidationError as e:
        return error_reason(e)
    raise AssertionError(f"accepted {body}")


class ContractTest(unittest.TestCase):
    def test_valid_sample_parses(self):
        r = parse(json.dumps(GOOD))
        self.assertEqual((r.moteid, r.temperature), (48, 21.4))

    def test_each_invalid_sample_fails_for_its_field(self):
        cases = {
            "moteid": 99,
            "temperature": 122.0,
            "humidity": -4.0,
            "light": -1.0,
            "voltage": 9.0,
            "epoch": -5,
            "timestamp": "yesterday",
        }
        for field, bad in cases.items():
            with self.subTest(field=field):
                self.assertTrue(reason(**{field: bad}).startswith(f"{field}:"))

    def test_missing_and_null_and_extra_fields_fail(self):
        self.assertEqual(reason(voltage="DROP"), "voltage: missing")
        self.assertTrue(reason(humidity=None).startswith("humidity:"))
        self.assertEqual(reason(color="red"), "color: extra_forbidden")

    def test_not_json_fails_as_body(self):
        with self.assertRaises(ValidationError) as ctx:
            parse("{broken")
        self.assertTrue(error_reason(ctx.exception).startswith("body:"))


if __name__ == "__main__":
    unittest.main()

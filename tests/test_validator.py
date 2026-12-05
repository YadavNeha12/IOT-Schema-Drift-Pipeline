"""Tests for Pydantic validation."""
import unittest

from data_transformation.transformer import normalize_record, transform_batch
from validation.validator import validate_batch


def run_validation(raw_record):
    """Transform one raw record and validate it. Returns (valid_rows, rejected_rows)."""
    df = transform_batch([normalize_record(raw_record)])
    return validate_batch(df, [{"raw": raw_record, "schema_version": "v1"}])


GOOD = {"sensor_id": "S1", "temperature": 25.0, "humidity": 50.0, "location": "Pune",
        "timestamp": "2026-12-03T10:00:00+00:00"}


class TestValidator(unittest.TestCase):
    def test_good_record_is_valid(self):
        valid, rejected = run_validation(GOOD)
        self.assertEqual((len(valid), len(rejected)), (1, 0))
        self.assertEqual(valid[0]["sensor_id"], "S1")

    def test_temperature_out_of_range_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, temperature=150.0))
        self.assertEqual((len(valid), len(rejected)), (0, 1))
        self.assertIn("temperature", rejected[0]["error_reason"])

    def test_humidity_above_100_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, humidity=120.0))
        self.assertEqual(len(rejected), 1)

    def test_missing_humidity_is_rejected(self):
        record = dict(GOOD)
        del record["humidity"]
        valid, rejected = run_validation(record)
        self.assertEqual(len(rejected), 1)
        self.assertIn("humidity", rejected[0]["error_reason"])

    def test_empty_sensor_id_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, sensor_id=""))
        self.assertEqual(len(rejected), 1)

    def test_text_temperature_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, temperature="hot"))
        self.assertEqual(len(rejected), 1)

    def test_bad_timestamp_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, timestamp="not-a-date"))
        self.assertEqual(len(rejected), 1)

    def test_optional_fields_can_be_missing(self):
        valid, rejected = run_validation(GOOD)       # no battery_level / firmware_version
        self.assertIsNone(valid[0]["battery_level"])

    def test_battery_out_of_range_is_rejected(self):
        valid, rejected = run_validation(dict(GOOD, battery_level=500))
        self.assertEqual(len(rejected), 1)


if __name__ == "__main__":
    unittest.main()

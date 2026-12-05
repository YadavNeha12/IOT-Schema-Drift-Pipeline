"""Tests for field normalization, type conversion, cleaning and enrichment."""
import unittest

from data_transformation.transformer import (
    clean_number, clean_text, clean_timestamp, normalize_field_name, normalize_record,
    transform_batch, enrich_readings,
)


class TestNormalizeNames(unittest.TestCase):
    def test_field_names_become_standard_names(self):
        self.assertEqual(normalize_field_name("SensorID"), "sensor_id")
        self.assertEqual(normalize_field_name("device_id"), "sensor_id")
        self.assertEqual(normalize_field_name("deviceId"), "sensor_id")
        self.assertEqual(normalize_field_name("temp_c"), "temperature")
        self.assertEqual(normalize_field_name("Hum"), "humidity")
        self.assertEqual(normalize_field_name("place"), "location")
        self.assertEqual(normalize_field_name("TS"), "timestamp")

    def test_unknown_fields_go_to_extra_data(self):
        record = normalize_record({"sensor_id": "S1", "co2_ppm": 400})
        self.assertEqual(record["extra_data"], {"co2_ppm": 400})
        self.assertNotIn("co2_ppm", record)


class TestCleaningFunctions(unittest.TestCase):
    def test_clean_number(self):
        self.assertEqual(clean_number(27), 27.0)
        self.assertEqual(clean_number("27.5"), 27.5)
        self.assertEqual(clean_number("55%"), 55.0)
        self.assertEqual(clean_number("33.1 C"), 33.1)
        self.assertEqual(clean_number("30°C"), 30.0)
        self.assertIsNone(clean_number("hot"))
        self.assertIsNone(clean_number(None))
        self.assertIsNone(clean_number(True))

    def test_clean_text(self):
        self.assertEqual(clean_text("  sensor-1 ", "upper"), "SENSOR-1")
        self.assertEqual(clean_text("MUMBAI", "title"), "Mumbai")
        self.assertIsNone(clean_text(None))

    def test_clean_timestamp(self):
        from_text = clean_timestamp("2026-12-03T10:00:00+00:00")
        from_epoch = clean_timestamp(1796292000)
        self.assertEqual(from_text.year, 2026)
        self.assertEqual(from_epoch.year, 2026)
        self.assertIsNone(clean_timestamp("not-a-date"))
        self.assertIsNone(clean_timestamp(None))


class TestPandasTransform(unittest.TestCase):
    def test_missing_columns_are_created(self):
        df = transform_batch([normalize_record({"sensor_id": "s1"})])
        for column in ["temperature", "humidity", "location", "timestamp", "battery_level"]:
            self.assertIn(column, df.columns)

    def test_enrichment_adds_new_columns(self):
        rows = enrich_readings([{"sensor_id": "S1", "temperature": 30.0, "humidity": 50.0}])
        self.assertEqual(rows[0]["temperature_f"], 86.0)
        self.assertEqual(rows[0]["comfort_status"], "COMFORTABLE")
        self.assertIn("processed_at", rows[0])

    def test_comfort_status_levels(self):
        rows = enrich_readings([
            {"temperature": 10.0}, {"temperature": 25.0}, {"temperature": 33.0}, {"temperature": 40.0},
        ])
        self.assertEqual([r["comfort_status"] for r in rows],
                         ["COLD", "COMFORTABLE", "HOT", "VERY_HOT"])


if __name__ == "__main__":
    unittest.main()

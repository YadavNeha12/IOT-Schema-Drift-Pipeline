"""Tests for drift detection and the schema registry."""
import os
import tempfile
import unittest

from schema_management.drift_detector import classify_compatibility, detect_drift, get_field_types
from schema_management.schema_registry import SchemaRegistry

BASELINE = {"sensor_id": "string", "temperature": "number", "humidity": "number",
            "location": "string", "timestamp": "string"}

NORMAL = {"sensor_id": "S1", "temperature": 25.0, "humidity": 50.0, "location": "Pune",
          "timestamp": "2026-12-03T10:00:00+00:00"}


class TestDriftDetector(unittest.TestCase):
    def test_no_drift_for_normal_record(self):
        report = detect_drift(NORMAL, BASELINE)
        self.assertFalse(report["has_drift"])

    def test_new_field_is_detected(self):
        record = dict(NORMAL, battery_level=80)
        report = detect_drift(record, BASELINE)
        self.assertEqual(report["new_fields"], {"battery_level": "number"})

    def test_missing_field_is_detected(self):
        record = dict(NORMAL)
        del record["humidity"]
        report = detect_drift(record, BASELINE)
        self.assertEqual(report["missing_fields"], ["humidity"])

    def test_type_change_is_detected(self):
        record = dict(NORMAL, temperature="25.0")
        report = detect_drift(record, BASELINE)
        self.assertEqual(report["type_changes"]["temperature"],
                         {"expected": "number", "received": "string"})

    def test_integer_instead_of_float_is_not_drift(self):
        record = dict(NORMAL, temperature=25)    # 25 (int) and 25.0 (float) are both JSON numbers
        self.assertFalse(detect_drift(record, BASELINE)["has_drift"])

    def test_renamed_field_shows_as_new_plus_missing(self):
        record = {"device_id": "S1", "temperature": 25.0, "humidity": 50.0,
                  "location": "Pune", "timestamp": "2026-12-03T10:00:00+00:00"}
        report = detect_drift(record, BASELINE)
        self.assertIn("device_id", report["new_fields"])
        self.assertIn("sensor_id", report["missing_fields"])


class TestCompatibility(unittest.TestCase):
    def mode(self, record):
        return classify_compatibility(detect_drift(record, BASELINE))

    def test_no_drift(self):
        self.assertEqual(self.mode(NORMAL), "NONE")

    def test_new_field_is_compatible(self):
        self.assertEqual(self.mode(dict(NORMAL, battery_level=80)), "COMPATIBLE")

    def test_type_change_is_convertible(self):
        self.assertEqual(self.mode(dict(NORMAL, temperature="25.0")), "CONVERTIBLE")

    def test_missing_field_is_breaking(self):
        record = dict(NORMAL)
        del record["humidity"]
        self.assertEqual(self.mode(record), "BREAKING")


class TestSchemaRegistry(unittest.TestCase):
    def setUp(self):
        self.temp_folder = tempfile.TemporaryDirectory()
        self.registry_path = os.path.join(self.temp_folder.name, "registry.json")

    def tearDown(self):
        self.temp_folder.cleanup()

    def test_new_registry_starts_with_v1(self):
        registry = SchemaRegistry(self.registry_path)
        self.assertEqual(registry.find_version(BASELINE), "v1")

    def test_new_structure_gets_new_version_only_once(self):
        registry = SchemaRegistry(self.registry_path)
        fields = get_field_types(dict(NORMAL, battery_level=80))
        version_first, is_new_first = registry.register_if_new(fields)
        version_second, is_new_second = registry.register_if_new(fields)
        self.assertEqual((version_first, is_new_first), ("v2", True))
        self.assertEqual((version_second, is_new_second), ("v2", False))

    def test_versions_are_remembered_after_restart(self):
        registry = SchemaRegistry(self.registry_path)
        registry.register_if_new(get_field_types(dict(NORMAL, battery_level=80)))
        reloaded = SchemaRegistry(self.registry_path)     # simulate restarting the pipeline
        self.assertEqual(len(reloaded.versions), 2)


if __name__ == "__main__":
    unittest.main()

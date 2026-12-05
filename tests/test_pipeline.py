"""
End-to-end tests of the processing pipeline (everything except Kafka and PostgreSQL):
JSON text -> drift detection -> Pandas transformation -> Pydantic validation -> enrichment
"""
import os
import tempfile
import unittest

from consumer.batch_processor import process_batch
from monitoring.metrics import PipelineStats
from schema_management.schema_registry import SchemaRegistry
from tests.helpers import load_sample_messages


class TestPipeline(unittest.TestCase):
    def setUp(self):
        self.temp_folder = tempfile.TemporaryDirectory()
        self.registry = SchemaRegistry(os.path.join(self.temp_folder.name, "registry.json"))

    def tearDown(self):
        self.temp_folder.cleanup()

    def test_v1_normal_data(self):
        valid, rejected = process_batch(load_sample_messages("v1_normal.json"), self.registry)
        self.assertEqual((len(valid), len(rejected)), (3, 0))
        self.assertEqual({row["schema_version"] for row in valid}, {"v1"})

    def test_v2_new_fields_do_not_break_pipeline(self):
        valid, rejected = process_batch(load_sample_messages("v2_new_fields.json"), self.registry)
        self.assertEqual((len(valid), len(rejected)), (2, 0))
        self.assertEqual(valid[0]["battery_level"], 87.0)
        self.assertEqual(valid[1]["extra_data"], {"co2_ppm": 412})   # unknown field is kept

    def test_v3_type_changes_are_converted(self):
        valid, rejected = process_batch(load_sample_messages("v3_type_changes.json"), self.registry)
        self.assertEqual((len(valid), len(rejected)), (2, 0))
        self.assertEqual(valid[0]["sensor_id"], "SENSOR-002")     # spaces removed, uppercase
        self.assertEqual(valid[0]["temperature"], 26.8)           # "26.8" -> 26.8
        self.assertEqual(valid[0]["humidity"], 64.5)              # "64.5%" -> 64.5
        self.assertEqual(valid[0]["location"], "Pune")            # "PUNE" -> "Pune"
        self.assertEqual(valid[0]["timestamp"].year, 2026)        # epoch -> datetime

    def test_v4_renamed_fields_are_normalized(self):
        valid, rejected = process_batch(load_sample_messages("v4_renamed_fields.json"), self.registry)
        self.assertEqual((len(valid), len(rejected)), (2, 0))
        self.assertEqual(valid[0]["sensor_id"], "SENSOR-003")
        self.assertEqual(valid[0]["temperature"], 24.9)
        self.assertEqual(valid[0]["location"], "Delhi")

    def test_missing_field_is_rejected_but_pipeline_continues(self):
        messages = load_sample_messages("missing_field.json") + load_sample_messages("v1_normal.json")
        valid, rejected = process_batch(messages, self.registry)
        self.assertEqual((len(valid), len(rejected)), (3, 1))
        self.assertIn("humidity", rejected[0]["error_reason"])

    def test_invalid_values_are_rejected(self):
        valid, rejected = process_batch(load_sample_messages("invalid_values.json"), self.registry)
        self.assertEqual((len(valid), len(rejected)), (0, 4))

    def test_broken_json_is_rejected(self):
        messages = ['{"sensor_id": "S1", "temperature": ', "[1, 2, 3]"] + load_sample_messages("v1_normal.json")
        valid, rejected = process_batch(messages, self.registry)
        self.assertEqual((len(valid), len(rejected)), (3, 2))
        self.assertTrue(rejected[0]["error_reason"].startswith("Invalid JSON"))

    def test_new_schema_versions_are_registered(self):
        messages = (load_sample_messages("v1_normal.json") + load_sample_messages("v2_new_fields.json")
                    + load_sample_messages("v3_type_changes.json") + load_sample_messages("v4_renamed_fields.json"))
        process_batch(messages, self.registry)
        # v1 baseline + v2 (battery+firmware) + v2b (with co2) + v3 (types) + v4 (renamed) + v4b (camelCase names)
        self.assertGreaterEqual(len(self.registry.versions), 5)

    def test_breaking_change_is_recorded_with_compatibility(self):
        process_batch(load_sample_messages("v4_renamed_fields.json") + load_sample_messages("v2_new_fields.json"),
                      self.registry)
        modes = {info.get("compatibility") for info in self.registry.versions.values()}
        self.assertIn("BREAKING", modes)       # renamed fields
        self.assertIn("COMPATIBLE", modes)     # new fields only

    def test_mixed_batch_keeps_running(self):
        messages = []
        for name in ["v1_normal.json", "v2_new_fields.json", "v3_type_changes.json",
                     "v4_renamed_fields.json", "missing_field.json", "invalid_values.json"]:
            messages += load_sample_messages(name)
        stats = PipelineStats()
        valid, rejected = process_batch(messages, self.registry, stats)
        self.assertEqual(len(valid), 9)       # 3 + 2 + 2 + 2
        self.assertEqual(len(rejected), 5)    # 1 missing + 4 invalid
        self.assertEqual(stats.total_received, 14)


if __name__ == "__main__":
    unittest.main()

"""
demo_without_kafka.py - shows the whole processing logic WITHOUT Kafka or PostgreSQL.
Good for a quick demo or for checking your Python setup.

Run (from the project root):   python -m tests.demo_without_kafka
"""
import os
import tempfile

from consumer.batch_processor import process_batch
from monitoring.metrics import PipelineStats
from schema_management.schema_registry import SchemaRegistry
from tests.helpers import load_sample_messages

SAMPLE_FILES = ["v1_normal.json", "v2_new_fields.json", "v3_type_changes.json",
                "v4_renamed_fields.json", "missing_field.json", "invalid_values.json"]


def main():
    # Use a temporary registry so the real schema_registry.json stays untouched
    with tempfile.TemporaryDirectory() as folder:
        registry = SchemaRegistry(os.path.join(folder, "registry.json"))
        stats = PipelineStats()

        for file_name in SAMPLE_FILES:
            messages = load_sample_messages(file_name)
            print("\n" + "=" * 70)
            print(f"INPUT FILE: {file_name}")
            for text in messages:
                print("  in :", text)

            valid_rows, rejected_rows = process_batch(messages, registry, stats)

            for row in valid_rows:
                print(f"  OK : [{row['schema_version']}] {row['sensor_id']} | {row['temperature']} C "
                      f"({row['temperature_f']} F) | {row['humidity']}% | {row['location']} | "
                      f"{row['timestamp']:%Y-%m-%d %H:%M:%S} | battery={row['battery_level']} | "
                      f"{row['comfort_status']} | extra={row['extra_data']}")
            for row in rejected_rows:
                print(f"  BAD: [{row['schema_version']}] {row['error_reason']}")

        print("\n" + "=" * 70)
        print("SCHEMA VERSIONS FOUND:")
        for name, info in registry.versions.items():
            print(f"  {name}: {info['fields']}")
        print("\nSUMMARY:", stats.summary_text())


if __name__ == "__main__":
    main()

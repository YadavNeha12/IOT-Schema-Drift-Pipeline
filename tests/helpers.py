"""Small helper functions shared by the test files."""
import json
import os

SAMPLE_FOLDER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample_data")


def load_sample_messages(file_name):
    """Read a sample JSON file and return its records as JSON TEXT (like Kafka messages)."""
    with open(os.path.join(SAMPLE_FOLDER, file_name), "r", encoding="utf-8") as file:
        records = json.load(file)
    return [json.dumps(record) for record in records]

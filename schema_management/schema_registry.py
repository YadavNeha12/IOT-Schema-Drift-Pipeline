"""
schema_registry.py - remembers every schema version the pipeline has seen.

A "schema version" is just a unique set of {field name: field type}.
The versions are saved in schema_registry.json so they are remembered
even after the pipeline is restarted.

    v1 -> the baseline (given in the JSON file)
    v2, v3, ... -> created automatically the first time a new structure is seen
"""
import json
import os
from datetime import datetime, timezone

from monitoring.logger_setup import get_error_logger

error_logger = get_error_logger()

# Used if the registry file is missing or damaged
DEFAULT_BASELINE = {
    "sensor_id": "string",
    "temperature": "number",
    "humidity": "number",
    "location": "string",
    "timestamp": "string",
}


class SchemaRegistry:
    def __init__(self, file_path):
        self.file_path = file_path
        self.versions = {}
        self._load()

    def _load(self):
        """Read the registry from disk. If it is missing or broken, start with the baseline."""
        if os.path.exists(self.file_path):
            try:
                with open(self.file_path, "r", encoding="utf-8") as file:
                    self.versions = json.load(file)["versions"]
                return
            except (json.JSONDecodeError, KeyError, OSError) as error:
                error_logger.error(f"Schema registry file is damaged ({error}). Starting again from v1.")

        self.versions = {
            "v1": {
                "fields": dict(DEFAULT_BASELINE),
                "first_seen": datetime.now(timezone.utc).isoformat(),
                "compatibility": "BASELINE",
                "description": "Baseline schema (the original sensor format)",
            }
        }
        self._save()

    def _save(self):
        """Write the registry to disk."""
        try:
            with open(self.file_path, "w", encoding="utf-8") as file:
                json.dump({"versions": self.versions}, file, indent=2)
        except OSError as error:
            error_logger.error(f"Could not save schema registry: {error}")

    def get_baseline_fields(self):
        """The baseline schema is always version v1."""
        return self.versions["v1"]["fields"]

    def find_version(self, fields):
        """Return the version name whose fields match exactly, or None."""
        for version_name, info in self.versions.items():
            if info["fields"] == fields:   # dictionary comparison ignores the order of fields
                return version_name
        return None

    def register_if_new(self, fields, compatibility="NONE"):
        """
        Give a version name to this set of fields (and remember its compatibility mode).
        Returns (version_name, is_new).  is_new is True only the first time we see it.
        """
        existing_version = self.find_version(fields)
        if existing_version:
            return existing_version, False

        new_version = f"v{len(self.versions) + 1}"
        self.versions[new_version] = {
            "fields": fields,
            "first_seen": datetime.now(timezone.utc).isoformat(),
            "compatibility": compatibility,
            "description": "Registered automatically by the drift detector",
        }
        self._save()
        return new_version, True

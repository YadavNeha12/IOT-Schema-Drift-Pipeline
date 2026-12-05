"""
batch_processor.py - the "brain" of the pipeline.

It takes a list of raw messages (text) and returns two lists:
    valid_rows    -> clean records ready for PostgreSQL
    rejected_rows -> bad records (with the reason) that go to the rejected_records table

Steps for every batch:
    1. Parse the JSON text
    2. Detect schema drift + give the record a schema version
    3. Normalize field names, convert types, clean values   (Pandas)
    4. Validate every record                                (Pydantic)
    5. Enrich the valid records                             (Pandas)

This file does NOT use Kafka or PostgreSQL, so it can be tested on its own.
"""
import json

from data_transformation.transformer import normalize_record, transform_batch, enrich_readings
from monitoring.logger_setup import get_invalid_logger, get_schema_logger
from monitoring.alerts import send_alert
from schema_management.drift_detector import (
    classify_compatibility, detect_drift, describe_drift, get_field_types,
)
from validation.validator import validate_batch, raw_to_text

schema_logger = get_schema_logger()
invalid_logger = get_invalid_logger()


def handle_schema_drift(record, registry):
    """
    Check one record for drift, register new schema versions, write the logs.
    Returns (schema_version, drift_found)
    """
    report = detect_drift(record, registry.get_baseline_fields())
    compatibility = classify_compatibility(report)
    version, is_new_version = registry.register_if_new(get_field_types(record), compatibility)

    if is_new_version:
        description = describe_drift(report)
        schema_logger.warning(f"NEW SCHEMA VERSION {version} [{compatibility}] detected -> {description}")
        # Alert a human: CRITICAL if a strict pipeline would have broken, otherwise WARNING
        severity = "CRITICAL" if compatibility == "BREAKING" else "WARNING"
        send_alert(severity, f"Schema drift: new version {version} ({compatibility})", description)
    elif report["has_drift"]:
        schema_logger.info(f"Known drifted schema {version} seen again -> {describe_drift(report)}")
    return version, report["has_drift"]


def make_rejected_row(raw, reason, version):
    return {"raw_data": raw_to_text(raw), "error_reason": reason, "schema_version": version}


def process_batch(raw_messages, registry, stats=None):
    """Run the whole processing for one micro-batch. See the file description above."""
    rejected_rows = []
    parsed = []            # records that were valid JSON
    drift_count = 0

    # ---- Steps 1 and 2: parse JSON and detect drift ----
    for text in raw_messages:
        try:
            record = json.loads(text)
        except (json.JSONDecodeError, TypeError) as error:
            reason = f"Invalid JSON: {error}"
            invalid_logger.warning(f"REJECTED: {reason} | raw={text!r}")
            rejected_rows.append(make_rejected_row(text, reason, None))
            continue

        if not isinstance(record, dict):
            reason = "JSON is valid but it is not an object (expected {...})"
            invalid_logger.warning(f"REJECTED: {reason} | raw={text!r}")
            rejected_rows.append(make_rejected_row(text, reason, None))
            continue

        version, drift_found = handle_schema_drift(record, registry)
        if drift_found:
            drift_count += 1
        parsed.append({"raw": record, "version": version})

    valid_rows = []
    if parsed:
        # ---- Step 3: transform with Pandas ----
        normalized = [normalize_record(item["raw"]) for item in parsed]
        df = transform_batch(normalized)

        # ---- Step 4: validate with Pydantic ----
        meta = [{"raw": item["raw"], "schema_version": item["version"]} for item in parsed]
        valid_rows, bad_rows = validate_batch(df, meta)
        rejected_rows.extend(bad_rows)

        # ---- Step 5: enrich ----
        valid_rows = enrich_readings(valid_rows)

    if stats is not None:
        stats.record_batch(len(raw_messages), len(valid_rows), len(rejected_rows), drift_count)
    return valid_rows, rejected_rows

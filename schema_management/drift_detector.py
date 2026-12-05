"""
drift_detector.py - finds schema drift in ONE incoming JSON record.

Schema drift = the structure of the incoming data changes. We look for 3 things:
    1. NEW fields       (e.g. the sensor suddenly sends "battery_level")
    2. MISSING fields   (e.g. "humidity" is not sent any more)
    3. TYPE changes     (e.g. temperature was a number 27.5, now it is the text "27.5")

We compare the record with the baseline schema (version v1).
"""


def get_json_type(value):
    """Return the JSON type name of a Python value."""
    if value is None:
        return "null"
    if isinstance(value, bool):          # check bool BEFORE int (True is also an int in Python)
        return "boolean"
    if isinstance(value, (int, float)):  # JSON has only one "number" type
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return "unknown"


def get_field_types(record):
    """Return {field_name: json_type} for a record. This is the record's 'schema'."""
    return {name: get_json_type(value) for name, value in record.items()}


def detect_drift(record, baseline_fields):
    """
    Compare a record with the baseline schema.

    Returns a dictionary:
        new_fields     -> {field: type} fields that are not in the baseline
        missing_fields -> [field, ...]  baseline fields that the record does not have
        type_changes   -> {field: {"expected": type, "received": type}}
        has_drift      -> True if anything above is not empty
    """
    current_fields = get_field_types(record)

    new_fields = {}
    for name, field_type in current_fields.items():
        if name not in baseline_fields:
            new_fields[name] = field_type

    missing_fields = []
    for name in baseline_fields:
        if name not in current_fields:
            missing_fields.append(name)

    type_changes = {}
    for name, field_type in current_fields.items():
        if name in baseline_fields and field_type != baseline_fields[name]:
            type_changes[name] = {"expected": baseline_fields[name], "received": field_type}

    return {
        "new_fields": new_fields,
        "missing_fields": missing_fields,
        "type_changes": type_changes,
        "has_drift": bool(new_fields or missing_fields or type_changes),
    }


def classify_compatibility(report):
    """
    Compatibility mode of a drifted record, compared with the baseline schema:

        NONE        no drift at all
        COMPATIBLE  only NEW fields were added            -> old pipeline logic still works
        CONVERTIBLE the data TYPE changed                 -> works after type casting
        BREAKING    fields are MISSING (removed / renamed) -> a strict pipeline would fail
    """
    if not report["has_drift"]:
        return "NONE"
    if report["missing_fields"]:
        return "BREAKING"
    if report["type_changes"]:
        return "CONVERTIBLE"
    return "COMPATIBLE"


def describe_drift(report):
    """Turn a drift report into one readable line for the log file."""
    parts = []
    if report["new_fields"]:
        parts.append(f"NEW fields: {report['new_fields']}")
    if report["missing_fields"]:
        parts.append(f"MISSING fields: {report['missing_fields']}")
    if report["type_changes"]:
        parts.append(f"TYPE changes: {report['type_changes']}")
    return " | ".join(parts) if parts else "no drift"

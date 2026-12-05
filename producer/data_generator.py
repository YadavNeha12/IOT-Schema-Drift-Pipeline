"""
data_generator.py - creates fake IoT sensor readings (as Python dictionaries).

Each function creates one "version" of the sensor message so we can test schema drift:

    v1       normal message (the baseline)
    v2       NEW fields added:  battery_level, firmware_version
    v3       DATA TYPES changed: temperature/humidity are text, timestamp is an epoch number
    v4       field NAMES changed: device_id, temp_c, hum, place, ts
    missing  a required field (humidity) is MISSING
    invalid  wrong values (out of range, empty id, text instead of number, bad date, broken JSON)
"""
import random
from datetime import datetime, timezone

SENSOR_IDS = ["SENSOR-001", "SENSOR-002", "SENSOR-003", "SENSOR-004", "SENSOR-005"]
LOCATIONS = ["Mumbai", "Pune", "Delhi", "Chennai", "Bengaluru"]


def _random_values():
    """Random values shared by all versions."""
    return {
        "sensor_id": random.choice(SENSOR_IDS),
        "temperature": round(random.uniform(18, 38), 1),
        "humidity": round(random.uniform(30, 90), 1),
        "location": random.choice(LOCATIONS),
        "now": datetime.now(timezone.utc),
    }


def generate_v1():
    """Version 1 - the original format."""
    v = _random_values()
    return {
        "sensor_id": v["sensor_id"],
        "temperature": v["temperature"],
        "humidity": v["humidity"],
        "location": v["location"],
        "timestamp": v["now"].isoformat(),
    }


def generate_v2():
    """Version 2 - same as v1 + two NEW fields."""
    record = generate_v1()
    record["battery_level"] = random.randint(10, 100)
    record["firmware_version"] = random.choice(["1.0.2", "1.1.0", "2.0.0"])
    return record


def generate_v3():
    """Version 3 - same field names, but DIFFERENT DATA TYPES (and messy text)."""
    v = _random_values()
    return {
        "sensor_id": "  " + v["sensor_id"].lower() + " ",      # extra spaces + lowercase
        "temperature": str(v["temperature"]),                    # "27.5" instead of 27.5
        "humidity": f"{v['humidity']}%",                         # "55.0%" instead of 55.0
        "location": v["location"].upper(),                       # "MUMBAI"
        "timestamp": int(v["now"].timestamp()),                  # epoch number, not text
    }


def generate_v4():
    """Version 4 - the sensor firmware RENAMED the fields."""
    v = _random_values()
    return {
        "device_id": v["sensor_id"],
        "temp_c": v["temperature"],
        "hum": v["humidity"],
        "place": v["location"].lower(),
        "ts": v["now"].isoformat(),
    }


def generate_missing_field():
    """A required field (humidity) is missing."""
    record = generate_v1()
    del record["humidity"]
    return record


def generate_invalid():
    """Different kinds of bad data. Returns a dict, or a plain broken-JSON string."""
    problem = random.choice(["range", "empty_id", "text_temperature", "bad_date", "broken_json"])
    record = generate_v1()
    if problem == "range":
        record["temperature"] = 150.0       # impossible temperature
        record["humidity"] = 120.0          # humidity cannot be above 100%
    elif problem == "empty_id":
        record["sensor_id"] = ""
    elif problem == "text_temperature":
        record["temperature"] = "hot"
    elif problem == "bad_date":
        record["timestamp"] = "not-a-date"
    else:
        return '{"sensor_id": "SENSOR-001", "temperature": 25.5, '   # broken JSON text
    return record


MESSAGE_TYPES = {
    "v1": generate_v1,
    "v2": generate_v2,
    "v3": generate_v3,
    "v4": generate_v4,
    "missing": generate_missing_field,
    "invalid": generate_invalid,
}

# In "mixed" mode, how often each type is chosen (higher number = more often)
MIXED_WEIGHTS = {"v1": 50, "v2": 15, "v3": 10, "v4": 10, "missing": 5, "invalid": 10}


def generate_message(mode="mixed"):
    """Return (message_type, message). mode can be v1, v2, v3, v4, missing, invalid or mixed."""
    if mode == "mixed":
        mode = random.choices(list(MIXED_WEIGHTS), weights=list(MIXED_WEIGHTS.values()))[0]
    return mode, MESSAGE_TYPES[mode]()

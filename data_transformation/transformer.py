"""
transformer.py - cleans and converts the raw sensor records using Pandas.

The 4 transformation jobs required by the project:
    1. NORMALIZE field names  (SensorID, device_id, temp_c ...  ->  sensor_id, temperature ...)
    2. CONVERT data types     ("27.5" -> 27.5,  "55%" -> 55.0,  1767225600 -> datetime)
    3. CLEAN values           (remove spaces, make sensor_id UPPERCASE, location Title Case)
    4. ENRICH records         (add temperature in Fahrenheit, comfort status, processed time)
"""
import re
from datetime import datetime, timezone

import pandas as pd

# The columns our database table expects
CORE_COLUMNS = ["sensor_id", "temperature", "humidity", "location", "timestamp"]
OPTIONAL_COLUMNS = ["battery_level", "firmware_version"]
KNOWN_COLUMNS = CORE_COLUMNS + OPTIONAL_COLUMNS

# Different names that sensors may use  ->  the standard name we use
FIELD_ALIASES = {
    "id": "sensor_id", "device_id": "sensor_id",
    "temp": "temperature", "temp_c": "temperature", "temperature_c": "temperature",
    "hum": "humidity", "humidity_percent": "humidity",
    "loc": "location", "place": "location",
    "ts": "timestamp", "time": "timestamp", "event_time": "timestamp",
    "battery": "battery_level",
    "firmware": "firmware_version",
}


# ------------------------------------------------------------------
# 1. NORMALIZE field names
# ------------------------------------------------------------------
def normalize_field_name(name):
    """'SensorID' -> 'sensor_id',  'Temp' -> 'temperature',  'device_id' -> 'sensor_id'"""
    name = name.strip()
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)   # camelCase -> camel_Case
    name = name.lower().replace(" ", "_").replace("-", "_")
    return FIELD_ALIASES.get(name, name)                   # use the standard name if we know it


def normalize_record(raw_record):
    """
    Rename the fields of one record.
    Fields we know go to the top level. Unknown NEW fields are not thrown away:
    they are kept inside "extra_data", so a new field never breaks the pipeline.
    """
    normalized = {}
    extra_data = {}
    for field_name, value in raw_record.items():
        standard_name = normalize_field_name(str(field_name))
        if standard_name in KNOWN_COLUMNS:
            if standard_name not in normalized:      # if two names map to the same field, keep the first
                normalized[standard_name] = value
        else:
            extra_data[standard_name] = value
    normalized["extra_data"] = extra_data
    return normalized


# ------------------------------------------------------------------
# 2 + 3. CONVERT types and CLEAN values (small helper functions)
# ------------------------------------------------------------------
def clean_number(value):
    """Convert 27.5, 27, "27.5", "27.5 C", "55%" into a float. Return None if impossible."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip()
        text = re.sub(r"\s*(°\s*[CcFf]|[CcFf]|%)\s*$", "", text)   # remove unit at the end
        try:
            return float(text)
        except ValueError:
            return None            # e.g. "hot" cannot become a number
    return None


def clean_text(value, case=None):
    """Remove extra spaces. case='upper' or 'title' changes the letter case."""
    if value is None or isinstance(value, (bool, dict, list)):
        return None
    text = str(value).strip()
    if case == "upper":
        text = text.upper()
    elif case == "title":
        text = text.title()
    return text


def clean_timestamp(value):
    """Convert an ISO text or an epoch number (seconds) into a UTC datetime. None if impossible."""
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float)):
            result = pd.to_datetime(value, unit="s", utc=True)          # epoch seconds
        else:
            result = pd.to_datetime(str(value).strip(), utc=True)       # "2026-12-03T10:00:00Z"
    except (ValueError, TypeError, OverflowError):
        return None
    if pd.isna(result):
        return None
    return result.to_pydatetime()


# ------------------------------------------------------------------
# Main Pandas steps
# ------------------------------------------------------------------
def dataframe_to_records(df):
    """DataFrame -> list of dictionaries, with missing values (NaN/NaT) turned into None."""
    cleaned = df.astype(object).where(df.notna(), None)
    return cleaned.to_dict("records")


def transform_batch(normalized_records):
    """
    Put a list of normalized records into a Pandas DataFrame and clean every column.
    One row = one sensor reading.
    """
    df = pd.DataFrame(normalized_records)

    # A column that no record had (for example all records were missing 'humidity')
    # must still exist, otherwise the next steps would crash.
    for column in KNOWN_COLUMNS:
        if column not in df.columns:
            df[column] = None

    df["sensor_id"] = df["sensor_id"].map(lambda value: clean_text(value, "upper"))
    df["location"] = df["location"].map(lambda value: clean_text(value, "title"))
    df["firmware_version"] = df["firmware_version"].map(clean_text)
    df["temperature"] = df["temperature"].map(clean_number)
    df["humidity"] = df["humidity"].map(clean_number)
    df["battery_level"] = df["battery_level"].map(clean_number)
    df["timestamp"] = df["timestamp"].map(clean_timestamp)
    return df


def get_comfort_status(row):
    """Simple rule used for enrichment."""
    temperature = row["temperature"]
    if temperature < 15:
        return "COLD"
    if temperature <= 30:
        return "COMFORTABLE"
    if temperature <= 35:
        return "HOT"
    return "VERY_HOT"


def enrich_readings(valid_rows):
    """
    ENRICH valid records with new useful columns:
        temperature_f   temperature in Fahrenheit
        comfort_status  COLD / COMFORTABLE / HOT / VERY_HOT
        processed_at    the time our pipeline processed the record
    """
    if not valid_rows:
        return []
    df = pd.DataFrame(valid_rows)
    df["temperature_f"] = (df["temperature"] * 9 / 5 + 32).round(2)
    df["comfort_status"] = df.apply(get_comfort_status, axis=1)
    df["processed_at"] = datetime.now(timezone.utc)
    return dataframe_to_records(df)

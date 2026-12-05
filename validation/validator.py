"""
validator.py - checks every record with Pydantic.

Pydantic lets us describe "what a good record looks like" as a Python class.
If a record breaks a rule (missing value, number out of range, empty text),
Pydantic raises a ValidationError and we REJECT the record instead of saving bad data.
"""
import json
from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field, ValidationError

from data_transformation.transformer import dataframe_to_records
from monitoring.logger_setup import get_invalid_logger

invalid_logger = get_invalid_logger()


class SensorReading(BaseModel):
    """The rules for ONE valid sensor reading."""
    sensor_id: str = Field(min_length=1, max_length=50)
    temperature: float = Field(ge=-50, le=100)      # realistic range in degrees Celsius
    humidity: float = Field(ge=0, le=100)           # percentage
    location: str = Field(min_length=1, max_length=100)
    timestamp: datetime
    # Optional fields: allowed to be missing (None), but if present they must be valid
    battery_level: Optional[float] = Field(default=None, ge=0, le=100)
    firmware_version: Optional[str] = Field(default=None, max_length=50)
    extra_data: dict = Field(default_factory=dict)   # unknown new fields from schema drift


def explain_errors(error):
    """Turn a Pydantic error into one easy sentence."""
    messages = []
    for item in error.errors():
        field_name = str(item["loc"][0]) if item["loc"] else "record"
        if item["type"] == "missing" or item.get("input") is None:
            messages.append(f"{field_name}: value is missing or not valid")
        else:
            messages.append(f"{field_name}: {item['msg']} (got {item['input']!r})")
    return "; ".join(messages)


def raw_to_text(raw):
    """Raw record (dict or text) -> text, so it can be logged and stored."""
    if isinstance(raw, str):
        return raw
    return json.dumps(raw, default=str)


def validate_batch(df, meta):
    """
    Validate each row of the transformed DataFrame.

    df   : DataFrame from transform_batch()
    meta : list with one item per row: {"raw": original record, "schema_version": "v2"}

    Returns (valid_rows, rejected_rows)
    """
    valid_rows = []
    rejected_rows = []

    records = dataframe_to_records(df)
    for record, info in zip(records, meta):
        try:
            reading = SensorReading(**record)                 # <- Pydantic checks all rules here
            row = reading.model_dump()
            row["schema_version"] = info["schema_version"]
            valid_rows.append(row)
        except ValidationError as error:
            reason = explain_errors(error)
            raw_text = raw_to_text(info["raw"])
            invalid_logger.warning(f"[{info['schema_version']}] REJECTED: {reason} | raw={raw_text}")
            rejected_rows.append({
                "raw_data": raw_text,
                "error_reason": reason,
                "schema_version": info["schema_version"],
            })
    return valid_rows, rejected_rows

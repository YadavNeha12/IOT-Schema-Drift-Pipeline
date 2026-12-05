"""
db_operations.py - saves a micro-batch into PostgreSQL.
"""
import pandas as pd
from psycopg2.extras import execute_values, Json

from database.db_connection import get_connection

INSERT_READINGS_SQL = """
    INSERT INTO sensor_readings
        (sensor_id, temperature, humidity, location, event_time, battery_level,
         firmware_version, temperature_f, comfort_status, schema_version, extra_data, processed_at)
    VALUES %s
"""

INSERT_REJECTED_SQL = """
    INSERT INTO rejected_records (raw_data, error_reason, schema_version)
    VALUES %s
"""


def to_python_datetime(value):
    """Pandas Timestamp -> normal Python datetime (what psycopg2 expects)."""
    return pd.Timestamp(value).to_pydatetime()


def to_optional_float(value):
    return None if value is None else float(value)


def save_batch(valid_rows, rejected_rows):
    """
    Save the whole micro-batch in ONE database transaction:
    either everything is saved or nothing is (no half-saved batch).
    """
    connection = get_connection()
    try:
        with connection:                       # commits if OK, rolls back if an error happens
            with connection.cursor() as cursor:
                if valid_rows:
                    values = [
                        (
                            row["sensor_id"],
                            float(row["temperature"]),
                            float(row["humidity"]),
                            row["location"],
                            to_python_datetime(row["timestamp"]),
                            to_optional_float(row["battery_level"]),
                            row["firmware_version"],
                            float(row["temperature_f"]),
                            row["comfort_status"],
                            row["schema_version"],
                            Json(row["extra_data"]),          # Python dict -> PostgreSQL JSONB
                            to_python_datetime(row["processed_at"]),
                        )
                        for row in valid_rows
                    ]
                    execute_values(cursor, INSERT_READINGS_SQL, values)   # one fast multi-row INSERT

                if rejected_rows:
                    values = [
                        (row["raw_data"], row["error_reason"], row["schema_version"])
                        for row in rejected_rows
                    ]
                    execute_values(cursor, INSERT_REJECTED_SQL, values)
    finally:
        connection.close()

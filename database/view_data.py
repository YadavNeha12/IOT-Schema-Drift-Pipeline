"""
view_data.py - shows what is stored in PostgreSQL (useful for the viva demo).

Run:  python -m database.view_data
"""
from database.db_connection import get_connection


def print_rows(cursor, title, sql):
    cursor.execute(sql)
    rows = cursor.fetchall()
    print(f"\n=== {title} ===")
    if not rows:
        print("(no rows)")
    for row in rows:
        print(row)


def main():
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            print_rows(cursor, "Row counts",
                       "SELECT (SELECT COUNT(*) FROM sensor_readings) AS valid_records, "
                       "(SELECT COUNT(*) FROM rejected_records) AS rejected_records")
            print_rows(cursor, "Valid records per schema version",
                       "SELECT schema_version, COUNT(*) FROM sensor_readings "
                       "GROUP BY schema_version ORDER BY schema_version")
            print_rows(cursor, "Last 10 saved readings",
                       "SELECT sensor_id, temperature, humidity, location, event_time, "
                       "battery_level, comfort_status, schema_version, extra_data "
                       "FROM sensor_readings ORDER BY id DESC LIMIT 10")
            print_rows(cursor, "Analytics view: hourly summary (latest 5)",
                       "SELECT * FROM sensor_hourly_summary ORDER BY hour DESC, sensor_id LIMIT 5")
            print_rows(cursor, "Last 10 rejected records",
                       "SELECT schema_version, error_reason, LEFT(raw_data, 80) "
                       "FROM rejected_records ORDER BY id DESC LIMIT 10")
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Could not read the database: {error}")

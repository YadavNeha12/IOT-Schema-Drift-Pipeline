"""
setup_database.py - creates the tables (run this if the tables do not exist yet).

Run:  python -m database.setup_database
"""
import os

from database.db_connection import get_connection


def main():
    schema_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")
    with open(schema_file, "r", encoding="utf-8") as file:
        sql_text = file.read()

    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(sql_text)
        print("Tables and view created (or already existed): sensor_readings, rejected_records, sensor_hourly_summary")
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Could not set up the database: {error}")
        print("Is the PostgreSQL container running?  ->  docker compose ps")

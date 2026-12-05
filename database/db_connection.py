"""
db_connection.py - opens a connection to PostgreSQL using psycopg2.
"""
import psycopg2
import config


def get_connection():
    """Open a new database connection using the values from the .env file."""
    return psycopg2.connect(
        host=config.DB_HOST,
        port=config.DB_PORT,
        dbname=config.DB_NAME,
        user=config.DB_USER,
        password=config.DB_PASSWORD,
        connect_timeout=5,
    )

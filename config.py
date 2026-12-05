"""
config.py - one place for all project settings.

Every other file imports its settings from here, so if you want to change
the Kafka topic or the database password you only edit the .env file.
"""
import os
from dotenv import load_dotenv

# Folder where this file lives (the project root folder)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Read the .env file (if it exists) and load its values as environment variables
load_dotenv(os.path.join(BASE_DIR, ".env"))

# ---------- Kafka settings ----------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensor-data")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "iot-pipeline-group")

# ---------- PostgreSQL settings ----------
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "iot_pipeline")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres123")

# ---------- Micro-batch settings ----------
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))
BATCH_INTERVAL_SECONDS = int(os.getenv("BATCH_INTERVAL_SECONDS", "5"))

# ---------- File locations ----------
SCHEMA_REGISTRY_FILE = os.path.join(BASE_DIR, "schema_management", "schema_registry.json")
LOG_DIR = os.getenv("LOG_DIR", os.path.join(BASE_DIR, "logs"))
FAILED_BATCH_FILE = os.path.join(LOG_DIR, "failed_batches.jsonl")

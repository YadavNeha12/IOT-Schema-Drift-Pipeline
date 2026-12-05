"""
kafka_consumer.py - the MAIN pipeline program.

It reads messages from Kafka, collects them into micro-batches, processes them
(drift detection -> transformation -> validation -> enrichment) and saves them to PostgreSQL.

Run:  python -m consumer.kafka_consumer        (stop with CTRL + C)
"""
import json
import time

from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

import config
from consumer.batch_processor import process_batch
from database.db_operations import save_batch
from monitoring.alerts import send_alert
from monitoring.logger_setup import get_pipeline_logger, get_error_logger
from monitoring.metrics import PipelineStats
from schema_management.schema_registry import SchemaRegistry

logger = get_pipeline_logger()
error_logger = get_error_logger()

MAX_DB_RETRIES = 3


def save_failed_batch(raw_messages):
    """Last safety net: if the database keeps failing, keep the raw messages in a file."""
    try:
        with open(config.FAILED_BATCH_FILE, "a", encoding="utf-8") as file:
            for text in raw_messages:
                file.write(json.dumps({"raw_message": text}) + "\n")
        error_logger.error(f"{len(raw_messages)} messages saved to {config.FAILED_BATCH_FILE}")
    except OSError as error:
        error_logger.error(f"Could not even write the failed-batch file: {error}")


def save_with_retry(valid_rows, rejected_rows):
    """Try to save to PostgreSQL up to 3 times. Returns True if it worked."""
    for attempt in range(1, MAX_DB_RETRIES + 1):
        try:
            save_batch(valid_rows, rejected_rows)
            return True
        except Exception as error:      # database down, wrong password, etc.
            error_logger.error(f"Database error (attempt {attempt}/{MAX_DB_RETRIES}): {error}")
            time.sleep(2)
    return False


def handle_batch(buffer, registry, stats):
    """Process one micro-batch and save it. Never crashes the pipeline."""
    try:
        valid_rows, rejected_rows = process_batch(buffer, registry, stats)
    except Exception as error:          # unexpected bug while processing
        error_logger.exception(f"Processing error: {error}")
        save_failed_batch(buffer)
        return

    if save_with_retry(valid_rows, rejected_rows):
        logger.info(f"Saved batch: {len(valid_rows)} valid + {len(rejected_rows)} rejected")
    else:
        send_alert("CRITICAL", "Database unavailable", f"{len(buffer)} messages written to the failed-batch file")
        save_failed_batch(buffer)


def main():
    registry = SchemaRegistry(config.SCHEMA_REGISTRY_FILE)
    stats = PipelineStats()

    # Connect to Kafka. enable_auto_commit=False: we confirm a message only AFTER it is saved,
    # so no message is lost if the pipeline crashes in the middle.
    try:
        consumer = KafkaConsumer(
            config.KAFKA_TOPIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            group_id=config.KAFKA_GROUP_ID,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda raw: raw.decode("utf-8", errors="replace"),
        )
    except NoBrokersAvailable:
        error_logger.error("Cannot connect to Kafka. Is Docker running?  ->  docker compose up -d")
        return

    logger.info(f"Consumer started | topic={config.KAFKA_TOPIC} | "
                f"batch size={config.BATCH_SIZE} | batch interval={config.BATCH_INTERVAL_SECONDS}s")
    logger.info("Waiting for messages... (press CTRL + C to stop)")

    buffer = []                 # messages waiting to be processed (the current micro-batch)
    last_flush_time = time.time()

    try:
        while True:
            # Ask Kafka for new messages (waits up to 1 second)
            polled = consumer.poll(timeout_ms=1000, max_records=config.BATCH_SIZE)
            for partition, messages in polled.items():
                for message in messages:
                    buffer.append(message.value)

            time_is_up = (time.time() - last_flush_time) >= config.BATCH_INTERVAL_SECONDS
            batch_is_full = len(buffer) >= config.BATCH_SIZE

            if buffer and (batch_is_full or time_is_up):
                handle_batch(buffer, registry, stats)
                consumer.commit()               # tell Kafka: these messages are done
                buffer = []
                last_flush_time = time.time()
            elif time_is_up:
                last_flush_time = time.time()
    except KeyboardInterrupt:
        logger.info("Stopping the consumer...")
    except KafkaError as error:
        error_logger.error(f"Kafka error: {error}")
    finally:
        if buffer:                              # do not lose the last incomplete batch
            handle_batch(buffer, registry, stats)
            try:
                consumer.commit()
            except KafkaError:
                pass
        consumer.close()
        logger.info("Consumer stopped. " + stats.summary_text())


if __name__ == "__main__":
    main()

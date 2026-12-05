"""
sensor_producer.py - sends IoT sensor messages to Kafka continuously.

Run examples (from the project root folder):
    python -m producer.sensor_producer                       (mixed data, forever)
    python -m producer.sensor_producer --mode v1 --count 20  (20 normal messages)
    python -m producer.sensor_producer --mode v4 --count 5   (5 messages with renamed fields)
Stop it with CTRL + C.
"""
import argparse
import json
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

import config
from monitoring.logger_setup import get_pipeline_logger
from producer.data_generator import generate_message, MESSAGE_TYPES

logger = get_pipeline_logger()


def read_arguments():
    parser = argparse.ArgumentParser(description="IoT sensor data producer")
    parser.add_argument("--mode", default="mixed", choices=["mixed"] + list(MESSAGE_TYPES),
                        help="which kind of messages to send (default: mixed)")
    parser.add_argument("--count", type=int, default=0,
                        help="how many messages to send (0 = keep sending until CTRL+C)")
    parser.add_argument("--delay", type=float, default=1.0,
                        help="seconds to wait between messages (default: 1)")
    return parser.parse_args()


def main():
    args = read_arguments()

    # Connect to Kafka. Every message is sent as UTF-8 text (JSON).
    try:
        producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda text: text.encode("utf-8"),
        )
    except NoBrokersAvailable:
        logger.error("Cannot connect to Kafka. Is Docker running?  ->  docker compose up -d")
        return

    logger.info(f"Producer started | topic={config.KAFKA_TOPIC} | mode={args.mode}")
    sent_count = 0
    try:
        while args.count == 0 or sent_count < args.count:
            message_type, message = generate_message(args.mode)

            # Normal messages are dictionaries -> convert to JSON text.
            # The "broken_json" example is already a text, so we send it as it is.
            text = message if isinstance(message, str) else json.dumps(message)

            try:
                producer.send(config.KAFKA_TOPIC, text).get(timeout=10)   # .get() waits for Kafka's confirmation
                sent_count += 1
                print(f"[{sent_count}] sent ({message_type}): {text}")
            except KafkaError as error:
                logger.error(f"Could not send message: {error}")

            time.sleep(args.delay)
    except KeyboardInterrupt:
        print("\nStopped by the user.")
    finally:
        producer.flush()
        producer.close()
        logger.info(f"Producer stopped. Messages sent: {sent_count}")


if __name__ == "__main__":
    main()

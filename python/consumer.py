import json
import os
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "orders-consumer-group")
CONSUMER_STARTUP_RETRIES = int(os.getenv("CONSUMER_STARTUP_RETRIES", "20"))
CONSUMER_RETRY_DELAY_SECONDS = float(
    os.getenv("CONSUMER_RETRY_DELAY_SECONDS", "3")
)
CONSUMER_NAME = os.getenv("CONSUMER_NAME","consumer")


def build_consumer() -> KafkaConsumer:
    for attempt in range(1, CONSUMER_STARTUP_RETRIES + 1):
        try:
            return KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=KAFKA_CONSUMER_GROUP,
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
            )
        except NoBrokersAvailable:
            if attempt == CONSUMER_STARTUP_RETRIES:
                raise
            print(
                f"Kafka not ready yet at {KAFKA_BOOTSTRAP_SERVERS}. "
                f"Retrying in {CONSUMER_RETRY_DELAY_SECONDS} seconds..."
            )
            time.sleep(CONSUMER_RETRY_DELAY_SECONDS)

    raise RuntimeError("Unable to create Kafka consumer")


def main() -> None:
    consumer = build_consumer()
    print(
    f"[{CONSUMER_NAME}] Consumer started. Listening to topic '{KAFKA_TOPIC}' "
    f"with group '{KAFKA_CONSUMER_GROUP}' via {KAFKA_BOOTSTRAP_SERVERS}.")

    message_count = 0
    for message in consumer:
        message_count += 1
        print(
    f"[{CONSUMER_NAME}] Received #{message_count} from partition "
    f"{message.partition} offset {message.offset}: {message.value}"
)


if __name__ == "__main__":
    main()

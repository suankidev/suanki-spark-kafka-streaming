import json
import os
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "test-topic")
MESSAGE_COUNT = int(os.getenv("MESSAGE_COUNT", "10"))
MESSAGE_DELAY_SECONDS = float(os.getenv("MESSAGE_DELAY_SECONDS", "1"))
PRODUCER_STARTUP_RETRIES = int(os.getenv("PRODUCER_STARTUP_RETRIES", "20"))
PRODUCER_RETRY_DELAY_SECONDS = float(
    os.getenv("PRODUCER_RETRY_DELAY_SECONDS", "3")
)


def build_producer() -> KafkaProducer:
    for attempt in range(1, PRODUCER_STARTUP_RETRIES + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
        except NoBrokersAvailable:
            if attempt == PRODUCER_STARTUP_RETRIES:
                raise
            print(
                f"Kafka not ready yet at {KAFKA_BOOTSTRAP_SERVERS}. "
                f"Retrying in {PRODUCER_RETRY_DELAY_SECONDS} seconds..."
            )
            time.sleep(PRODUCER_RETRY_DELAY_SECONDS)

    raise RuntimeError("Unable to create Kafka producer")


def main() -> None:
    producer = build_producer()
    print(
        f"Producer started. Sending {MESSAGE_COUNT} messages to topic '{KAFKA_TOPIC}' "
        f"via {KAFKA_BOOTSTRAP_SERVERS}."
    )

    for index in range(MESSAGE_COUNT):
        message = {
            "id": index,
            "message": f"Hello Suanki  from producer {index}",
        }
        future = producer.send(KAFKA_TOPIC, value=message)
        future.get(timeout=10)
        print(f"Sent: {message}")
        time.sleep(MESSAGE_DELAY_SECONDS)

    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()

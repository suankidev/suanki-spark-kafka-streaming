import json
import os
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from order_events import load_all_order_events


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")
ORDER_EVENTS_DIR = os.getenv(
    "ORDER_EVENTS_DIR", "resources/order"
)
# MESSAGE_COUNT = int(os.getenv("MESSAGE_COUNT", "10"))
MESSAGE_COUNT = 150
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
                key_serializer=lambda value: value.encode("utf-8"),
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
    order_events = load_all_order_events(ORDER_EVENTS_DIR)
    events_to_send = order_events[:MESSAGE_COUNT] if MESSAGE_COUNT > 0 else order_events

    print(
        f"Producer started. Sending {len(events_to_send)} order events from "
        f"'{ORDER_EVENTS_DIR}' to topic '{KAFKA_TOPIC}' via "
        f"{KAFKA_BOOTSTRAP_SERVERS}."
    )

    for event in events_to_send:
        message_key = event.get("order_id") or event.get("event_id") or "invalid-event"
        future = producer.send(KAFKA_TOPIC, key=message_key, value=event)
        metadata = future.get(timeout=10)
        print(
            "Sent order event:",
            {
                "order_id": event["order_id"],
                "customer_id": event["customer_id"],
                "amount": event["amount"],
                "partition": metadata.partition,
                "offset": metadata.offset,
            },
        )
        time.sleep(MESSAGE_DELAY_SECONDS)

    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()

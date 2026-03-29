# Apache Spark and Kafka Streaming Project

This project demonstrates a fully Dockerized local streaming pipeline using:

- Kafka
- Zookeeper
- Python producer
- Python consumer
- PySpark Structured Streaming job

## Project Flow

1. The `producer` publishes JSON messages to Kafka topic `test-topic`.
2. The `consumer` reads the same topic using consumer group `my-group`.
3. The `spark` service reads the topic with PySpark Structured Streaming and prints parsed records to the console.

## Prerequisites

- Docker
- Docker Compose

## Services

- `zookeeper`: coordination service for Kafka
- `kafka`: Kafka broker with internal and host listeners
- `topic-init`: creates `test-topic` with 3 partitions
- `producer`: Python Kafka producer
- `consumer`: Python Kafka consumer
- `spark`: PySpark streaming job running with `spark-submit`

## Run The Full Stack

Build and start everything:

```bash
docker compose up --build
```

What you should see:

- `topic-init` creates `test-topic`
- `producer` sends 10 messages
- `consumer` prints received messages
- `spark` prints parsed rows to the console sink

## Re-run Only The Producer

Once the stack is already up, you can send another batch of messages without restarting everything:

```bash
docker compose run --rm producer
```

## Useful Commands

View logs for the consumer:

```bash
docker compose logs -f consumer
```

View logs for the Spark streaming job:

```bash
docker compose logs -f spark
```

Stop everything:

```bash
docker compose down
```

Remove containers, network, and volumes created by Compose:

```bash
docker compose down -v
```

## Local Kafka Access From Host

Kafka is also exposed on `localhost:9092`, so you can still connect from your host machine if you want to test scripts outside Docker later.

## Environment Defaults

The Python scripts and Spark job read configuration from environment variables:

- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_TOPIC`
- `KAFKA_CONSUMER_GROUP`
- `MESSAGE_COUNT`
- `MESSAGE_DELAY_SECONDS`
- `SPARK_APP_NAME`
- `SPARK_CHECKPOINT_DIR`

Compose already sets the correct values for the Dockerized workflow.

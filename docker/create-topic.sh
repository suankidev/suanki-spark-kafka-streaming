#!/bin/bash
set -euo pipefail

echo "Creating topic '${KAFKA_TOPIC}' on ${KAFKA_BOOTSTRAP_SERVERS}..."

kafka-topics \
  --bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS}" \
  --create \
  --if-not-exists \
  --topic "${KAFKA_TOPIC}" \
  --partitions "${KAFKA_TOPIC_PARTITIONS:-3}" \
  --replication-factor 1

echo "Topic '${KAFKA_TOPIC}' is ready."

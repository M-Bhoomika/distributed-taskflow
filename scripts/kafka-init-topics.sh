#!/bin/sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-12}"
REPLICATION_FACTOR="${KAFKA_REPLICATION_FACTOR:-1}"

TOPICS="jobs.submitted jobs.processing jobs.completed jobs.failed jobs.dlq"

echo "Waiting for Kafka at ${BOOTSTRAP}..."
ready=0
attempt=1
while [ "$attempt" -le 30 ]; do
  if kafka-broker-api-versions --bootstrap-server "${BOOTSTRAP}" >/dev/null 2>&1; then
    ready=1
    break
  fi
  echo "Kafka not ready (attempt ${attempt}/30), retrying in 2s..."
  attempt=$((attempt + 1))
  sleep 2
done

if [ "$ready" -ne 1 ]; then
  echo "Kafka did not become ready at ${BOOTSTRAP}" >&2
  exit 1
fi

for topic in ${TOPICS}; do
  echo "Ensuring topic exists: ${topic}"
  kafka-topics \
    --bootstrap-server "${BOOTSTRAP}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}"
done

echo "Kafka topics initialized successfully."

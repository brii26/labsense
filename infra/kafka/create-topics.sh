#!/bin/sh
# Idempotent topic creation. Partitioned readings keeps per-sensor order (key = moteid).
set -eu

KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic "${KAFKA_READINGS_TOPIC:-readings}" \
  --partitions "${KAFKA_READINGS_PARTITIONS:-6}" --replication-factor 1

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic "${KAFKA_DLQ_TOPIC:-dlq}" \
  --partitions 1 --replication-factor 1

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list

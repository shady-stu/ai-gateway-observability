#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"

TOPIC="${KAFKA_TOPIC:-ai-gateway-events}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-3}"
REPLICATION_FACTOR="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
COMPOSE_FILE="$PROJECT_ROOT/docker-compose.yml"

# Git Bash otherwise rewrites container paths such as /opt/kafka/... as Windows paths.
if [[ -n "${MSYSTEM:-}" ]]; then
  COMPOSE_FILE="$(cygpath -m "$COMPOSE_FILE")"
  export MSYS_NO_PATHCONV=1
fi

if ! [[ "$PARTITIONS" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_TOPIC_PARTITIONS must be a positive integer (got: $PARTITIONS)" >&2
  exit 2
fi

if ! [[ "$REPLICATION_FACTOR" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_TOPIC_REPLICATION_FACTOR must be a positive integer (got: $REPLICATION_FACTOR)" >&2
  exit 2
fi

docker compose -f "$COMPOSE_FILE" exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor "$REPLICATION_FACTOR"

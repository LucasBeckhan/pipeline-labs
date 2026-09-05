#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ACTION="${1:-list}"
TOPIC="${2:-pipeline-events}"
PARTITIONS="${3:-4}"
REPLICATION_FACTOR="${4:-1}"

compose=(
  docker compose
  --env-file "${ROOT_DIR}/versions.env"
  --file "${ROOT_DIR}/compose.yaml"
  --profile kafka
)
kafka_topics=(
  /opt/kafka/bin/kafka-topics.sh
  --bootstrap-server kafka:9092
)

if ! command -v docker >/dev/null 2>&1; then
  printf 'docker is required\n' >&2
  exit 127
fi

if ! "${compose[@]}" ps --status running --services | grep -qx kafka; then
  printf 'Kafka is not running. Start it with: make kafka-up\n' >&2
  exit 1
fi

case "${ACTION}" in
  create)
    if [[ ! "${PARTITIONS}" =~ ^[1-9][0-9]*$ ]]; then
      printf 'partitions must be a positive integer, got: %s\n' "${PARTITIONS}" >&2
      exit 2
    fi
    if [[ ! "${REPLICATION_FACTOR}" =~ ^[1-9][0-9]*$ ]]; then
      printf 'replication factor must be a positive integer, got: %s\n' "${REPLICATION_FACTOR}" >&2
      exit 2
    fi
    "${compose[@]}" exec -T kafka "${kafka_topics[@]}" \
      --create \
      --if-not-exists \
      --topic "${TOPIC}" \
      --partitions "${PARTITIONS}" \
      --replication-factor "${REPLICATION_FACTOR}"
    ;;
  delete)
    "${compose[@]}" exec -T kafka "${kafka_topics[@]}" \
      --delete \
      --if-exists \
      --topic "${TOPIC}"
    ;;
  describe)
    "${compose[@]}" exec -T kafka "${kafka_topics[@]}" \
      --describe \
      --topic "${TOPIC}"
    ;;
  list)
    "${compose[@]}" exec -T kafka "${kafka_topics[@]}" --list
    ;;
  *)
    printf 'usage: %s {create|delete|describe|list} [topic] [partitions] [replication-factor]\n' "$0" >&2
    exit 2
    ;;
esac

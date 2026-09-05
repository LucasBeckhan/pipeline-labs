#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENGINE="${1:-}"
REQUESTED_WORKERS="${2:-}"

case "${ENGINE}" in
  spark)
    worker_service=spark-worker
    cluster_services=(spark-master spark-worker spark-client)
    ;;
  flink)
    worker_service=flink-taskmanager
    cluster_services=(flink-jobmanager flink-taskmanager flink-client)
    ;;
  ray)
    worker_service=ray-worker
    cluster_services=(ray-head ray-worker ray-client)
    ;;
  *)
    printf 'usage: %s {spark|flink|ray} [positive-worker-count]\n' "$0" >&2
    exit 2
    ;;
esac

compose=(
  docker compose
  --env-file "${ROOT_DIR}/versions.env"
  --file "${ROOT_DIR}/compose.yaml"
  --profile "${ENGINE}"
)

if [[ -n "${REQUESTED_WORKERS}" ]]; then
  if [[ ! "${REQUESTED_WORKERS}" =~ ^[1-9][0-9]*$ ]]; then
    printf 'WORKERS must be a positive integer, got: %s\n' "${REQUESTED_WORKERS}" >&2
    exit 2
  fi
  worker_count="${REQUESTED_WORKERS}"
  count_reason="explicit WORKERS"
else
  # Count stopped containers too: restarting a cluster should repair its previous
  # topology, not silently shrink it. `*-down` removes them and resets this to 1.
  worker_count="$("${compose[@]}" ps --all --quiet "${worker_service}" | wc -l | tr -d '[:space:]')"
  if [[ "${worker_count}" == 0 ]]; then
    worker_count=1
    count_reason="new cluster default"
  else
    count_reason="preserved existing topology"
  fi
fi

printf '%s: starting %s worker(s), %s\n' "${ENGINE}" "${worker_count}" "${count_reason}"
"${compose[@]}" up --detach --wait \
  --scale "${worker_service}=${worker_count}" \
  "${cluster_services[@]}"

#!/usr/bin/env bash
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ERRORS=0
WARNINGS=0

ok() {
  printf 'ok    %s\n' "$*"
}

warn() {
  WARNINGS=$((WARNINGS + 1))
  printf 'warn  %s\n' "$*" >&2
}

fail() {
  ERRORS=$((ERRORS + 1))
  printf 'fail  %s\n' "$*" >&2
}

for required_file in compose.yaml versions.env Makefile; do
  if [[ -f "${ROOT_DIR}/${required_file}" ]]; then
    ok "found ${required_file}"
  else
    fail "missing ${required_file}"
  fi
done

if [[ -r "${ROOT_DIR}/versions.env" ]]; then
  # shellcheck disable=SC1091
  source "${ROOT_DIR}/versions.env"
  ok "versions: Python ${PYTHON_VERSION}, Spark ${SPARK_VERSION}, Flink ${FLINK_VERSION}, Ray ${RAY_VERSION}, Kafka ${KAFKA_VERSION}"
fi

if ! command -v docker >/dev/null 2>&1; then
  fail "Docker is not installed or is not on PATH"
  if [[ -L /usr/local/bin/docker && ! -e /usr/local/bin/docker ]]; then
    printf 'info  /usr/local/bin/docker is a broken symlink; see Lab 00 before changing it\n'
  fi
else
  ok "docker CLI: $(docker --version 2>/dev/null || printf unknown)"

  if ! docker compose version >/dev/null 2>&1; then
    fail "Docker Compose v2 plugin is unavailable"
  else
    compose_version="$(docker compose version --short 2>/dev/null || printf unknown)"
    ok "Docker Compose ${compose_version}"
    compose_number="${compose_version#v}"
    compose_major="${compose_number%%.*}"
    compose_tail="${compose_number#*.}"
    compose_minor="${compose_tail%%.*}"
    if [[ "${compose_major}" =~ ^[0-9]+$ && "${compose_minor}" =~ ^[0-9]+$ ]]; then
      if (( compose_major < 2 || (compose_major == 2 && compose_minor < 20) )); then
        fail "Docker Compose 2.20+ is required (health-aware --wait is used)"
      fi
    else
      warn "could not parse Docker Compose version '${compose_version}'"
    fi
  fi

  if docker_info="$(docker info 2>&1)"; then
    ok "Docker daemon is reachable"
    docker_resources="$(docker info --format '{{.NCPU}} {{.MemTotal}}' 2>/dev/null || true)"
    docker_cpus="${docker_resources%% *}"
    docker_memory="${docker_resources#* }"
    if [[ "${docker_cpus}" =~ ^[0-9]+$ ]]; then
      if (( docker_cpus < 4 )); then
        warn "Docker has ${docker_cpus} CPUs; 4+ is recommended for the clusters"
      else
        ok "Docker CPUs: ${docker_cpus}"
      fi
    fi
    if [[ "${docker_memory}" =~ ^[0-9]+$ ]]; then
      memory_gib=$((docker_memory / 1024 / 1024 / 1024))
      if (( memory_gib < 8 )); then
        warn "Docker has about ${memory_gib} GiB RAM; 8+ GiB is recommended"
      else
        ok "Docker memory: about ${memory_gib} GiB"
      fi
    fi
  else
    case "${docker_info}" in
      *"permission denied"*|*"operation not permitted"*)
        fail "Docker socket access denied; check execution permissions (the daemon may already be running)"
        ;;
      *)
        fail "Docker daemon is not reachable; start Docker Desktop or the Docker service"
        ;;
    esac
  fi

  if docker compose version >/dev/null 2>&1; then
    if docker compose \
      --env-file "${ROOT_DIR}/versions.env" \
      --file "${ROOT_DIR}/compose.yaml" \
      config --quiet; then
      ok "compose.yaml passes Docker Compose validation"
    else
      fail "compose.yaml is invalid"
    fi
  fi
fi

architecture="$(uname -m)"
case "${architecture}" in
  x86_64|amd64|arm64|aarch64)
    ok "host architecture: ${architecture}"
    ;;
  *)
    warn "host architecture ${architecture} is not covered by the lab images"
    ;;
esac

if command -v sw_vers >/dev/null 2>&1; then
  macos_version="$(sw_vers -productVersion)"
  macos_major="${macos_version%%.*}"
  ok "macOS version: ${macos_version}"
  if [[ "${macos_major}" =~ ^[0-9]+$ ]] && (( macos_major < 14 )); then
    warn "macOS ${macos_version}: Docker Desktop 4.49+ requires macOS 14+; see Lab 00 for supported-host alternatives"
  fi
fi

if [[ -w "${ROOT_DIR}" ]]; then
  ok "workspace is writable"
else
  fail "workspace is not writable: ${ROOT_DIR}"
fi

available_kib="$(df -Pk "${ROOT_DIR}" 2>/dev/null | awk 'NR == 2 {print $4}')"
if [[ "${available_kib}" =~ ^[0-9]+$ ]]; then
  available_gib=$((available_kib / 1024 / 1024))
  if (( available_gib < 12 )); then
    warn "only about ${available_gib} GiB disk is free; 12+ GiB is recommended"
  else
    ok "free disk: about ${available_gib} GiB"
  fi
fi

if command -v lsof >/dev/null 2>&1; then
  for port in \
    "${KAFKA_HOST_PORT:-29092}" \
    "${SPARK_MASTER_UI_PORT:-18080}" \
    "${SPARK_DRIVER_UI_PORT:-14040}" \
    "${FLINK_UI_PORT:-18082}" \
    "${RAY_DASHBOARD_PORT:-18265}" \
    "${RAY_CLIENT_PORT:-10001}"; do
    if lsof -nP -iTCP:"${port}" -sTCP:LISTEN -t >/dev/null 2>&1; then
      warn "host port ${port} is already in use (possibly by an existing lab stack)"
    fi
  done
fi

printf '\nDoctor finished with %d error(s) and %d warning(s).\n' "${ERRORS}" "${WARNINGS}"
if (( ERRORS > 0 )); then
  exit 1
fi

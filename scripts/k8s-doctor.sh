#!/usr/bin/env bash
set -uo pipefail
errors=0

check_command() {
  if command -v "$1" >/dev/null 2>&1; then
    printf 'ok    %s: %s\n' "$1" "$(command -v "$1")"
  else
    printf 'info  %s is not installed\n' "$1"
  fi
}

if ! command -v kubectl >/dev/null 2>&1; then
  printf 'fail  kubectl is required\n' >&2
  exit 1
fi

printf 'ok    kubectl: %s\n' "$(kubectl version --client=true 2>/dev/null | head -n 1)"
context="$(kubectl config current-context 2>/dev/null || true)"
if [[ -z "${context}" ]]; then
  printf 'fail  no current Kubernetes context\n' >&2
  errors=$((errors + 1))
else
  printf 'info  current context: %s (confirm before every apply/delete)\n' "${context}"
fi

if kubectl cluster-info --request-timeout=5s >/dev/null 2>&1; then
  printf 'ok    Kubernetes API is reachable\n'
  kubectl get nodes --request-timeout=5s -o custom-columns='NAME:.metadata.name,VERSION:.status.nodeInfo.kubeletVersion'
  printf 'info  optional engine CRDs:\n'
  kubectl api-resources --request-timeout=5s 2>/dev/null | awk '/FlinkDeployment|FlinkSessionJob|RayCluster|RayJob|RayService/ {print "      " $0}'
else
  printf 'fail  Kubernetes API is not reachable with the current context\n' >&2
  errors=$((errors + 1))
fi

check_command helm
check_command kind
check_command minikube
printf '\nKubernetes doctor finished with %d error(s).\n' "${errors}"
exit "${errors}"

#!/usr/bin/env bash
# scripts/run_raft_client.sh
# Run the raft client against a deployed pod.
# Usage: run_raft_client.sh <pod> <read|write> <key> [value]
set -euo pipefail

NAMESPACE=${NAMESPACE:-default}
HEADLESS_SVC=${HEADLESS_SVC:-raft-headless}
RAFT_PORT=${RAFT_PORT:-50051}

log() {
  printf "[%s] %s\n" "$(date +"%H:%M:%S")" "$*"
}

pod_addr() {
  printf "%s.%s.%s.svc.cluster.local:%s" \
    "$1" "$HEADLESS_SVC" "$NAMESPACE" "$RAFT_PORT"
}

run_client() {
  local addr=$1; shift
  local name="raft-client-$$-$RANDOM"
  local out rc
  set +e
  out=$(kubectl -n "$NAMESPACE" run "$name" \
    --rm --attach=true --restart=Never \
    --image=raft-client:latest \
    --image-pull-policy=IfNotPresent \
    -- "$addr" "$@" 2>&1)
  rc=$?
  set -e
  printf "%s" "$out"
  return $rc
}

if [[ $# -lt 3 ]]; then
  printf "Usage: %s <pod> <read|write> <key> [value]\n" "$(basename "$0")" >&2
  exit 1
fi

pod="$1"; shift
addr="$(pod_addr "$pod")"
log "Running: raft_client ${addr} $*"
rc=0
out=$(run_client "$addr" "$@") || rc=$?
printf "%s\n" "$out"
exit $rc

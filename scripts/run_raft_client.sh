#!/usr/bin/env bash
# scripts/run_raft_client.sh
# Run the raft client against a deployed pod.
# Usage: run_raft_client.sh <read|write> <key> [value]
set -euo pipefail

NAMESPACE=${NAMESPACE:-default}
HEADLESS_SVC=${HEADLESS_SVC:-raft-headless}
RAFT_PORT=${RAFT_PORT:-50051}
STATEFULSET_NAME=${STATEFULSET_NAME:-raft}

log() {
  printf "[%s] %s\n" "$(date +"%H:%M:%S")" "$*"
}

run_client() {
  local name="raft-client-$$-$RANDOM"
  local out rc
  set +e
  out=$(kubectl -n "$NAMESPACE" run "$name" \
    --rm --attach=true --restart=Never \
    --image=raft-client:latest \
    --image-pull-policy=IfNotPresent \
    --env="HEADLESS_SVC=$HEADLESS_SVC" \
    --env="NAMESPACE=$NAMESPACE" \
    --env="RAFT_PORT=$RAFT_PORT" \
    --env="STATEFULSET_NAME=$STATEFULSET_NAME" \
    -- "$@" 2>&1)
  rc=$?
  set -e
  printf "%s" "$out"
  return $rc
}

if [[ $# -lt 2 ]]; then
  printf "Usage: %s <read|write> <key> [value]\n" "$(basename "$0")" >&2
  exit 1
fi

log "Running: raft_client $*"
rc=0
out=$(run_client "$@") || rc=$?
printf "%s\n" "$out"
exit $rc

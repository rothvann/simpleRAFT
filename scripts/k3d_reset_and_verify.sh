#!/usr/bin/env bash
# scripts/k3d_reset_and_verify.sh
# Tears down all k3d clusters, creates a fresh one, builds and imports images,
# and deploys the raft StatefulSet. Run scripts/run_raft_client.sh to interact.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

CLUSTER_NAME=${CLUSTER_NAME:-raft}
NAMESPACE=${NAMESPACE:-default}
MANIFEST=${MANIFEST:-"${PROJECT_ROOT}/k8s/raft-statefulset.yaml"}

log() {
  printf "[%s] %s\n" "$(date +"%H:%M:%S")" "$*"
}

log "=== Deleting all k3d clusters ==="
clusters=$(k3d cluster list 2>/dev/null | tail -n +2 | awk '{print $1}' || true)
if [[ -n "${clusters}" ]]; then
  for c in ${clusters}; do
    log "Deleting cluster: ${c}"
    k3d cluster delete "${c}"
  done
else
  log "No clusters found; nothing to delete"
fi

log "=== Creating k3d cluster: ${CLUSTER_NAME} ==="
k3d cluster create "${CLUSTER_NAME}" --servers 1 --agents 2
kubectl config use-context "k3d-${CLUSTER_NAME}" >/dev/null

log "=== Building Docker images ==="
docker build -f "${PROJECT_ROOT}/Dockerfile.raft_server" -t raft-server:latest "${PROJECT_ROOT}"
docker build -f "${PROJECT_ROOT}/Dockerfile.raft_client" -t raft-client:latest "${PROJECT_ROOT}"

log "=== Importing images into cluster ==="
k3d image import raft-server:latest -c "${CLUSTER_NAME}"
k3d image import raft-client:latest -c "${CLUSTER_NAME}"

log "=== Applying manifest: ${MANIFEST} ==="
kubectl -n "${NAMESPACE}" apply -f "${MANIFEST}"

log "=== Waiting for StatefulSet rollout (timeout: 180s) ==="
kubectl -n "${NAMESPACE}" rollout status statefulset/raft --timeout=180s

log "=== Final pod status ==="
kubectl -n "${NAMESPACE}" get pods -l app=raft -o wide

log "=== Cluster is ready ==="
log "Run: scripts/run_raft_client.sh --test    (full verification)"
log "Run: scripts/run_raft_client.sh raft-0 write <key> <value>"
log "Run: scripts/run_raft_client.sh raft-0 read <key>"

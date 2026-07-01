#!/usr/bin/env bash
set -uo pipefail

# Tear down the whole CP Flink DR environment: both kind clusters, the shared
# docker network, and MinIO (with its volume).

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${REPO_DIR}/versions.env"
log() { echo "[cleanup] $*"; }
try() { "$@" || log "ignored failure: $*"; }

log "Deleting kind clusters"
try kind delete cluster --name "$PRIMARY_CLUSTER"
try kind delete cluster --name "$SECONDARY_CLUSTER"

log "Removing shared docker network"
try docker network rm "$SHARED_NETWORK"

log "Stopping MinIO (and removing its volume)"
try docker compose -f "${REPO_DIR}/minio/docker-compose.yml" down -v

# Offer to remove the /etc/hosts entries added during setup.
for h in "${PRIMARY_CLUSTER}-control-plane" "${SECONDARY_CLUSTER}-control-plane"; do
  if grep -qE "127\.0\.0\.1[[:space:]]+${h}" /etc/hosts 2>/dev/null; then
    log "An /etc/hosts entry for ${h} remains. Remove it with:"
    log "  sudo sed -i.bak '/${h}/d' /etc/hosts"
  fi
done

log "Cleanup complete"

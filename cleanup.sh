#!/usr/bin/env bash
set -uo pipefail

# Tear down the whole CP Flink DR environment: both kind clusters, the shared
# docker network, and the shared services MinIO + Postgres (with their volumes).
# Every step is best-effort -- if something is already gone we just say so and
# keep going.

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${REPO_DIR}/versions.env"

echo "[cleanup] Deleting kind clusters"
kind delete cluster --name "$PRIMARY_CLUSTER"   || echo "[cleanup] could not delete the primary cluster (ignoring)"
kind delete cluster --name "$SECONDARY_CLUSTER" || echo "[cleanup] could not delete the secondary cluster (ignoring)"

echo "[cleanup] Removing shared docker network"
docker network rm "$SHARED_NETWORK" || echo "[cleanup] could not remove the shared docker network (ignoring)"

echo "[cleanup] Stopping shared services MinIO + Postgres (and removing their volumes)"
docker compose -f "${REPO_DIR}/general-services/docker-compose.yml" down -v || echo "[cleanup] could not stop the shared services (ignoring)"

echo "[cleanup] Removing the failover/failback drill snapshot files"
rm -f /tmp/cp-flink-dr-before-job1.txt /tmp/cp-flink-dr-before-failback.txt \
  || echo "[cleanup] could not remove the snapshot files (ignoring)"

# We added /etc/hosts entries during setup (they need sudo). We do not touch
# /etc/hosts here without being asked -- just tell the user how to remove them.
for h in "${PRIMARY_CLUSTER}-control-plane" "${SECONDARY_CLUSTER}-control-plane"; do
  if grep -qE "127\.0\.0\.1[[:space:]]+${h}" /etc/hosts 2>/dev/null; then
    echo "[cleanup] An /etc/hosts entry for ${h} remains. Remove it with:"
    echo "[cleanup]   sudo sed -i.bak '/${h}/d' /etc/hosts"
  fi
done

echo "[cleanup] Cleanup complete"

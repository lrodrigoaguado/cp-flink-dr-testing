#!/usr/bin/env bash
set -euo pipefail

# -----------------------------------------------------------------------------
# STAGE 1 · PILLAR 2 -- Secondary cluster (the armed, DORMANT standby site)
#
# The same CP + CP-Flink stack as the primary, but it runs NO Flink job at rest AND
# its CMF is scaled to 0 (dormant). Its whole purpose is to be READY: it continuously
# receives the primary's data (offset-preserving Cluster Link) and schemas (Schema
# Linking), and its CMF shares the SAME Postgres catalog as the primary, so a
# failover only has to fence the primary CMF and activate this one.
# -----------------------------------------------------------------------------

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../versions.env
source "${REPO_DIR}/versions.env"
# shellcheck source=lib.sh
source "${REPO_DIR}/scripts/lib.sh"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0"
      exit 0
      ;;
    *)
      echo "[ERROR] unknown arg: $1" >&2
      exit 1
      ;;
  esac
done

echo ""
echo "=================================================================="
echo "  STAGE 1 · Secondary cluster — the armed standby site"
echo "=================================================================="

# Make sure the tools we need are installed, and refresh the Confluent helm repo.
for c in kind kubectl helm docker jq yq; do
  if ! command -v "$c" >/dev/null 2>&1; then
    echo "[ERROR] Required command not found: $c" >&2
    exit 1
  fi
done
helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
helm repo update >/dev/null 2>&1

if ! kind get clusters 2>/dev/null | grep -qx "$PRIMARY_CLUSTER"; then
  echo "[ERROR] Primary cluster not found. Deploy it first: scripts/deploy-primary.sh" >&2
  exit 1
fi

echo ""
echo ">>> Creating the 'secondary' kind cluster and joining the shared network"
# Shared docker network (idempotent).
if docker network create "$SHARED_NETWORK" >/dev/null 2>&1; then
  echo "created docker network $SHARED_NETWORK"
else
  echo "docker network $SHARED_NETWORK already exists"
fi
# The kind cluster (create if absent) + attach its control-plane to the shared network.
if kind get clusters 2>/dev/null | grep -qx "$SECONDARY_CLUSTER"; then
  echo "kind cluster '$SECONDARY_CLUSTER' already exists"
else
  echo "creating kind cluster '$SECONDARY_CLUSTER' (node bootstrap runs quietly for ~1-2 min)…"
  kind create cluster --name "$SECONDARY_CLUSTER" --image "$KIND_NODE_IMAGE" --config "${REPO_DIR}/${SECONDARY_CLUSTER}/kind-${SECONDARY_CLUSTER}.yaml"
fi
docker network connect "$SHARED_NETWORK" "${SECONDARY_CLUSTER}-control-plane" 2>/dev/null \
  || echo "${SECONDARY_CLUSTER}-control-plane already on $SHARED_NETWORK"
# A 127.0.0.1 /etc/hosts entry so host-side CLIs can reach the cluster via NodePorts.
host="${SECONDARY_CLUSTER}-control-plane"
if ! grep -qE "^[[:space:]]*127\.0\.0\.1[[:space:]]+${host}([[:space:]]|$)" /etc/hosts; then
  echo "Adding /etc/hosts entry for $host -> 127.0.0.1 (sudo)"
  echo "127.0.0.1    ${host}" | sudo tee -a /etc/hosts >/dev/null \
    || echo "[ERROR] Could not edit /etc/hosts; add '127.0.0.1 ${host}' manually." >&2
fi

# Optional accelerator: if images were pre-cached (scripts/load_images.sh download),
# side-load them now so the deploy below hits the local cache instead of the network.
# No-op when the cache is empty; kept best-effort so it can never break the deploy.
preload_cached_images "$SECONDARY_CLUSTER" || true

echo ""
echo ">>> Teaching each cluster to resolve the other (CoreDNS hosts entries)"
# kind-shared IP of each control-plane container.
pip=$(docker inspect "${PRIMARY_CLUSTER}-control-plane"   --format "{{(index .NetworkSettings.Networks \"${SHARED_NETWORK}\").IPAddress}}")
sip=$(docker inspect "${SECONDARY_CLUSTER}-control-plane" --format "{{(index .NetworkSettings.Networks \"${SHARED_NETWORK}\").IPAddress}}")
echo "kind-shared IPs: primary=$pip secondary=$sip"
patch_coredns "$PRIMARY_CTX"   "$pip" "$sip"
patch_coredns "$SECONDARY_CTX" "$pip" "$sip"

echo ""
echo ">>> Deploying Confluent Platform (KRaft + Kafka + Schema Registry + CFK operator)"
kubectl --context "$SECONDARY_CTX" create namespace "$CONFLUENT_NS" --dry-run=client -o yaml | kubectl --context "$SECONDARY_CTX" apply -f - >/dev/null
# enableCMFDay2Ops/enableFlinkSQL are left on (same reasoning as on the primary).
helm --kube-context "$SECONDARY_CTX" upgrade --install operator confluentinc/confluent-for-kubernetes \
  --version "$CFK_OPERATOR_VERSION" --namespace "$CONFLUENT_NS" \
  --set enableCMFDay2Ops=true --set enableFlinkSQL=true >/dev/null
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" rollout status deployment/confluent-operator --timeout=300s
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/${SECONDARY_CLUSTER}/cp/kafka.yaml"
wait_all_ready "$SECONDARY_CTX" "$CONFLUENT_NS" 900s
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/${SECONDARY_CLUSTER}/data/topics.yaml"

echo ""
echo ">>> Deploying Kafka Connect — an IDLE standby data source (no connector yet)"
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/${SECONDARY_CLUSTER}/cp/connect.yaml"
echo "waiting for Connect (it builds the datagen plugin NOW so a failover is fast)"
wait_all_ready "$SECONDARY_CTX" "$CONFLUENT_NS" 900s

echo ""
echo ">>> Deploying CP-Flink (Flink Operator + CMF) — CMF DORMANT until failover"
# The job image is never in a registry (imagePullPolicy: Never), so a failed load is FATAL.
# build_flink_image self-guards: it reuses an existing image and only rebuilds when
# absent or when FORCE_FLINK_REBUILD=1 is set.
build_flink_image
echo "Loading flink-sql-runner-example:latest into kind cluster '$SECONDARY_CLUSTER'"
if ! kind_load_retry flink-sql-runner-example:latest "$SECONDARY_CLUSTER"; then
  echo "[ERROR] could not load the built job image into '$SECONDARY_CLUSTER'" >&2
  exit 1
fi
# metadataSync=false so this CMF does NOT deploy the shared catalog's jobs on
# startup; then scale it to 0 so exactly one CMF is ever live against the shared DB.
install_flink_stack "$SECONDARY_CTX" false
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" scale deployment "$CMF_DEPLOYMENT" --replicas=0 >/dev/null
echo "[$SECONDARY_CTX] CMF scaled to 0 replica(s)"
# Fence the dormant standby on the shared services. The invariant is "enabled ==
# active": the standby's MinIO user + Postgres role stay DISABLED until a failover
# activates them (failover-takeover.sh STEP 3). install_flink_stack ran first, while
# the secondary's role was still enabled, so its CMF verified the shared catalog OK.
echo ">>> Fencing the dormant secondary (standby stays inert until failover)"
fence_site secondary
# CMFRestClass is inert CFK config (just an endpoint) — safe to apply now; the
# FlinkApplication CRD is applied only at FAILOVER, once this CMF is activated, so
# we never double-write the shared catalog from both clusters.
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/flink/cmf-rest-class.yaml"
# The periodic-savepoint CronJob is installed now but no-ops while dormant; after a
# failover it keeps this now-active cluster's recovery points fresh.
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/flink/savepoint-cron.yaml"

echo ""
echo ">>> Establishing replication: Cluster Link (data) + Schema Link (schemas)"
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link-rest-class.yaml"
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link.yaml"
# The Schema Exporter is a SOURCE-side resource — it is applied on the PRIMARY.
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/secondary/replication/schema-exporter.yaml" \
  || echo "schema-exporter apply returned non-zero (SR may still be settling) — safe to re-run this script"
sleep 15

echo ""
echo ">>> Deploying Control Center (after CMF, so it detects Flink)"
echo "[$SECONDARY_CTX] Deploying Control Center next-gen (plaintext)"
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/${SECONDARY_CLUSTER}/cp/control-center.yaml"
wait_all_ready "$SECONDARY_CTX" "$CONFLUENT_NS" 900s

# What was deployed on the SECONDARY
echo ""
echo ">>> What was deployed on the SECONDARY"
echo "   - KRaft + 1 Kafka broker + Schema Registry (plaintext)"
echo "   - Flink Operator up, but CMF scaled to 0"
echo "   - Kafka Connect running IDLE (datagen plugin pre-built) — no connector until failover"
echo "   - A read-only MIRROR of 'events' (auto-created by the Cluster Link)"
echo "   - WRITABLE 'event-aggregates' topic, pre-created for the job"
echo "   - Control Center (port-forward 9022 → http://localhost:9022)"

echo ""
echo "Dormant standby armed."
echo "Steady state → scripts/status.sh"
echo "Failover → scripts/primary-status-checkpoint.sh"

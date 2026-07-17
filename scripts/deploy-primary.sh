#!/usr/bin/env bash
set -euo pipefail

# -----------------------------------------------------------------------------
# STAGE 1 · PILLAR 1 -- Primary cluster (the production site)
#
# Creates the shared docker network + the 'primary' kind cluster, then deploys a
# minimal-but-complete Confluent Platform + CP-Flink stack running ONE stateful
# Flink job. This is the site that does the real work; every setting that makes
# the workload RECOVERABLE on another cluster is configured HERE.
#
# Prerequisite: shared services must already be up (scripts/deploy-general-services.sh)
# -- the FlinkApplication checkpoints to MinIO and CMF stores its catalog in Postgres.
# Usage: scripts/deploy-primary.sh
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
echo "  STAGE 1 · Primary cluster — the running production site"
echo "=================================================================="

# Make sure the tools we need are installed, and refresh the Confluent helm repo.
for c in kind kubectl helm docker mvn jq yq; do
  if ! command -v "$c" >/dev/null 2>&1; then
    echo "[ERROR] Required command not found: $c" >&2
    exit 1
  fi
done
helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
helm repo update >/dev/null 2>&1

# CMF needs Postgres and the Flink job needs MinIO the moment they start -- the
# shared services must exist first.
for svc in minio postgres; do
  if ! docker ps --format '{{.Names}}' | grep -qx "$svc"; then
    echo "[ERROR] Shared service '$svc' is not running. Deploy it first: scripts/deploy-general-services.sh" >&2
    exit 1
  fi
done

echo ""
echo ">>> Creating the shared network + the 'primary' kind cluster"
# Shared docker network that joins both kind clusters (idempotent).
if docker network create "$SHARED_NETWORK" >/dev/null 2>&1; then
  echo "created docker network $SHARED_NETWORK"
else
  echo "docker network $SHARED_NETWORK already exists"
fi
# The kind cluster (create if absent) + attach its control-plane to the shared network.
if kind get clusters 2>/dev/null | grep -qx "$PRIMARY_CLUSTER"; then
  echo "kind cluster '$PRIMARY_CLUSTER' already exists"
else
  echo "creating kind cluster '$PRIMARY_CLUSTER' (node bootstrap runs quietly for ~1-2 min)…"
  kind create cluster --name "$PRIMARY_CLUSTER" --image "$KIND_NODE_IMAGE" --config "${REPO_DIR}/${PRIMARY_CLUSTER}/kind-${PRIMARY_CLUSTER}.yaml"
fi
docker network connect "$SHARED_NETWORK" "${PRIMARY_CLUSTER}-control-plane" 2>/dev/null \
  || echo "${PRIMARY_CLUSTER}-control-plane already on $SHARED_NETWORK"
# A 127.0.0.1 /etc/hosts entry so host-side CLIs can reach the cluster via NodePorts.
host="${PRIMARY_CLUSTER}-control-plane"
if ! grep -qE "^[[:space:]]*127\.0\.0\.1[[:space:]]+${host}([[:space:]]|$)" /etc/hosts; then
  echo "Adding /etc/hosts entry for $host -> 127.0.0.1 (sudo)"
  echo "127.0.0.1    ${host}" | sudo tee -a /etc/hosts >/dev/null \
    || echo "[ERROR] Could not edit /etc/hosts; add '127.0.0.1 ${host}' manually." >&2
fi

# Optional accelerator: if images were pre-cached (scripts/load_images.sh download),
# side-load them now so the deploy below hits the local cache instead of the network.
# No-op when the cache is empty; kept best-effort so it can never break the deploy.
preload_cached_images "$PRIMARY_CLUSTER" || true

echo ""
echo ">>> Deploying Confluent Platform (CFK operator + KRaft + Kafka + Schema Registry)"
kubectl --context "$PRIMARY_CTX" create namespace "$CONFLUENT_NS" --dry-run=client -o yaml | kubectl --context "$PRIMARY_CTX" apply -f - >/dev/null
# enableCMFDay2Ops/enableFlinkSQL are left on: their exact scope vs. base
# FlinkApplication management is not confirmed in the docs, and the
# FlinkApplication path is the one thing that must keep working.
helm --kube-context "$PRIMARY_CTX" upgrade --install operator confluentinc/confluent-for-kubernetes \
  --version "$CFK_OPERATOR_VERSION" --namespace "$CONFLUENT_NS" \
  --set enableCMFDay2Ops=true --set enableFlinkSQL=true >/dev/null
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" rollout status deployment/confluent-operator --timeout=300s
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/cp/kafka.yaml"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 900s

echo ""
echo ">>> Creating topics and the Datagen source (Avro 'events')"
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/data/topics.yaml"
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/cp/connect.yaml"
echo "waiting for Connect (it builds the datagen plugin on first start)"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 900s
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/data/datagen-connector.yaml"

echo ""
echo ">>> Deploying CP-Flink (Flink Operator + CMF on shared Postgres) and the FlinkApplication"
# Build the job JAR only -- no custom Docker image any more (CMF 2.4 Artifact
# Management). install_flink_stack (below) preloads the STOCK $FLINK_RUNTIME_IMAGE
# that flink-application.yaml references directly as its `image:`.
build_flink_jar
install_flink_stack "$PRIMARY_CTX" false                 # CMF active; metadataSync=false so it never AUTO-deploys the shared catalog's apps. The job is deployed explicitly below (kubectl apply), and this keeps failback fully controlled — a re-activated primary CMF will not auto-deploy a stale (secondary-authored) flink-app from the catalog.
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/cmf-rest-class.yaml"
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/flink-environment.yaml"
# CFK reconciles the CR into a real CMF-side environment asynchronously -- wait
# for it before hitting CMF's API, otherwise the artifact upload below can race
# ahead and fail with a silent "environment not found".
wait_for_cmf_environment "$PRIMARY_CTX" "flink-env" 60s

# Upload the job JAR as a CMF-managed Artifact (cmf:// URI, referenced by
# flink-application.yaml's job.jarURI below) BEFORE the FlinkApplication that
# references it. Only ever done here (primary): the artifact's metadata lives in
# the shared Postgres catalog and its bytes in the shared MinIO bucket, both
# already shared across sites by this demo's design -- secondary "already knows"
# it the same way it already knows every application/savepoint the primary authors.
JAR="$(ls "${REPO_DIR}"/flink-sql/flink-sql-runner-example/target/flink-sql-runner-example-*.jar | head -1)"
upload_flink_artifact "$PRIMARY_CTX" "flink-env" "dr-job.jar" "$JAR" >/dev/null
echo "   uploaded $JAR to CMF as cmf://flink-env/dr-job.jar"

kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/flink-application.yaml"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 600s

echo ""
echo ">>> Scheduling automatic savepoints (CMF 2.4 native Periodic Savepoints)"
# Not applied via the FlinkApplication CRD/kubectl -- the currently-published CFK
# CRD does not (yet) know spec.savepointSchedule (strict decoding rejects it
# outright). CMF's own REST API already supports it, so this layers it onto the
# application CFK just created, directly through CMF instead (see lib.sh).
apply_savepoint_schedule "$PRIMARY_CTX" "flink-env" "flink-app" "0 */5 * * * *" 10 >/dev/null
echo "   savepointSchedule set: every 5 minutes, keepLast=10"

echo ""
echo ">>> Deploying Control Center (after CMF, so it detects Flink)"
echo "[$PRIMARY_CTX] Deploying Control Center next-gen (plaintext)"
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/cp/control-center.yaml"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 900s

# What was deployed on the PRIMARY
echo ""
echo ">>> What was deployed on the PRIMARY"
echo "   - KRaft + 1 Kafka broker + Schema Registry (plaintext)"
echo "   - Kafka Connect + Datagen → producing Avro 'events'"
echo "   - Flink Operator + CMF (active, on the SHARED Postgres) + the FlinkApplication:"
echo "       per-user running COUNT + SUM → 'event-aggregates'"
echo "   - CMF native Periodic Savepoints taking recovery points into shared MinIO (every 5 min)"
echo "   - Control Center (port-forward 9021 → http://localhost:9021) + the CMF UI (see README)"

echo ""
echo "Primary is live: job running, catalog in Postgres, savepoints to MinIO."
echo "Next stage → scripts/deploy-secondary.sh"

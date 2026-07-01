#!/usr/bin/env bash
set -euo pipefail

# ─────────────────────────────────────────────────────────────────────────────
# STAGE 1 · PILLAR 1 — Primary cluster (the production site)
#
# Creates the shared docker network + the 'primary' kind cluster, then deploys a
# minimal-but-complete Confluent Platform + CP-Flink stack running ONE stateful
# Flink job. This is the site that does the real work; every setting that makes
# the workload RECOVERABLE on another cluster is configured HERE.
#
# Prerequisite: object storage must already be up (scripts/deploy-object-storage.sh).
# Usage: scripts/deploy-primary.sh
# ─────────────────────────────────────────────────────────────────────────────

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../versions.env
source "${REPO_DIR}/versions.env"
# shellcheck source=lib.sh
source "${REPO_DIR}/scripts/lib.sh"

while [[ $# -gt 0 ]]; do case "$1" in
  -h|--help) echo "Usage: $0"; exit 0;;
  *) err "unknown arg: $1"; exit 1;;
esac; done

banner "STAGE 1 · Primary cluster — the running production site"

preflight_tools kind kubectl helm docker mvn jq yq

# The Flink job checkpoints to MinIO the moment it starts — MinIO must exist first.
if ! docker ps --format '{{.Names}}' | grep -qx minio; then
  err "MinIO is not running. Deploy object storage first: scripts/deploy-object-storage.sh"
  exit 1
fi

subhead "Creating the shared network + the 'primary' kind cluster"
ensure_shared_network
ensure_kind_cluster "$PRIMARY_CLUSTER" "${REPO_DIR}/${PRIMARY_CLUSTER}/kind-${PRIMARY_CLUSTER}.yaml"
ensure_host_entry "${PRIMARY_CLUSTER}-control-plane"

subhead "Deploying Confluent Platform (CFK operator + KRaft + Kafka + Schema Registry)"
cp_up "$PRIMARY_CTX" "$PRIMARY_CLUSTER"

subhead "Creating topics and the Datagen source (Avro 'events')"
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/data/topics.yaml"
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/cp/connect.yaml"
log "waiting for Connect (it builds the datagen plugin on first start)"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 900s
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/${PRIMARY_CLUSTER}/data/datagen-connector.yaml"

subhead "Deploying CP-Flink (Flink Operator + CMF) and starting the stateful job"
build_flink_image
load_flink_image "$PRIMARY_CLUSTER"
install_flink_stack "$PRIMARY_CTX"
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/cmf-rest-class.yaml"
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/flink-environment.yaml"
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/flink-application.yaml"
wait_all_ready "$PRIMARY_CTX" "$CONFLUENT_NS" 600s

subhead "Deploying Control Center (after CMF, so it detects Flink)"
c3_up "$PRIMARY_CTX" "$PRIMARY_CLUSTER"

# ── Educational summary ──────────────────────────────────────────────────────
subhead "What is now running on the PRIMARY"
deployed "KRaft + 1 Kafka broker + Schema Registry (plaintext)"
deployed "Kafka Connect + Datagen → producing Avro 'events' (registers events-value in SR)"
deployed "Flink Operator + CMF + a RUNNING stateful FlinkApplication ('flink-app')"
deployed "Control Center (port-forward 9021 → http://localhost:9021)"
deployed "The job: a per-user running COUNT + SUM over 'events' → Avro 'event-aggregates'"
deployed "That running count/sum is the STATE the failover has to preserve"

echo
log "Primary is live and checkpointing to MinIO.  Next stage → scripts/deploy-secondary.sh"

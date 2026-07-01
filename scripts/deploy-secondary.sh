#!/usr/bin/env bash
set -euo pipefail

# ─────────────────────────────────────────────────────────────────────────────
# STAGE 1 · PILLAR 2 — Secondary cluster (the armed standby site)
#
# The same CP + CP-Flink stack as the primary, but it runs NO Flink job at rest.
# Its whole purpose is to be READY: it continuously receives the primary's data
# (offset-preserving Cluster Link) and schemas (Schema Linking) and keeps an idle
# CMF, so a failover is a single apply away. Everything here exists to make a
# clean takeover possible.
#
# Prerequisite: the primary must already be up (scripts/deploy-primary.sh) — the
# Cluster Link pulls from it and the Schema Exporter (primary-side) pushes to here.
# Usage: scripts/deploy-secondary.sh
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

banner "STAGE 1 · Secondary cluster — the armed standby site"

preflight_tools kind kubectl helm docker jq yq

if ! kind get clusters 2>/dev/null | grep -qx "$PRIMARY_CLUSTER"; then
  err "Primary cluster not found. Deploy it first: scripts/deploy-primary.sh"
  exit 1
fi

subhead "Creating the 'secondary' kind cluster and joining the shared network"
ensure_shared_network
ensure_kind_cluster "$SECONDARY_CLUSTER" "${REPO_DIR}/${SECONDARY_CLUSTER}/kind-${SECONDARY_CLUSTER}.yaml"
ensure_host_entry "${SECONDARY_CLUSTER}-control-plane"

subhead "Teaching each cluster to resolve the other (CoreDNS hosts entries)"
pip=$(shared_ip "${PRIMARY_CLUSTER}-control-plane")
sip=$(shared_ip "${SECONDARY_CLUSTER}-control-plane")
log "kind-shared IPs: primary=$pip secondary=$sip"
patch_coredns "$PRIMARY_CTX"   "$pip" "$sip"
patch_coredns "$SECONDARY_CTX" "$pip" "$sip"

subhead "Deploying Confluent Platform (CFK operator + KRaft + Kafka + Schema Registry)"
cp_up "$SECONDARY_CTX" "$SECONDARY_CLUSTER"
kc "$SECONDARY_CTX" apply -f "${REPO_DIR}/${SECONDARY_CLUSTER}/data/topics.yaml"

subhead "Deploying CP-Flink (Flink Operator + CMF) — idle, no job until failover"
load_flink_image "$SECONDARY_CLUSTER"
install_flink_stack "$SECONDARY_CTX"
kc "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/flink/cmf-rest-class.yaml"
kc "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/flink/flink-environment.yaml"

subhead "Establishing replication: Cluster Link (data) + Schema Link (schemas)"
kc "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link-rest-class.yaml"
kc "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link.yaml"
# The Schema Exporter is a SOURCE-side resource — it is applied on the PRIMARY.
kc "$PRIMARY_CTX" apply -f "${REPO_DIR}/secondary/replication/schema-exporter.yaml" \
  || log "schema-exporter apply returned non-zero (SR may still be settling) — safe to re-run this script"
sleep 15

subhead "Deploying Control Center (after CMF, so it detects Flink)"
c3_up "$SECONDARY_CTX" "$SECONDARY_CLUSTER"

# ── Educational summary ──────────────────────────────────────────────────────
subhead "What is now running on the SECONDARY"
deployed "KRaft + 1 Kafka broker + Schema Registry (plaintext) — same stack as the primary"
deployed "Flink Operator + CMF, but NO FlinkApplication (idle standby)"
deployed "A read-only MIRROR of 'events' (auto-created by the Cluster Link)"
deployed "A WRITABLE 'event-aggregates' topic, pre-created for the restored job to write to"
deployed "Control Center (port-forward 9022 → http://localhost:9022)"

echo
log "Standby armed.  Steady state → scripts/status.sh   ·   Failover drill → scripts/failover.sh"

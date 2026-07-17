#!/usr/bin/env bash
set -uo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

# Fixed file that carries the "before the outage" snapshot over to
# failover-verify.sh (a separate script run, so bash variables can't cross the gap).
SNAPSHOT_FILE="/tmp/cp-flink-dr-before-job1.txt"

FORCE=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --force) FORCE=1; shift;;
    -h|--help) echo "Usage: $0 [--force]"; exit 0;;
    *) echo "[ERROR] unknown arg: $1" >&2; exit 1;;
  esac
done

echo ""
echo "=================================================================="
echo "  DR FAILOVER · Phase 1/3 — Assess & snapshot"
echo "=================================================================="
echo "Run this BEFORE the outage — it reads the primary while it's still alive."

# STEP 1 — safety check: the schema must exist on the secondary (Schema Linking).
echo ""
echo "STEP 1: Preflight — Avro schema present on the secondary? (Schema Linking)"
s_sid=$(schema_latest "$SECONDARY_CTX" events-value | jq -r '.id // empty' 2>/dev/null)
if [[ -z "$s_sid" ]]; then
  echo "[ERROR] 'events-value' is NOT on the secondary Schema Registry — Schema Linking has not replicated it." >&2
  if [[ "$FORCE" -eq 1 ]]; then
    echo "   (--force given, continuing anyway)"
  else
    echo "   Fix: ensure the schema exporter is RUNNING, then retry. Override with --force."
    exit 1
  fi
else
  echo "   ✅ secondary has 'events-value' (schema id=$s_sid)."
fi

# STEP 2 — recovery point (read via the CMF REST API).
echo ""
echo "STEP 2: Establish the recovery point (from CMF's savepoint catalog)"
# Read the job's latest COMPLETED savepoint from the primary's CMF (still active/
# reachable at this point, pre-outage). CMF does NOT auto-resume a job cross-cluster,
# so the secondary restores from this explicit pointer.
SP_APP="$(latest_savepoint_path "$PRIMARY_CTX" flink-app || true)"
echo "   flink-app recovery savepoint: ${SP_APP:-<none — will start fresh>}"
if [[ -z "$SP_APP" ]]; then
  echo "   ⚠️  no flink-app savepoint in the catalog yet; the job would start without state."
fi

# STEP 3 — snapshot the last aggregation values computed on the PRIMARY.
echo ""
echo "STEP 3: Snapshot the last aggregation values computed on the PRIMARY"
rm -f "$SNAPSHOT_FILE"
# Is the primary's API server still reachable? (it may already be down mid-failover)
if kubectl --context "$PRIMARY_CTX" get ns "$CONFLUENT_NS" >/dev/null 2>&1; then
  sample_upsert_rows "$PRIMARY_CTX" event-aggregates event_count total_amount > "$SNAPSHOT_FILE"
  echo "   event-aggregates right now:"
  sed 's/^/     /' "$SNAPSHOT_FILE"
  echo "   ✅ snapshot saved — failover-verify.sh will compare against it after the takeover."
else
  echo "   ⚠️  the primary is already unreachable — no live 'before' snapshot is possible."
  echo "       (expected for a true, no-warning unplanned outage; the comparison step will be skipped)"
fi

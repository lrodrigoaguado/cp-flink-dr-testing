#!/usr/bin/env bash
set -uo pipefail

# ─────────────────────────────────────────────────────────────────────────────
# Phase 4 — the DR failover drill, narrated.
#
# Restores the Flink job on the SECONDARY from a snapshot in the shared MinIO
# bucket, so it resumes the running aggregation exactly where the primary left
# off — consuming the Cluster-Linked `events` mirror at the offset preserved
# inside the snapshot, deserialised with the Schema-Linked Avro schema.
#
# Modes:
#   --mode unplanned  (default) restore from the latest RETAINED CHECKPOINT.
#                     Models a real disaster; the primary can already be dead.
#                     RPO ≈ checkpoint interval (10s here).
#   --mode planned    take a fresh SAVEPOINT on the primary first, then fail
#                     over from it. Graceful; requires the primary alive. RPO ≈ 0.
#
# Options: [s3a://…path] explicit snapshot · --force (skip the Schema-Linking safety check)
#
# Simulate a disaster first (unplanned):  docker stop primary-control-plane
# ─────────────────────────────────────────────────────────────────────────────

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

MODE="unplanned"; FORCE=0; SNAPSHOT=""
while [[ $# -gt 0 ]]; do case "$1" in
  --mode) MODE="${2:?}"; shift 2;;
  --force) FORCE=1; shift;;
  s3a://*) SNAPSHOT="$1"; shift;;
  -h|--help) sed -n '3,25p' "$0"; exit 0;;
  *) err "unknown arg: $1"; exit 1;;
esac; done

step() { echo; echo "▶ STEP $1: $2"; }
why()  { echo "   ↳ why: $*"; }

echo "════════════════════════════════════════════════════════════════════════"
echo "  CP FLINK DR FAILOVER  ·  mode=$MODE"
echo "════════════════════════════════════════════════════════════════════════"
echo
echo "The outage: the primary site is gone (or being taken down). We now bring the"
echo "workload up on the SECONDARY."

# STEP 1 — safety check: the schema must exist on the secondary (Schema Linking).
step 1 "Preflight — is the Avro schema present on the secondary? (Schema Linking)"
s_sid=$(schema_latest "$SECONDARY_CTX" events-value | jq -r '.id // empty' 2>/dev/null)
if [[ -z "$s_sid" ]]; then
  err "'events-value' is NOT on the secondary Schema Registry — Schema Linking has not replicated it."
  [[ "$FORCE" -eq 1 ]] && echo "   (--force given, continuing anyway)" || {
    echo "   Fix: ensure the schema exporter is RUNNING, then retry. Override with --force."; exit 1; }
else
  echo "   ✅ secondary has 'events-value' (schema id=$s_sid)."
fi

# STEP 2 — obtain the recovery point.
step 2 "Determine the recovery point in MinIO"
if [[ -n "$SNAPSHOT" ]]; then
  why "explicit path supplied."
elif [[ "$MODE" == "planned" ]]; then
  why "planned failover — take a fresh savepoint on the primary for RPO ≈ 0."
  if ! kc "$PRIMARY_CTX" -n "$CONFLUENT_NS" get flinkapplication flink-app >/dev/null 2>&1; then
    err "primary FlinkApplication unreachable — cannot take a savepoint. Use --mode unplanned."; exit 1
  fi
  nonce=$(( $(date +%s) % 100000 ))
  echo "   Triggering savepoint (savepointTriggerNonce=$nonce) on the primary..."
  kc "$PRIMARY_CTX" -n "$CONFLUENT_NS" patch flinkapplication flink-app \
    --type merge -p "{\"spec\":{\"job\":{\"savepointTriggerNonce\":$nonce}}}" >/dev/null
  echo "   Waiting for a savepoint to appear in MinIO..."
  for i in $(seq 1 30); do
    sp=$(MC ls -r local/flink/ 2>/dev/null | grep 'savepoints/.*/_metadata' | sort -k1,2 | tail -1 | awk '{print $NF}')
    [[ -n "$sp" ]] && { SNAPSHOT="s3a://flink/$(dirname "$sp")"; break; }
    sleep 5
  done
  [[ -z "$SNAPSHOT" ]] && { err "no savepoint appeared; fall back to --mode unplanned."; exit 1; }
else
  why "unplanned failover — use the latest RETAINED CHECKPOINT (primary may be dead)."
  SNAPSHOT="$(latest_checkpoint_s3a)"
fi
[[ -z "$SNAPSHOT" ]] && { err "no snapshot found in MinIO bucket 'flink'."; exit 1; }
age=$(MC stat "local/flink/${SNAPSHOT#s3a://flink/}/_metadata" 2>/dev/null | awk -F': ' '/Date/{print $2}')
echo "   Recovery point : $SNAPSHOT"
echo "   Taken          : ${age:-unknown}   ← everything after this is the RPO (data re-read/lost window)"

# STEP 3 — restore on the secondary.
step 3 "Restore the FlinkApplication on the secondary from that snapshot"
TMP="$(mktemp -t failover-app.XXXX.yaml)"
SP="$SNAPSHOT" yq '.spec.job.initialSavepointPath = strenv(SP)' \
  "${REPO_DIR}/secondary/flink/flink-application.yaml" > "$TMP"
kc "$SECONDARY_CTX" apply -f "$TMP"; rm -f "$TMP"

# STEP 4 — watch it come up.
step 4 "Wait for the restored JobManager + TaskManager on the secondary"
why "the JM log will say 'Restoring … from Savepoint …' — state is being rehydrated."
sleep 25
kc "$SECONDARY_CTX" -n "$CONFLUENT_NS" get flinkapplication flink-app 2>/dev/null | sed 's/^/   /'
kc "$SECONDARY_CTX" -n "$CONFLUENT_NS" get pods 2>/dev/null | grep -E "flink-app" | sed 's/^/   /'

# STEP 5 — prove continuity.
step 5 "Confirm continuity — the per-user counts CONTINUE (they do not reset to 1)"
sleep 5
avro_consume "$SECONDARY_CTX" event-aggregates 6 | grep -E "event_count" | sed 's/^/     /' | head -6
echo
echo "✅ Failover complete — the situation has stabilized on the SECONDARY."

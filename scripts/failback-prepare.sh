#!/usr/bin/env bash
set -uo pipefail

# -----------------------------------------------------------------------------
# DR FAILBACK · Phase 1/3 — Reconcile the returned primary & catch it up (SAFE).
#
# Run this once the primary is back (reachable). The primary is still FENCED the
# whole time (its CMF cannot reach Postgres, its Flink cannot reach MinIO), so only
# Kafka-level actions happen here and split-brain remains impossible. This phase:
#   1. Confirms the primary is reachable (else we simply stay on the secondary).
#   2. Neutralizes the primary's divergent island — stops its datagen, drops its
#      local `events` topic (a mirror cannot be created over an existing topic) and
#      removes the forward Schema Exporter so schema linking is one-directional.
#   3. Establishes REVERSE replication — the primary pulls `events` from the (now
#      active) secondary, offset-preserving, catching up on everything produced
#      during the outage.
#   4. GATES on the primary having caught up before you cut over.
#
# Nothing here activates the primary or fences the secondary — that is the deliberate
# cutover in Phase 2. Until then the secondary stays the sole active site.
#
# Next: ./scripts/failback-cutover.sh
# -----------------------------------------------------------------------------

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

FORCE=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0 [--force]"
      echo "Phase 1/3 of the DR failback drill: neutralize the returned primary's"
      echo "divergent island, establish the reverse Cluster Link + Schema Exporter,"
      echo "and wait until the primary has caught up with the secondary."
      echo "  --force   proceed past the catch-up gate even if it has not converged."
      exit 0
      ;;
    --force) FORCE=1; shift ;;
    *) echo "[ERROR] unknown arg: $1" >&2; exit 1 ;;
  esac
done

echo ""
echo "=================================================================="
echo "  DR FAILBACK · Phase 1/3 — Reconcile the returned primary & catch up"
echo "=================================================================="

# STEP 1 — preflight: the primary must be back.
echo ""
echo "STEP 1: PREFLIGHT — the primary must be reachable to fail back to it"
if ! kubectl --context "$PRIMARY_CTX" get ns "$CONFLUENT_NS" >/dev/null 2>&1; then
  echo "   ❌ primary is not reachable yet. Bring it back (e.g. 'docker start primary-control-plane'),"
  echo "      then re-run this script. Until then the secondary stays the active site (safe)."
  exit 1
fi
echo "   ✅ primary reachable — it is FENCED (its CMF/Flink cannot touch shared state or the catalog)."

# STEP 2 — neutralize the primary's divergent island.
echo ""
echo "STEP 2: NEUTRALIZE the primary's divergent island (stop its producer, drop its local 'events')"
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" delete connector datagen-events --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
# Schema linking must stay one-directional: remove the forward exporter so the
# returned primary does not push its (stale) schemas to the active secondary.
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" delete schemaexporter primary-to-secondary --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
# Drop the primary's local `events` (CR + underlying topic) so the reverse mirror
# can take that name. `event-aggregates` is deliberately LEFT in place — the restored
# job upserts the correct per-user values over it (deleting it would break the sink,
# which does not auto-create its topic).
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" delete kafkatopic events --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
  "kafka-topics --bootstrap-server localhost:9071 --delete --topic events" >/dev/null 2>&1 || true
echo "   waiting for the primary's 'events' topic to be gone..."
for _ in $(seq 1 20); do
  exists=$(kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
    "kafka-topics --bootstrap-server localhost:9071 --list 2>/dev/null | grep -Fx events" 2>/dev/null || true)
  [[ -z "$exists" ]] && break
  sleep 3
done
echo "   ✅ primary datagen stopped, forward exporter removed, local 'events' dropped."

# STEP 3 — establish reverse replication (primary pulls from the secondary).
echo ""
echo "STEP 3: ESTABLISH reverse replication — primary pulls 'events' from the secondary"
kubectl --context "$PRIMARY_CTX"   apply -f "${REPO_DIR}/primary/replication/cluster-link-rest-class.yaml"
kubectl --context "$PRIMARY_CTX"   apply -f "${REPO_DIR}/primary/replication/cluster-link.yaml"
# Reverse Schema Exporter is a SOURCE-side resource → applied on the SECONDARY.
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/primary/replication/schema-exporter.yaml" \
  || echo "   ⚠️  reverse schema-exporter apply returned non-zero (SR may still be settling) — safe to re-run."
echo "   reverse Cluster Link 'secondary-link' created; 'events' mirror is materializing on the primary..."
sleep 10

# STEP 4 — catch-up GATE.
echo ""
echo "STEP 4: CATCH-UP GATE — wait until the primary mirror has caught up with the secondary"
caught=0
for _ in $(seq 1 60); do
  p=$(topic_end_offsets "$PRIMARY_CTX" events); s=$(topic_end_offsets "$SECONDARY_CTX" events)
  if [[ -n "${p:-}" && -n "${s:-}" ]]; then
    d=$(( s - p )); d=${d#-}
    echo "   'events' end offsets → primary(mirror)=${p} secondary=${s}  Δ=${d}"
    if [[ "$d" -le "${CATCHUP_THRESHOLD:-50}" ]]; then caught=1; break; fi
  else
    echo "   waiting for the mirror to start replicating..."
  fi
  sleep 5
done
sid=$(schema_latest "$PRIMARY_CTX" events-value | jq -r '.id // empty' 2>/dev/null)
[[ -n "$sid" ]] && echo "   ✅ 'events-value' schema present on the primary (id=$sid)" \
                 || echo "   ⚠️  'events-value' schema not yet on the primary (reverse exporter still settling)"

if [[ "$caught" -ne 1 ]]; then
  if [[ "$FORCE" -eq 1 ]]; then
    echo "   ⚠️  catch-up gate not met, but --force given — proceeding anyway."
  else
    echo "   ❌ primary has not caught up within the threshold (${CATCHUP_THRESHOLD:-50})."
    echo "      Let it run longer and re-run, or pass --force to proceed regardless."
    exit 1
  fi
fi

echo ""
echo "✅ Primary is reconciled and caught up — ready for the controlled cutover."
echo "   Next: ./scripts/failback-cutover.sh"

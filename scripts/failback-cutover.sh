#!/usr/bin/env bash
set -uo pipefail

# -----------------------------------------------------------------------------
# DR FAILBACK · Phase 2/3 — Stop the secondary, cut over, re-arm (the SWITCH).
#
# Run this after failback-prepare.sh reports the primary is caught up. It is the
# mirror image of failover-takeover.sh, and it keeps the single-active invariant at
# every instant by fencing the secondary BEFORE it activates the primary:
#   1. Snapshot the secondary's per-user state (for the continuity proof).
#   2. Stop the secondary: stop its producer, take a FINAL savepoint.
#   3. Final catch-up (Δ→0) then PROMOTE the primary's 'events' mirror to writable.
#   4. FENCE the secondary (it becomes the inert standby) — before the primary starts.
#   5. UNFENCE the primary + RESET its stale Flink HA (so it restores from the
#      savepoint, not old HA state).
#   6. ACTIVATE the primary: start its datagen, scale CMF up, resume the job from
#      the secondary's final savepoint.
#   7. RE-ARM forward DR (primary→secondary) — back to the original steady state.
#
# Next: ./scripts/failback-verify.sh
# -----------------------------------------------------------------------------

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

SNAPSHOT_FILE="/tmp/cp-flink-dr-before-failback.txt"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0"
      echo "Phase 2/3 of the DR failback drill: stop the secondary, promote the"
      echo "primary's reverse mirror, fence the secondary, and resume the job on the"
      echo "primary from the secondary's final savepoint, then re-arm forward DR."
      exit 0
      ;;
    *) echo "[ERROR] unknown arg: $1" >&2; exit 1 ;;
  esac
done

echo ""
echo "=================================================================="
echo "  DR FAILBACK · Phase 2/3 — Stop, cut over, re-arm"
echo "=================================================================="

# STEP 1 — snapshot the secondary's per-user state (the before/after proof).
echo ""
echo "STEP 1: SNAPSHOT the secondary's per-user aggregates (pre-cutover, for the continuity check)"
sample_upsert_rows "$SECONDARY_CTX" event-aggregates event_count total_amount > "$SNAPSHOT_FILE" 2>/dev/null || true
wc -l < "$SNAPSHOT_FILE" 2>/dev/null | sed 's/^/   users captured: /' || true

# STEP 2 — stop the secondary: stop its producer, take a FINAL savepoint.
echo ""
echo "STEP 2: STOP the secondary — stop its datagen, then take a FINAL savepoint"
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" delete connector datagen-events --ignore-not-found >/dev/null 2>&1
echo "   producer stopped; letting the job drain the last records..."
sleep 15
before_sp="$(latest_savepoint_path "$SECONDARY_CTX" flink-app)"
NONCE=$(date +%s)
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" patch flinkapplication flink-app --type merge \
  -p "{\"spec\":{\"job\":{\"savepointTriggerNonce\":$NONCE}}}" >/dev/null 2>&1 \
  && echo "   final savepoint triggered (nonce=$NONCE); waiting for it in the shared catalog..."
SP_APP=""
# Each latest_savepoint_path call opens its own short-lived port-forward (cmf_curl) --
# a bit more overhead per iteration than the old direct-DB read, but negligible next
# to the 5s poll interval and the real time a savepoint itself takes to complete.
for _ in $(seq 1 60); do
  cur="$(latest_savepoint_path "$SECONDARY_CTX" flink-app)"
  if [[ -n "$cur" && "$cur" != "$before_sp" ]]; then SP_APP="$cur"; break; fi
  sleep 5
done
if [[ -n "$SP_APP" ]]; then
  echo "   ✅ final savepoint recorded: $SP_APP"
else
  SP_APP="$before_sp"
  echo "   ⚠️  no new savepoint appeared in time — falling back to the latest recorded: ${SP_APP:-<none>}"
fi

# STEP 3 — final catch-up, then promote the primary's 'events' mirror to writable.
echo ""
echo "STEP 3: PROMOTE the primary 'events' mirror (after a final catch-up with the now-static secondary)"
for _ in $(seq 1 30); do
  p=$(topic_end_offsets "$PRIMARY_CTX" events); s=$(topic_end_offsets "$SECONDARY_CTX" events)
  if [[ -n "${p:-}" && -n "${s:-}" ]]; then
    d=$(( s - p )); d=${d#-}
    echo "   'events' end offsets → primary(mirror)=${p} secondary=${s}  Δ=${d}"
    [[ "$d" -eq 0 ]] && break
  fi
  sleep 4
done
TMP_LINK="$(mktemp -t failback-link.XXXX.yaml)"
STATE=FAILOVER yq '.spec.mirrorTopics[0].state = strenv(STATE)' \
  "${REPO_DIR}/primary/replication/cluster-link.yaml" > "$TMP_LINK"
kubectl --context "$PRIMARY_CTX" apply -f "$TMP_LINK" >/dev/null; rm -f "$TMP_LINK"
echo "   'events' mirror → FAILOVER ; waiting for it to become writable on the primary..."
for _ in $(seq 1 30); do
  mstate=$(kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" get clusterlink secondary-link \
             -o jsonpath='{.status.mirrorTopics.events.status}' 2>/dev/null)
  case "$mstate" in ""|ACTIVE|PENDING*) sleep 3 ;; *) break ;; esac
done
[[ -n "${mstate:-}" && "$mstate" != "ACTIVE" ]] \
  && echo "   ✅ primary 'events' is now $mstate → writable" \
  || echo "   ⚠️  mirror state not confirmed (status='${mstate:-<none>}') — proceeding; the producer will retry."

# STEP 4 — fence the secondary (it becomes the inert standby) BEFORE the primary starts.
echo ""
echo "STEP 4: FENCE the secondary (it becomes the dormant standby) — before activating the primary"
# Tear down the secondary job robustly first. reset_flinkapp is CMF-independent, so it
# does NOT deadlock on the FlinkApplication finalizer (which would happen if we scaled
# the secondary CMF to 0 before deleting the CR). Then scale CMF down and fence creds.
reset_flinkapp "$SECONDARY_CTX"
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" scale deployment "$CMF_DEPLOYMENT" --replicas=0 >/dev/null 2>&1
fence_site secondary

# STEP 5 — reset the primary's stale flink-app, then unfence it.
echo ""
echo "STEP 5: RESET the primary's stale flink-app, then UNFENCE it (so nothing auto-deploys the old spec)"
# Do the reset while the primary is STILL fenced: reset_flinkapp is CMF-independent, and
# clearing the stale CR + HA now means that when the primary CMF activates there is
# nothing (CR or HA) to auto-deploy — the fresh, savepoint-pinned CR applied in STEP 6
# is the only thing that deploys.
reset_flinkapp "$PRIMARY_CTX"
unfence_site primary
echo "   ✅ stale primary flink-app cleared; primary credentials enabled."

# STEP 6 — activate the primary: producer + CMF + resume from the secondary's savepoint.
echo ""
echo "STEP 6: ACTIVATE the primary — start datagen, scale CMF to 1, resume from the final savepoint"
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/data/datagen-connector.yaml" >/dev/null
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" scale deployment "$CMF_DEPLOYMENT" --replicas=1 >/dev/null \
  && echo "[$PRIMARY_CTX] CMF scaled to 1 replica(s)"
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" rollout status "deployment/$CMF_DEPLOYMENT" --timeout=300s || true
kubectl --context "$PRIMARY_CTX" apply -f "${REPO_DIR}/primary/flink/flink-environment.yaml"
TMP_APP="$(mktemp -t failback-app.XXXX.yaml)"
if [[ -n "$SP_APP" ]]; then
  SP="$SP_APP" yq '.spec.job.initialSavepointPath = strenv(SP)' \
    "${REPO_DIR}/primary/flink/flink-application.yaml" > "$TMP_APP"
  echo "   Restoring from: $SP_APP"
else
  cp "${REPO_DIR}/primary/flink/flink-application.yaml" "$TMP_APP"
  echo "   ⚠️  no savepoint path — the job would start fresh (check the shared catalog)."
fi
kubectl --context "$PRIMARY_CTX" apply -f "$TMP_APP"; rm -f "$TMP_APP"
echo "   waiting for the restored JobManager + TaskManager to come up..."
sleep 30
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /'

# STEP 7 — re-arm forward DR (primary→secondary): back to the original steady state.
echo ""
echo "STEP 7: RE-ARM forward DR (primary→secondary) — the secondary becomes the fenced standby again"
# Drop the secondary's promoted writable 'events' so the forward link can recreate it as a mirror.
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" delete clusterlink primary-link --ignore-not-found --timeout=90s >/dev/null 2>&1 || true
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
  "kafka-topics --bootstrap-server localhost:9071 --delete --topic events" >/dev/null 2>&1 || true
for _ in $(seq 1 20); do
  exists=$(kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
    "kafka-topics --bootstrap-server localhost:9071 --list 2>/dev/null | grep -Fx events" 2>/dev/null || true)
  [[ -z "$exists" ]] && break
  sleep 3
done
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link-rest-class.yaml" >/dev/null
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/replication/cluster-link.yaml" >/dev/null
# Restore forward schema linking (primary→secondary); remove the reverse exporter.
kubectl --context "$PRIMARY_CTX"   apply -f "${REPO_DIR}/secondary/replication/schema-exporter.yaml" >/dev/null 2>&1 \
  || echo "   ⚠️  forward schema-exporter apply returned non-zero (SR settling) — safe to re-run."
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" delete schemaexporter secondary-to-primary --ignore-not-found --timeout=90s >/dev/null 2>&1 || true
echo "   ✅ forward Cluster Link + Schema Exporter re-armed; the secondary is a fenced dormant standby."
echo "   (The promoted reverse 'secondary-link' is left in place on the primary — inert; cleanup.sh removes it.)"

echo ""
echo "Cutover complete. Next: ./scripts/failback-verify.sh"

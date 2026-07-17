#!/usr/bin/env bash
set -uo pipefail

# -----------------------------------------------------------------------------
# DR FAILOVER · Phase 2/3 — Fence, take over, resume (the actual takeover).
#
# Run this AFTER simulating the outage (docker stop primary-control-plane) and
# after primary-status-checkpoint.sh has told you the recovery point. Both CMFs
# share ONE Postgres catalog and ONE MinIO bucket, so this is not "copy state
# across" — it is a takeover of the single active control plane:
#   1. FENCE     the primary CMF (guarantee a single active writer).
#   2. TAKE OVER the data plane — promote the 'events' mirror + restart the
#                datagen producer, so the resumed job gets a live, growing source.
#   3. ACTIVATE  the secondary CMF (it inherits the shared catalog).
#   4. RESUME    the FlinkApplication on the secondary, restoring from the
#                savepoint already recorded in the shared catalog.
#
# Data-plane takeover matters: on the secondary 'events' is a READ-ONLY mirror fed by
# the (now-dead) primary. The restored job would catch up to the last mirrored offset
# and then STARVE. So we PROMOTE the mirror to a writable topic and start a local
# datagen connector, giving the resumed job a live, growing source.
#
# Next: ./scripts/failover-verify.sh
# -----------------------------------------------------------------------------

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0"
      echo "Phase 2/3 of the DR failover drill: fence the primary CMF, take over the"
      echo "data plane (promote the 'events' mirror + start the datagen producer on the"
      echo "secondary), activate the secondary CMF, and resume the FlinkApplication from"
      echo "the savepoint recorded in the shared catalog."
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
echo "  DR FAILOVER · Phase 2/3 — Fence, take over, resume"
echo "=================================================================="

# STEP 1 — fence the primary at the shared-services layer (disaster-proof).
echo ""
echo "STEP 1: FENCE the primary at the shared-services layer (single active writer — holds even if it returns)"
# The fence disables the primary's MinIO user + Postgres role on the ALWAYS-UP
# shared services, so it holds even though the primary is hard-down here — and keeps
# holding if the primary comes back unannounced (its CMF/Flink cannot authenticate).
fence_site primary
# Belt-and-suspenders: if the primary API is still reachable (a planned failover),
# also scale its CMF to 0. In a real outage this is skipped — the fence above suffices.
if kubectl --context "$PRIMARY_CTX" get ns "$CONFLUENT_NS" >/dev/null 2>&1; then
  kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" scale deployment "$CMF_DEPLOYMENT" --replicas=0 >/dev/null \
    && echo "   primary CMF also scaled to 0 (it was still reachable)."
  kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" rollout status "deployment/$CMF_DEPLOYMENT" --timeout=120s 2>/dev/null || true
else
  echo "   primary unreachable (expected in a real outage) — credential fence already applied."
fi

# STEP 2 — data-plane takeover: make 'events' writable and restart the producer.
echo ""
echo "STEP 2: DATA-PLANE takeover — promote 'events' topic and start the datagen producer on the secondary"
MIRROR_STATE="FAILOVER"
# CFK promotes a mirror topic declaratively: set spec.mirrorTopics[].state and re-apply.
TMPL="$(mktemp -t failover-link.XXXX.yaml)"
STATE="$MIRROR_STATE" yq '.spec.mirrorTopics[0].state = strenv(STATE)' \
  "${REPO_DIR}/secondary/replication/cluster-link.yaml" > "$TMPL"
kubectl --context "$SECONDARY_CTX" apply -f "$TMPL" >/dev/null; rm -f "$TMPL"
echo "   'events' mirror → $MIRROR_STATE ; waiting for it to become a writable topic..."
mstate=""
for _ in $(seq 1 30); do
  mstate=$(kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get clusterlink primary-link \
             -o jsonpath='{.status.mirrorTopics.events.status}' 2>/dev/null)
  case "$mstate" in ""|ACTIVE|PENDING*) sleep 3 ;; *) break ;; esac
done
if [[ -n "$mstate" && "$mstate" != "ACTIVE" ]]; then
  echo "   ✅ 'events' is now $mstate → writable on the secondary."
else
  echo "   ⚠️  mirror state not confirmed (status='${mstate:-<none>}'); proceeding — the producer will retry."
fi
# Start the standby's datagen connector against the idle Connect deployed in Stage 1c.
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get connect connect >/dev/null 2>&1 \
  || echo "   ⚠️  secondary Connect not found — deploy-secondary.sh deploys the idle Connect it needs."
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/data/datagen-connector.yaml" >/dev/null
echo "   ✅ secondary datagen connector created — 'events' is now being produced HERE."

# STEP 3 — activate the secondary: enable its credentials, then scale the CMF up.
echo ""
echo "STEP 3: ACTIVATE the secondary — enable its shared-service credentials, then scale CMF to 1 replica"
unfence_site secondary        # the secondary's CMF (Postgres) + Flink (MinIO) need these
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" scale deployment "$CMF_DEPLOYMENT" --replicas=1 >/dev/null \
  && echo "[$SECONDARY_CTX] CMF scaled to 1 replica(s)"
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" rollout status "deployment/$CMF_DEPLOYMENT" --timeout=300s || true

# Recovery savepoint — read via the secondary's CMF REST API, now that it is up.
# Deliberately NOT read from the primary's CMF (which would be the intuitive place to
# look, since it authored the savepoint): in a real outage the primary cluster is
# actually down (docker stop primary-control-plane), so its CMF is not reachable at
# all, not merely fenced. The secondary's CMF shares the exact same Postgres catalog,
# so once it is active it reports the identical savepoint history the primary would
# have -- this is the same "no metadata replication needed" property the README
# describes for the shared catalog generally.
SP_APP="$(latest_savepoint_path "$SECONDARY_CTX" flink-app || true)"

# STEP 4 — resume the FlinkApplication on the secondary, restoring from the catalog savepoint.
echo ""
echo "STEP 4: RESUME the FlinkApplication on the secondary (restore from the shared-catalog savepoint)"
kubectl --context "$SECONDARY_CTX" apply -f "${REPO_DIR}/secondary/flink/flink-environment.yaml"
# Restore state via job.initialSavepointPath (raw s3a path).
TMP1="$(mktemp -t failover-app.XXXX.yaml)"
if [[ -n "$SP_APP" ]]; then
  SP="$SP_APP" yq '.spec.job.initialSavepointPath = strenv(SP)' \
    "${REPO_DIR}/secondary/flink/flink-application.yaml" > "$TMP1"
  echo "   Restoring from: $SP_APP"
else
  cp "${REPO_DIR}/secondary/flink/flink-application.yaml" "$TMP1"
fi
kubectl --context "$SECONDARY_CTX" apply -f "$TMP1"; rm -f "$TMP1"
echo "   Waiting for the restored JobManager + TaskManager to come up..."
sleep 30
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /'
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get pods 2>/dev/null | grep -E "flink" | sed 's/^/   /'

echo
echo "Takeover complete. Next: ./scripts/failover-verify.sh"

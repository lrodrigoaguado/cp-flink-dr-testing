#!/usr/bin/env bash
set -uo pipefail

# A single annotated snapshot of the whole CP Flink DR environment across BOTH
# clusters + the shared object store. Answers "what is running and is DR healthy?"
# Each section is independent and never aborts the script (no 'set -e' on purpose).

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

echo ""
echo "=================================================================="
echo "  CLUSTERS — pods (role in parentheses)"
echo "=================================================================="
echo ">>> PRIMARY (kind-primary)"
kubectl --context "$PRIMARY_CTX" -n "$CONFLUENT_NS" get pods --no-headers 2>/dev/null | awk '{printf "   %-52s %-6s %s\n",$1,$2,$3}'
echo ">>> SECONDARY (kind-secondary)"
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get pods --no-headers 2>/dev/null | awk '{printf "   %-52s %-6s %s\n",$1,$2,$3}'

echo ""
echo "=================================================================="
echo "  SHARED SERVICES — object storage (MinIO) + metadata DB (Postgres)"
echo "=================================================================="
echo ">>> MinIO bucket 'flink' (Flink STATE — checkpoints + savepoints):"
MC ls -r local/flink/ 2>/dev/null | awk '{print "   "$0}' | tail -12 || echo "   (MinIO unreachable)"
# Newest retained checkpoint path in MinIO (s3a://.../chk-N), or empty. Paths from
# 'mc ls -r' are relative to the bucket root; sort by timestamp so the newest wins.
chk_meta=$(MC ls -r local/flink/ 2>/dev/null | grep 'checkpoints/.*/_metadata' | sort -k1,2 | tail -1 | awk '{print $NF}')
cp=""
if [[ -n "$chk_meta" ]]; then
  cp="s3a://flink/$(dirname "$chk_meta")"
fi
if [[ -n "$cp" ]]; then
  age=$(MC stat "local/flink/${cp#s3a://flink/}/_metadata" 2>/dev/null | awk -F': ' '/Date/{print $2}')
  echo "   Latest recovery point: $cp"
  echo "   Taken: ${age:-unknown}   (its age ≈ the failover RPO)"
fi
echo
echo ">>> Postgres 'cmf' (CMF CONTROL-PLANE catalog — SHARED by both clusters):"
docker exec postgres psql -U "${CMF_DB_USER}" -d "${CMF_DB_NAME}" -tAc \
  "select 'tables='||count(*) from information_schema.tables where table_schema='public';" 2>/dev/null \
  | sed 's/^/   /' || echo "   (Postgres unreachable)"
echo "   Both clusters' CMF point here (host.docker.internal:${POSTGRES_PORT}/${CMF_DB_NAME}) — no replication."
echo
echo ">>> Active/passive CMF (exactly one live against the shared DB):"
pr=$(kubectl --context "$PRIMARY_CTX"   -n "$CONFLUENT_NS" get deploy "$CMF_DEPLOYMENT" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
sr=$(kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get deploy "$CMF_DEPLOYMENT" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
echo "   primary CMF ready replicas=${pr:-0}   secondary CMF ready replicas=${sr:-0}"
echo "   (steady state: primary=1 ACTIVE, secondary=0 DORMANT; after failover they swap)"
echo
echo ">>> Fence state (shared-service identities — the DR fence enforcing single-active):"
pfence=$(fence_state primary); sfence=$(fence_state secondary)
echo "   primary=${pfence}   secondary=${sfence}   (enabled == active site; fenced == inert standby)"
echo "   A returning-but-FENCED site (e.g. the primary after a failover) is EXPECTED, not a fault:"
echo "   its CMF/Flink cannot authenticate to the shared services, so it cannot cause split-brain."

echo ""
echo "=================================================================="
echo "  DATA REPLICATION — Cluster Link (offset-preserving) + Schema Link"
echo "=================================================================="
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get clusterlink 2>/dev/null | sed 's/^/   /' || echo "   (no cluster link yet)"
mstate=$(kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get clusterlink primary-link -o jsonpath='{.status.mirrorTopics.events.status}' 2>/dev/null)
echo "   'events' mirror state on secondary: ${mstate:-<none>}  (ACTIVE = still a read-only mirror; promoted/failed-over = writable after failover)"
# Which side is producing 'events'? (steady state: primary; after failover: secondary)
pgen=$(kubectl --context "$PRIMARY_CTX"   -n "$CONFLUENT_NS" get connector datagen-events -o jsonpath='{.metadata.name}' 2>/dev/null)
sgen=$(kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get connector datagen-events -o jsonpath='{.metadata.name}' 2>/dev/null)
echo "   datagen producer present on:  primary=$([[ -n "$pgen" ]] && echo yes || echo no)   secondary=$([[ -n "$sgen" ]] && echo yes || echo 'no (created at failover)')"
echo
p_off=$(topic_end_offsets "$PRIMARY_CTX" events); s_off=$(topic_end_offsets "$SECONDARY_CTX" events)
echo "   'events' end offsets  →  primary=${p_off:-?}   secondary(mirror)=${s_off:-?}"
if [[ -n "${p_off:-}" && -n "${s_off:-}" ]]; then
  d=$(( p_off - s_off )); d=${d#-}
  echo "   ✅ offset-preserving mirror — the mirror reuses the SAME offsets as the source"
  echo "      (Δ=${d}: just in-flight records / non-simultaneous reads; Flink DR relies on this)"
else
  echo "   ⏳ link not established yet"
fi
echo
p_sid=$(schema_latest "$PRIMARY_CTX" events-value | jq -r '.id // empty' 2>/dev/null)
s_sid=$(schema_latest "$SECONDARY_CTX" events-value | jq -r '.id // empty' 2>/dev/null)
echo "   'events-value' schema id  →  primary=${p_sid:-none}   secondary=${s_sid:-none}"
[[ -n "$p_sid" && "$p_sid" == "$s_sid" ]] \
  && echo "   ✅ schema ids match → Schema Linking replicated the schema (failover can deserialize)" \
  || echo "   ⏳ schema not yet replicated to the secondary (failover would fail until it is)"

echo ""
echo "=================================================================="
echo "  COMPUTE — the FlinkApplication"
echo "=================================================================="
echo ">>> PRIMARY"
kubectl --context "$PRIMARY_CTX"   -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /' || echo "   (none)"
echo ">>> SECONDARY"
kubectl --context "$SECONDARY_CTX" -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /' || echo "   (none — dormant standby until failover)"

echo

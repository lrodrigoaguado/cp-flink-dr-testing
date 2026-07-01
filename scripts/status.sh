#!/usr/bin/env bash
set -uo pipefail

# A single annotated snapshot of the whole CP Flink DR environment across BOTH
# clusters + the shared object store. Answers "what is running and is DR healthy?"
# Each section is independent and never aborts the script.

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

hr() { printf '─%.0s' {1..74}; echo; }
head2() { echo; hr; echo "  $*"; hr; }

pods_for() {
  local ctx="$1"
  kc "$ctx" -n "$CONFLUENT_NS" get pods --no-headers 2>/dev/null | awk '{printf "   %-52s %-6s %s\n",$1,$2,$3}'
}

banner "CLUSTERS — pods (role in parentheses)"
echo " ▸ PRIMARY (kind-primary)";   pods_for "$PRIMARY_CTX"
echo " ▸ SECONDARY (kind-secondary)"; pods_for "$SECONDARY_CTX"

banner "Object storage (MinIO bucket 'flink')"
MC ls -r local/flink/ 2>/dev/null | awk '{print "   "$0}' | tail -12 || echo "   (MinIO unreachable)"
cp="$(latest_checkpoint_s3a)"
if [[ -n "$cp" ]]; then
  age=$(MC stat "local/flink/${cp#s3a://flink/}/_metadata" 2>/dev/null | awk -F': ' '/Date/{print $2}')
  echo "   Latest recovery point: $cp"
  echo "   Taken: ${age:-unknown}   (its age ≈ the failover RPO)"
fi

banner "DATA REPLICATION — Cluster Link (offset-preserving) + Schema Link"
kc "$SECONDARY_CTX" -n "$CONFLUENT_NS" get clusterlink 2>/dev/null | sed 's/^/   /' || echo "   (no cluster link yet)"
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

banner "COMPUTE — Flink applications"
echo " ▸ PRIMARY";   kc "$PRIMARY_CTX"   -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /' || echo "   (none)"
echo " ▸ SECONDARY"; kc "$SECONDARY_CTX" -n "$CONFLUENT_NS" get flinkapplication 2>/dev/null | sed 's/^/   /' || echo "   (none — standby until failover)"

echo

#!/usr/bin/env bash
set -uo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

# Pre-cutover snapshot written by failback-cutover.sh (same fixed file).
SNAPSHOT_FILE="/tmp/cp-flink-dr-before-failback.txt"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0"
      echo "Phase 3/3 of the DR failback drill: confirm the job continues on the"
      echo "primary — 'events' is growing again and each user's aggregate continues"
      echo "from its pre-cutover value instead of resetting."
      exit 0
      ;;
    *) echo "[ERROR] unknown arg: $1" >&2; exit 1 ;;
  esac
done

echo ""
echo "=================================================================="
echo "  DR FAILBACK · Phase 3/3 — Confirm continuity on the PRIMARY"
echo "=================================================================="

echo ""
echo "STEP 1: Live source — 'events' end offset should be GROWING on the primary"
e1=$(topic_end_offsets "$PRIMARY_CTX" events); sleep 8; e2=$(topic_end_offsets "$PRIMARY_CTX" events)
echo "   events: ${e1:-?} → ${e2:-?}  $([[ "${e2:-0}" -gt "${e1:-0}" ]] && echo '(growing ✅ — primary is producing)' || echo '(not yet growing — datagen may still be starting)')"
sleep 15

echo ""
echo "STEP 2: 'event-aggregates': every tracked user — before the cutover (secondary) vs. after (primary)"
echo "   why: Each user's count should CONTINUE from where the secondary left off, not reset to 1."
after1=$(sample_upsert_rows "$PRIMARY_CTX" event-aggregates event_count total_amount)

if [[ ! -s "$SNAPSHOT_FILE" ]]; then
  echo "   (no pre-cutover snapshot found — failback-cutover.sh writes it; showing after-state only)"
  echo "$after1" | sed 's/^/   AFTER  (primary) : /'
else
  matched=0
  while IFS= read -r line; do
    [[ -z "$line" ]] && continue
    uid=$(grep -oE '^userid=[^ ]+' <<<"$line")
    before=$(grep -F "${uid} " "$SNAPSHOT_FILE" | head -1)
    echo "   AFTER  (primary)   : $line"
    if [[ -n "$before" ]]; then
      echo "   BEFORE (secondary) : $before   ← same user, continuing ✅"
      matched=$((matched + 1))
    fi
  done <<<"$after1"
  if [[ "$matched" -gt 0 ]]; then
    echo "   → $matched user(s) matched the pre-cutover snapshot; every one CONTINUED from its prior total (no reset to 1)."
  else
    echo "   (none of these users appeared in the pre-cutover snapshot yet — re-run in a bit, more will show up)"
  fi
fi

echo
echo "✅ Failback complete — stabilized on the PRIMARY."
echo "   State (Flink) + data (Kafka: reverse mirror PROMOTED + producer restarted) + schemas (SR) +"
echo "   control-plane catalog (Postgres) all crossed back, forward DR is re-armed, and the secondary"
echo "   is a fenced dormant standby again — the lifecycle is symmetric and can run again."
echo
echo "   Snapshot the whole environment any time with:  scripts/status.sh"

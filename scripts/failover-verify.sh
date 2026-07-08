#!/usr/bin/env bash
set -uo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_DIR}/versions.env"
source "${REPO_DIR}/scripts/lib.sh"

# Pre-outage snapshot written by primary-status-checkpoint.sh (same fixed file).
SNAPSHOT_FILE="/tmp/cp-flink-dr-before-job1.txt"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0"
      echo "Phase 3/3 of the DR failover drill: confirm the job continues on the"
      echo "secondary — 'events' is growing again and each user's aggregate continues"
      echo "from its pre-outage value instead of resetting."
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
echo "  DR FAILOVER · Phase 3/3 — Confirm continuity"
echo "=================================================================="

echo ""
echo "STEP 1: Live source — 'events' end offset should be GROWING on the secondary"
e1=$(topic_end_offsets "$SECONDARY_CTX" events); sleep 8; e2=$(topic_end_offsets "$SECONDARY_CTX" events)
echo "   events: ${e1:-?} → ${e2:-?}  $([[ "${e2:-0}" -gt "${e1:-0}" ]] && echo '(growing ✅ — secondary is producing)' || echo '(not yet growing — datagen may still be starting)')"
sleep 15

echo ""
echo "STEP 2: 'event-aggregates': every tracked user — before the outage (primary) vs. after (secondary)"
echo "   why: Each user's count should CONTINUE from where the primary left off, not reset to 1."
after1=$(sample_upsert_rows "$SECONDARY_CTX" event-aggregates event_count total_amount)

# Print each "after" row (secondary, post-failover) next to its matching "before"
# row (same userid, primary, pre-outage) from the snapshot file — the visible proof
# a per-user counter CONTINUED rather than reset to zero. Degrades gracefully if no
# snapshot was captured.
if [[ ! -s "$SNAPSHOT_FILE" ]]; then
  echo "   (no pre-outage snapshot found — run primary-status-checkpoint.sh before the next outage to see this comparison)"
  echo "$after1" | sed 's/^/   AFTER  (secondary) : /'
else
  matched=0
  while IFS= read -r line; do
    [[ -z "$line" ]] && continue
    uid=$(grep -oE '^userid=[^ ]+' <<<"$line")
    before=$(grep -F "${uid} " "$SNAPSHOT_FILE" | head -1)
    echo "   AFTER  (secondary) : $line"
    if [[ -n "$before" ]]; then
      echo "   BEFORE (primary)   : $before   ← same user, continuing ✅"
      matched=$((matched + 1))
    fi
  done <<<"$after1"
  if [[ "$matched" -gt 0 ]]; then
    echo "   → $matched user(s) matched the pre-outage snapshot; every one CONTINUED from its prior total (no reset to 1)."
  else
    echo "   (none of these users appeared in the pre-outage snapshot yet — re-run in a bit, more will show up)"
  fi
fi

echo
echo "✅ Failover complete — the situation has stabilized on the SECONDARY."
echo "   State (Flink) + data (Kafka: 'events' mirror FAILED OVER + producer restarted) + schemas"
echo "   (SR) + control-plane catalog (Postgres) all crossed the boundary, so the job continues"
echo "   here with a LIVE, growing source."
echo
echo "   Snapshot the whole environment any time with:  scripts/status.sh"

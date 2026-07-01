#!/usr/bin/env bash
set -euo pipefail

# CP Flink Disaster Recovery test environment — unattended, end-to-end bring-up.
#
# This is the "just run it" shortcut: it invokes the three staged deploy scripts
# in order (object storage → primary → secondary). For the GUIDED, self-explaining
# experience — where each stage prints what it deployed and which settings matter
# for DR — run the three scripts individually instead (see README, Stage 1):
#
#   scripts/deploy-object-storage.sh
#   scripts/deploy-primary.sh
#   scripts/deploy-secondary.sh
#
# Usage: ./run_all.sh

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=versions.env
source "${REPO_DIR}/versions.env"
# shellcheck source=scripts/lib.sh
source "${REPO_DIR}/scripts/lib.sh"

while [[ $# -gt 0 ]]; do case "$1" in
  -h|--help) echo "Usage: $0"; exit 0;;
  *) err "unknown arg: $1"; exit 1;;
esac; done

"${REPO_DIR}/scripts/deploy-object-storage.sh"
"${REPO_DIR}/scripts/deploy-primary.sh"
"${REPO_DIR}/scripts/deploy-secondary.sh"

banner "All three pillars are up"
log "Steady-state snapshot :  ./scripts/status.sh"
log "Run a failover drill  :  ./scripts/failover.sh"

#!/usr/bin/env bash
set -euo pipefail

# ─────────────────────────────────────────────────────────────────────────────
# STAGE 1 · PILLAR 3 — Object storage (MinIO)
#
# Deploy this FIRST. It is the one resource BOTH clusters share, and it is the
# carrier of the Flink job STATE across the failover boundary: the primary writes
# its checkpoints/savepoints here, and after a disaster the secondary reads them
# back to resume the job exactly where it left off.
# ─────────────────────────────────────────────────────────────────────────────

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../versions.env
source "${REPO_DIR}/versions.env"
# shellcheck source=lib.sh
source "${REPO_DIR}/scripts/lib.sh"

banner "STAGE 1 · Object storage (MinIO) — the shared state carrier"

preflight_tools docker

subhead "Starting MinIO and creating the 'flink' bucket"
docker compose -f "${REPO_DIR}/minio/docker-compose.yml" up -d
docker compose -f "${REPO_DIR}/minio/docker-compose.yml" wait createbuckets

# ── Educational summary ──────────────────────────────────────────────────────
subhead "What was deployed"
deployed "MinIO S3-compatible object store (docker container 'minio')"
deployed "S3 API  → ${MINIO_S3_ENDPOINT}   (the endpoint used from INSIDE both kind clusters)"
deployed "Console → http://localhost:9001   (minioadmin / minioadmin)"
deployed "Bucket  → flink/  (Flink will create checkpoints/ and savepoints/ under it)"

subhead "Why this is the foundation of CP Flink DR"
drcfg   "Both clusters use the SAME s3.endpoint and the SAME bucket"
because "a snapshot the primary writes is therefore byte-for-byte readable by the"
because "secondary — object storage is the only carrier of Flink STATE between clusters."
drcfg   "The store lives OUTSIDE both kind clusters (a plain docker container)"
because "if an entire cluster is lost, the state it checkpointed still exists here and"
because "can be restored onto the other cluster. State that lived only inside the dead"
because "cluster would be gone."

echo
log "Object storage ready.  Next stage → scripts/deploy-primary.sh"

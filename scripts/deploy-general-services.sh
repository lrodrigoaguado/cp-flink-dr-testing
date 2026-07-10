#!/usr/bin/env bash
set -euo pipefail

# -----------------------------------------------------------------------------
# STAGE 1 · SHARED SERVICES -- object storage (MinIO) + metadata DB (Postgres)
#
# Deploy this FIRST. These two services are the ONLY things both clusters share,
# and together they are the DR backbone:
#   - MinIO    carries the Flink job STATE (checkpoints/savepoints) across clusters.
#   - Postgres is the CMF metadata catalog, SHARED by both clusters' CMF instances,
#     so the secondary already knows every application/statement + savepoint the
#     primary authored -- no metadata replication needed.
# -----------------------------------------------------------------------------

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../versions.env
source "${REPO_DIR}/versions.env"
# shellcheck source=lib.sh
source "${REPO_DIR}/scripts/lib.sh"

COMPOSE="${REPO_DIR}/general-services/docker-compose.yml"

echo ""
echo "=================================================================="
echo "  STAGE 1 · Shared services (MinIO + Postgres) — the DR backbone"
echo "=================================================================="

# This stage only needs docker (it is just a docker-compose bring-up).
if ! command -v docker >/dev/null 2>&1; then
  echo "[ERROR] Required command not found: docker" >&2
  exit 1
fi

docker compose -f "$COMPOSE" up -d

# Poll for readiness directly (robust across docker-compose versions, whose
# "compose wait" can error on a one-shot that has already exited).
echo "waiting for the 'flink' bucket in MinIO..."
for _ in $(seq 1 30); do
  MC ls local/flink >/dev/null 2>&1 && break
  sleep 2
done
if ! MC ls local/flink >/dev/null 2>&1; then
  echo "[ERROR] MinIO bucket 'flink' did not become ready" >&2
  exit 1
fi

echo "waiting for Postgres database '${CMF_DB_NAME}'..."
for _ in $(seq 1 30); do
  docker exec postgres pg_isready -U "$CMF_DB_USER" -d "$CMF_DB_NAME" >/dev/null 2>&1 && break
  sleep 2
done
if ! docker exec postgres pg_isready -U "$CMF_DB_USER" -d "$CMF_DB_NAME" >/dev/null 2>&1; then
  echo "[ERROR] Postgres did not become ready" >&2
  exit 1
fi

# --- Per-site identities: the DR FENCE ---------------------------------------
# The active site is the one whose shared-service identity is ENABLED. Failover/
# failback disables the losing site's identity here (on the always-up shared
# services), so a site that returns at any time cannot write shared state/catalog.
echo ""
echo ">>> Creating per-site MinIO users (the DR fence identities)"
MC admin user add    local "$MINIO_USER_PRIMARY"   "$MINIO_PW_PRIMARY"   >/dev/null 2>&1 || true
MC admin user add    local "$MINIO_USER_SECONDARY" "$MINIO_PW_SECONDARY" >/dev/null 2>&1 || true
MC admin policy attach local readwrite --user "$MINIO_USER_PRIMARY"   >/dev/null 2>&1 || true
MC admin policy attach local readwrite --user "$MINIO_USER_SECONDARY" >/dev/null 2>&1 || true
echo "   MinIO users: $MINIO_USER_PRIMARY, $MINIO_USER_SECONDARY (policy: readwrite)"

echo ">>> Asserting per-site Postgres roles on the shared '$CMF_DB_NAME' catalog"
# Idempotent: the init mount created these on a fresh volume; re-assert from
# versions.env so re-runs (and non-fresh volumes) stay correct. 'cmf' is the DB
# owner; each role logs in but SET role TO cmf so all objects are owned by 'cmf'.
docker exec -i postgres psql -v ON_ERROR_STOP=0 -U "$CMF_DB_USER" -d "$CMF_DB_NAME" >/dev/null 2>&1 <<SQL || true
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='${CMF_DB_USER_PRIMARY}')   THEN CREATE ROLE ${CMF_DB_USER_PRIMARY}   LOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='${CMF_DB_USER_SECONDARY}') THEN CREATE ROLE ${CMF_DB_USER_SECONDARY} LOGIN; END IF;
END \$\$;
ALTER ROLE ${CMF_DB_USER_PRIMARY}   LOGIN PASSWORD '${CMF_DB_PW_PRIMARY}';
ALTER ROLE ${CMF_DB_USER_SECONDARY} LOGIN PASSWORD '${CMF_DB_PW_SECONDARY}';
GRANT ${CMF_DB_USER} TO ${CMF_DB_USER_PRIMARY}, ${CMF_DB_USER_SECONDARY};
ALTER ROLE ${CMF_DB_USER_PRIMARY}   IN DATABASE ${CMF_DB_NAME} SET role TO ${CMF_DB_USER};
ALTER ROLE ${CMF_DB_USER_SECONDARY} IN DATABASE ${CMF_DB_NAME} SET role TO ${CMF_DB_USER};
SQL
echo "   Postgres roles: $CMF_DB_USER_PRIMARY, $CMF_DB_USER_SECONDARY (members of owner '$CMF_DB_USER')"

# What was deployed
echo ""
echo ">>> What was deployed"
echo "   - MinIO object store (container 'minio')  → S3 API ${MINIO_S3_ENDPOINT}"
echo "   - Bucket 'flink/'  (Flink writes checkpoints/ and savepoints/ here)"
echo "   - Postgres (container 'postgres')  → JDBC host.docker.internal:${POSTGRES_PORT}, database '${CMF_DB_NAME}'"

echo ""
echo "Shared services ready.  Next stage → scripts/deploy-primary.sh"

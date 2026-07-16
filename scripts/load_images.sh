#!/usr/bin/env bash
#
# load_images.sh — pre-pull the CP Flink DR demo's container images and side-load
# the in-cluster ones into BOTH kind clusters. Purpose: make scripts/deploy-*.sh
# start faster and keep the demo working on weak or missing wifi.
#
# The image list lives in scripts/images.txt (one image per line; blank lines and
# '#' comments are ignored). Images listed AFTER the "#@host-only" marker are cached
# in the local Docker engine only — they run as docker-compose services (MinIO,
# Postgres) or are the kind node image, so they are NOT loaded into the clusters.
#
# Tarballs are cached under docker-images/ (git-ignored) so a later run works offline.
#
# Recommended flow:
#   1) scripts/load_images.sh download   # any time; fills the local cache + tars
#   2) create the clusters               # deploy-primary.sh / deploy-secondary.sh do this
#   3) scripts/load_images.sh load       # side-loads into whichever clusters exist
# Or just run 'all' once at least one cluster is up.
#
# Usage: scripts/load_images.sh [download|load|all|delete]
#        (no argument → interactive menu)

set -uo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../versions.env
source "${REPO_DIR}/versions.env"

IMAGE_FILE="${REPO_DIR}/scripts/images.txt"
IMAGE_DIR="${REPO_DIR}/docker-images"
HOST_MARKER='#@host-only'
CLUSTERS=("$PRIMARY_CLUSTER" "$SECONDARY_CLUSTER")

[[ -f "$IMAGE_FILE" ]] || { echo "[ERROR] image list not found: $IMAGE_FILE" >&2; exit 1; }

# --- Parse images.txt into the two lists --------------------------------------
KIND_IMAGES=()   # loaded into every kind cluster (they run as pods)
HOST_IMAGES=()   # cached in local Docker only (docker-compose services + node image)
_host_section=false
while IFS= read -r line || [[ -n "$line" ]]; do
  line="${line%$'\r'}"                        # tolerate CRLF line endings
  line="${line#"${line%%[![:space:]]*}"}"     # ltrim
  line="${line%"${line##*[![:space:]]}"}"     # rtrim
  [[ -z "$line" ]] && continue
  if [[ "$line" == "$HOST_MARKER"* ]]; then _host_section=true; continue; fi
  [[ "$line" == \#* ]] && continue
  if $_host_section; then HOST_IMAGES+=("$line"); else KIND_IMAGES+=("$line"); fi
done < "$IMAGE_FILE"

# --- Helpers ------------------------------------------------------------------
img_tar() { printf '%s/%s.tar' "$IMAGE_DIR" "$(printf '%s' "$1" | tr '/:' '_')"; }

pull_retry() {
  local image="$1" n
  for n in 1 2 3; do
    docker pull "$image" && return 0
    echo "   [WARN] pull failed for $image (attempt $n/3)" >&2
    sleep 3
  done
  return 1
}

# kind's containerd import is flaky on Docker Desktop (see lib.sh) — retry a few times.
kind_load_archive_retry() {
  local tar="$1" cluster="$2" n
  for n in 1 2 3; do
    kind load image-archive "$tar" --name "$cluster" >/dev/null 2>&1 && return 0
    sleep 3
  done
  return 1
}

cluster_exists() { kind get clusters 2>/dev/null | grep -qx "$1"; }

# --- Actions ------------------------------------------------------------------
download_images() {
  echo "--- Downloading images → ${IMAGE_DIR} ---"
  mkdir -p "$IMAGE_DIR"
  local image tar fails=0
  for image in "${KIND_IMAGES[@]:-}" "${HOST_IMAGES[@]:-}"; do
    [[ -z "$image" ]] && continue
    tar="$(img_tar "$image")"
    echo "→ $image"
    if pull_retry "$image"; then
      if docker save -o "$tar" "$image"; then
        echo "   saved $(basename "$tar")"
      else
        echo "   [ERROR] docker save failed for $image" >&2; fails=$((fails + 1))
      fi
    elif [[ -f "$tar" ]]; then
      echo "   [WARN] pull failed; keeping previously cached $(basename "$tar")"
    else
      echo "   [ERROR] could not pull $image and no cached tar exists" >&2; fails=$((fails + 1))
    fi
  done
  echo "--- Download finished (${fails} error(s)) ---"
  [[ $fails -eq 0 ]]
}

load_images() {
  echo "--- Loading images ---"
  local image tar

  # Host-only images: make sure they are present in the local Docker engine so an
  # offline docker-compose / kind-create can use them (restore from tar if missing).
  for image in "${HOST_IMAGES[@]:-}"; do
    [[ -z "$image" ]] && continue
    docker image inspect "$image" >/dev/null 2>&1 && continue
    tar="$(img_tar "$image")"
    if [[ -f "$tar" ]]; then
      echo "docker load $image"
      docker load -i "$tar" >/dev/null || echo "   [WARN] docker load failed for $image" >&2
    else
      echo "   [WARN] $image is not in Docker and has no cached tar — run 'download' first" >&2
    fi
  done

  # In-cluster images: side-load into every kind cluster that currently exists.
  local cluster loaded=0 problems=0 found=0
  for cluster in "${CLUSTERS[@]}"; do
    if ! cluster_exists "$cluster"; then
      echo "[$cluster] cluster not found — skipping (create it first, then re-run 'load')"
      continue
    fi
    found=$((found + 1))
    echo "[$cluster] loading ${#KIND_IMAGES[@]} images into the node..."
    for image in "${KIND_IMAGES[@]:-}"; do
      [[ -z "$image" ]] && continue
      tar="$(img_tar "$image")"
      if [[ ! -f "$tar" ]]; then
        echo "   [WARN] no cached tar for $image (run 'download') — skipping" >&2
        problems=$((problems + 1)); continue
      fi
      if kind_load_archive_retry "$tar" "$cluster"; then
        echo "   ✔ $image"; loaded=$((loaded + 1))
      else
        echo "   [ERROR] failed to load $image into $cluster" >&2; problems=$((problems + 1))
      fi
    done
  done
  [[ $found -eq 0 ]] && echo "[WARN] no kind clusters exist yet — nothing was side-loaded." >&2
  echo "--- Load finished (loaded=${loaded}, skipped/failed=${problems}) ---"
  [[ $problems -eq 0 ]]
}

delete_images() {
  echo "--- Deleting cached tars and local Docker images ---"
  local image tar
  for image in "${KIND_IMAGES[@]:-}" "${HOST_IMAGES[@]:-}"; do
    [[ -z "$image" ]] && continue
    tar="$(img_tar "$image")"
    [[ -f "$tar" ]] && { echo "rm $(basename "$tar")"; rm -f "$tar"; }
    docker rmi "$image" >/dev/null 2>&1 && echo "removed docker image $image" || true
  done
  rmdir "$IMAGE_DIR" 2>/dev/null || true
  echo "--- Deletion finished ---"
}

run_action() {
  case "${1:-}" in
    download) download_images ;;
    load)     load_images ;;
    all)      download_images && load_images ;;
    delete)   delete_images ;;
    *) echo "Usage: $0 [download|load|all|delete]" >&2; return 1 ;;
  esac
}

# --- Entry point --------------------------------------------------------------
if [[ $# -gt 0 ]]; then
  run_action "$1"; exit $?
fi

echo "CP Flink DR demo — image pre-loader"
echo "  ${#KIND_IMAGES[@]} images → kind clusters (${CLUSTERS[*]}) · ${#HOST_IMAGES[@]} host-only"
echo
echo "  1) Download images  (docker pull + save tars to docker-images/)"
echo "  2) Load images      (side-load into the kind clusters from the tars)"
echo "  3) Download AND load"
echo "  4) Delete cached tars + local images"
echo "  5) Exit"
echo
read -r -p "Option [1-5]: " choice
case "${choice:-}" in
  1) download_images ;;
  2) load_images ;;
  3) download_images && load_images ;;
  4) delete_images ;;
  5) echo "Exiting."; exit 0 ;;
  *) echo "Invalid option. Exiting." >&2; exit 1 ;;
esac
echo "🎉 Done."

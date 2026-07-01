#!/usr/bin/env bash
# Shared helpers for the CP Flink DR demo. Sourced by run_all.sh / failover.sh.
# Every kubectl/helm call is context-aware because there are TWO clusters.

log()  { echo "[dr] $*"; }
err()  { echo "[dr][ERROR] $*" >&2; }

require_cmd() { command -v "$1" >/dev/null 2>&1 || { err "Required command not found: $1"; exit 1; }; }

# Check required CLIs are present and register/refresh the Confluent helm repo.
preflight_tools() {
  for c in "$@"; do require_cmd "$c"; done
  helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
  helm repo update >/dev/null 2>&1
}

# ── Narration helpers ────────────────────────────────────────────────────────
# The staged deploy scripts explain themselves as they run: a banner per stage,
# a "what was deployed" (✓) list, and DR-relevant config (★) with its rationale.
banner()   { echo; printf '═%.0s' {1..76}; echo; echo "  $*"; printf '═%.0s' {1..76}; echo; }
subhead()  { echo; echo "▸ $*"; }
deployed() { echo "   ✓ $*"; }
drcfg()    { echo "   ★ DR-relevant │ $*"; }
because()  { echo "       ↳ why │ $*"; }
info()     { echo "   • $*"; }

# kubectl/helm pinned to a context: kc <ctx> <args...> ; helmc <ctx> <args...>
kc()    { kubectl --context "$1" "${@:2}"; }
helmc() { helm --kube-context "$1" "${@:2}"; }

# Wait until every pod in a namespace is Ready (after at least one appears).
wait_all_ready() {
  local ctx="$1" ns="$2" timeout="${3:-900s}"
  local secs="${timeout%s}"; local start; start=$(date +%s)
  while :; do
    local n; n=$(kc "$ctx" -n "$ns" get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ "${n:-0}" -gt 0 ]] && break
    (( $(date +%s) - start > secs )) && { err "[$ctx] no pods appeared in $ns"; return 1; }
    sleep 3
  done
  kc "$ctx" -n "$ns" wait --for=condition=Ready pod --all --timeout="$timeout" || {
    err "[$ctx] pods not Ready in $ns"; kc "$ctx" -n "$ns" get pods; return 1; }
}

# Wait for a named Deployment rollout.
wait_rollout() { kc "$1" -n "$2" rollout status "deployment/$3" --timeout="${4:-300s}"; }

# Wait until a Service endpoint has at least one address.
wait_endpoints() {
  local ctx="$1" ns="$2" name="$3" secs="${4:-180}"; local start; start=$(date +%s)
  while :; do
    local ips; ips=$(kc "$ctx" -n "$ns" get endpoints "$name" -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null)
    [[ -n "$ips" ]] && { log "[$ctx] endpoints $ns/$name ready"; return 0; }
    (( $(date +%s) - start > secs )) && { err "[$ctx] timeout waiting for endpoints $ns/$name"; return 1; }
    sleep 4
  done
}

# kind-shared IP of a control-plane container.
shared_ip() { docker inspect "$1" --format "{{(index .NetworkSettings.Networks \"${SHARED_NETWORK}\").IPAddress}}"; }

# Patch a cluster's CoreDNS so pods resolve BOTH peer container names to their
# kind-shared IPs (required for cross-cluster Cluster/Schema Linking — see
# demo_adaptation.md W6). Idempotent.
patch_coredns() {
  local ctx="$1" pip="$2" sip="$3"
  local cur; cur=$(kc "$ctx" -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}')
  if grep -q "control-plane" <<<"$cur"; then log "[$ctx] CoreDNS already patched"; return 0; fi
  local block="    hosts {
       ${pip} ${PRIMARY_CLUSTER}-control-plane
       ${sip} ${SECONDARY_CLUSTER}-control-plane
       fallthrough
    }"
  local new; new=$(printf '%s\n' "$cur" | sed "/:53 {/a\\
$(printf '%s' "$block" | sed 's/$/\\/')")
  kc "$ctx" -n kube-system create configmap coredns --from-literal=Corefile="$new" \
     --dry-run=client -o yaml | kc "$ctx" -n kube-system apply -f - >/dev/null
  kc "$ctx" -n kube-system rollout restart deployment coredns >/dev/null
  kc "$ctx" -n kube-system rollout status deployment coredns --timeout=120s >/dev/null
  log "[$ctx] CoreDNS patched with peer host entries"
}

# Add a 127.0.0.1 /etc/hosts entry (for host-side CLI access via NodePorts).
ensure_host_entry() {
  local host="$1"
  grep -qE "^[[:space:]]*127\.0\.0\.1[[:space:]]+${host}([[:space:]]|$)" /etc/hosts && return 0
  log "Adding /etc/hosts entry for $host -> 127.0.0.1 (sudo)"
  echo "127.0.0.1    ${host}" | sudo tee -a /etc/hosts >/dev/null \
    || err "Could not edit /etc/hosts; add '127.0.0.1 ${host}' manually."
}

# Create the shared docker network that joins both kind clusters (idempotent).
ensure_shared_network() {
  docker network create "$SHARED_NETWORK" >/dev/null 2>&1 \
    && log "created docker network $SHARED_NETWORK" \
    || log "docker network $SHARED_NETWORK already exists"
}

# Create one kind cluster (if absent) and attach its control-plane to the shared
# network so the peer cluster can reach it (idempotent).
ensure_kind_cluster() {
  local cluster="$1" cfg="$2"
  if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    log "kind cluster '$cluster' already exists"
  else
    kind create cluster --name "$cluster" --image "$KIND_NODE_IMAGE" --config "$cfg"
  fi
  docker network connect "$SHARED_NETWORK" "${cluster}-control-plane" 2>/dev/null \
    || log "${cluster}-control-plane already on $SHARED_NETWORK"
}

# Install the CFK operator + the minimal CP stack (KRaft + Kafka + SR) on a context.
cp_up() {
  local ctx="$1" dir="$2"
  kc "$ctx" create namespace "$CONFLUENT_NS" --dry-run=client -o yaml | kc "$ctx" apply -f - >/dev/null
  helmc "$ctx" upgrade --install operator confluentinc/confluent-for-kubernetes \
    --version "$CFK_OPERATOR_VERSION" --namespace "$CONFLUENT_NS" >/dev/null
  wait_rollout "$ctx" "$CONFLUENT_NS" confluent-operator 300s
  kc "$ctx" apply -f "${REPO_DIR}/${dir}/cp/kafka.yaml"
  wait_all_ready "$ctx" "$CONFLUENT_NS" 900s
}

# Build the shared Flink SQL job image (mvn package + docker build).
build_flink_image() {
  log "Building Flink SQL runner image"
  ( cd "${REPO_DIR}/flink-sql/flink-sql-runner-example" \
      && mvn -q clean package -DskipTests \
      && DOCKER_BUILDKIT=1 docker build . -t flink-sql-runner-example:latest ) || return 1
}

# Load the shared image into one kind cluster, building it first if it is missing.
load_flink_image() {
  local cluster="$1"
  docker image inspect flink-sql-runner-example:latest >/dev/null 2>&1 || build_flink_image
  log "Loading flink-sql-runner-example:latest into kind cluster '$cluster'"
  kind load docker-image flink-sql-runner-example:latest --name "$cluster"
}

# mc against the shared MinIO. The minio/mc image has no shell/grep/awk, so it
# runs mc only; parse the output host-side. Alias comes from the MC_HOST env var.
MC() { docker run --rm --network cp-flink-minio-net \
        -e MC_HOST_local="http://minioadmin:minioadmin@minio:9000" \
        minio/mc:RELEASE.2025-08-13T08-35-41Z "$@"; }

# Sum of end offsets across all partitions of a topic (records present).
# Cap the tool's heap so the extra JVM never OOM-kills the broker pod.
topic_end_offsets() {
  local ctx="$1" topic="$2"
  kc "$ctx" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
    "KAFKA_HEAP_OPTS=-Xmx128m kafka-get-offsets --bootstrap-server localhost:9071 --topic '$topic' --time -1 2>/dev/null | awk -F: '{s+=\$3} END{print s+0}'" 2>/dev/null
}

# Consume Avro records from a topic using a DEDICATED throwaway pod.
# NEVER exec a JVM tool (avro consumer, etc.) inside the schemaregistry/kafka
# pods: a second JVM there exceeds their memory limit and the OOM killer takes
# the pod down. A separate pod has its own memory; LOG_DIR=/tmp avoids the
# read-only-logdir noise.
avro_consume() {
  local ctx="$1" topic="$2" n="${3:-6}"
  kc "$ctx" -n "$CONFLUENT_NS" run "avro-viewer-$$-$RANDOM" --rm -i --restart=Never \
    --image="confluentinc/cp-schema-registry:${CP_IMAGE_TAG}" \
    --env LOG_DIR=/tmp --env KAFKA_HEAP_OPTS=-Xmx256m --command -- \
    kafka-avro-console-consumer \
      --bootstrap-server kafka.confluent.svc.cluster.local:9071 \
      --property schema.registry.url=http://schemaregistry.confluent.svc.cluster.local:8081 \
      --topic "$topic" --from-beginning --max-messages "$n" --timeout-ms 40000 2>/dev/null
}

# Latest schema version JSON for a subject (id + version + schema).
schema_latest() {
  local ctx="$1" subject="$2"
  kc "$ctx" -n "$CONFLUENT_NS" exec schemaregistry-0 -- bash -lc \
    "curl -s localhost:8081/subjects/'$subject'/versions/latest 2>/dev/null" 2>/dev/null
}

# Newest retained checkpoint path in MinIO (s3a://…/chk-N), or empty.
# `mc ls -r local/flink/` yields paths relative to the BUCKET root (they include
# the "checkpoints/" prefix); sort by timestamp so the newest wins across job ids.
latest_checkpoint_s3a() {
  local cp; cp=$(MC ls -r local/flink/ 2>/dev/null | grep 'checkpoints/.*/_metadata' \
      | sort -k1,2 | tail -1 | awk '{print $NF}')
  [[ -n "$cp" ]] && echo "s3a://flink/$(dirname "$cp")"
}

# Deploy Control Center (+ Prometheus + Alertmanager) on a context. Run AFTER the
# Flink stack so C3 detects CMF/Flink at startup (R3).
c3_up() {
  local ctx="$1" dir="$2"
  log "[$ctx] Deploying Control Center next-gen (plaintext)"
  kc "$ctx" apply -f "${REPO_DIR}/${dir}/cp/control-center.yaml"
  wait_all_ready "$ctx" "$CONFLUENT_NS" 900s
}

# Install cert-manager + Flink operator + CMF (plaintext) on a context.
install_flink_stack() {
  local ctx="$1"
  log "[$ctx] Installing cert-manager ${CERT_MANAGER_VERSION}"
  kc "$ctx" apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml" >/dev/null
  wait_endpoints "$ctx" cert-manager cert-manager-webhook 240
  log "[$ctx] Installing Flink Kubernetes Operator ${FLINK_OPERATOR_VERSION}"
  helmc "$ctx" upgrade --install cp-flink-kubernetes-operator confluentinc/flink-kubernetes-operator \
    --version "$FLINK_OPERATOR_VERSION" --namespace "$CONFLUENT_NS" --set watchNamespaces="{${CONFLUENT_NS}}" >/dev/null
  log "[$ctx] Installing Confluent Manager for Apache Flink ${CMF_VERSION} (plaintext, sql.production=false)"
  helmc "$ctx" upgrade --install cmf confluentinc/confluent-manager-for-apache-flink \
    --version "$CMF_VERSION" --namespace "$CONFLUENT_NS" --set cmf.sql.production=false >/dev/null
  wait_all_ready "$ctx" "$CONFLUENT_NS" 600s
}

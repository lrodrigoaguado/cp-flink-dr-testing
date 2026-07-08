#!/usr/bin/env bash

# Wait until every pod in a namespace is Ready (after at least one appears).
wait_all_ready() {
  local ctx="$1"
  local ns="$2"
  local timeout="${3:-900s}"
  local secs="${timeout%s}"
  local start
  start=$(date +%s)

  # First wait for at least one pod to show up, otherwise "wait --all" returns
  # immediately with nothing to wait for.
  while true; do
    local n
    n=$(kubectl --context "$ctx" -n "$ns" get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')
    if [[ "${n:-0}" -gt 0 ]]; then
      break
    fi
    if (( $(date +%s) - start > secs )); then
      echo "[ERROR] [$ctx] no pods appeared in $ns" >&2
      return 1
    fi
    sleep 3
  done

  if ! kubectl --context "$ctx" -n "$ns" wait --for=condition=Ready pod --all --timeout="$timeout"; then
    echo "[ERROR] [$ctx] pods not Ready in $ns" >&2
    kubectl --context "$ctx" -n "$ns" get pods
    return 1
  fi
}

# "kind load docker-image" with retries. It is flaky on Docker Desktop's
# containerd image store (intermittent "server misbehaving"; and it cannot
# import multi-arch registry images). Returns non-zero if all three tries fail.
kind_load_retry() {
  local image="$1"
  local cluster="$2"
  local n
  for n in 1 2 3; do
    if kind load docker-image "$image" --name "$cluster" >/dev/null 2>&1; then
      return 0
    fi
    sleep 3
  done
  return 1
}

# Build the shared Flink SQL job image (mvn package + docker build). Done in a
# subshell so the "cd" does not leak back to the caller.
build_flink_image() {
  echo "Building Flink SQL runner image"
  (
    cd "${REPO_DIR}/flink-sql/flink-sql-runner-example" || exit 1
    mvn -q clean package -DskipTests || exit 1
    DOCKER_BUILDKIT=1 docker build . -t flink-sql-runner-example:latest || exit 1
  ) || return 1
}

# Install cert-manager + Flink operator + CMF on a context. CMF is backed by the
# SHARED external Postgres (the metadata-replication backbone) with secret
# encryption enabled.
#   $1 = context
#   $2 = metadataSync (default true): the primary syncs/deploys apps from the
#        catalog on startup; the secondary is installed with metadataSync=false
#        so it stays inert (avoids install-time split-brain) before it is scaled to 0.
install_flink_stack() {
  local ctx="$1"
  local metadata_sync="${2:-true}"
  local cluster="${1#kind-}"

  echo "[$ctx] Installing cert-manager ${CERT_MANAGER_VERSION}"
  kubectl --context "$ctx" apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml" >/dev/null

  # Wait for the cert-manager webhook to have an endpoint before continuing.
  echo "[$ctx] Waiting for the cert-manager webhook to be reachable..."
  local start ips
  start=$(date +%s)
  while true; do
    ips=$(kubectl --context "$ctx" -n cert-manager get endpoints cert-manager-webhook -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null)
    if [[ -n "$ips" ]]; then
      echo "[$ctx] cert-manager webhook is ready"
      break
    fi
    if (( $(date +%s) - start > 240 )); then
      echo "[ERROR] [$ctx] timeout waiting for the cert-manager webhook endpoint" >&2
      return 1
    fi
    sleep 4
  done

  # Pre-load the operator + CMF images into the kind node (in-cluster pulls are
  # flaky on Docker Desktop). Non-fatal: if the side-load fails the kubelet pulls
  # the correct single-arch image from the registry itself.
  echo "[$ctx] Pre-loading the Flink operator + CMF images"
  local image
  for image in "$FLINK_OPERATOR_IMAGE" "$CMF_IMAGE"; do
    docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image" >/dev/null 2>&1 || true
    if kind_load_retry "$image" "$cluster"; then
      echo "   preloaded $image into '$cluster'"
    else
      echo "   could not side-load $image into '$cluster' (kubelet will pull it from the registry)"
    fi
  done

  echo "[$ctx] Installing the Flink Kubernetes Operator ${FLINK_OPERATOR_VERSION}"
  helm --kube-context "$ctx" upgrade --install cp-flink-kubernetes-operator confluentinc/flink-kubernetes-operator \
    --version "$FLINK_OPERATOR_VERSION" --namespace "$CONFLUENT_NS" --set watchNamespaces="{${CONFLUENT_NS}}" >/dev/null

  # CMF needs two secrets when it is backed by the shared external Postgres:
  #   cmf-db  -> the DB password
  #   cmf-enc -> the AES encryption key. This one MUST be identical in both
  #              clusters and is immutable once set, because both CMFs decrypt
  #              secrets stored in the SHARED database.
  echo "[$ctx] Creating the CMF secrets (cmf-db + cmf-enc)"
  kubectl --context "$ctx" -n "$CONFLUENT_NS" create secret generic cmf-db \
    --from-literal=password="$CMF_DB_PASSWORD" --dry-run=client -o yaml | kubectl --context "$ctx" apply -f - >/dev/null
  kubectl --context "$ctx" -n "$CONFLUENT_NS" create secret generic cmf-enc \
    --from-literal=key="$CMF_ENCRYPTION_KEY" --dry-run=client -o yaml | kubectl --context "$ctx" apply -f - >/dev/null

  echo "[$ctx] Installing CMF ${CMF_VERSION} on shared Postgres (${POSTGRES_JDBC_HOST}:${POSTGRES_PORT}/${CMF_DB_NAME}, metadataSync=${metadata_sync})"
  helm --kube-context "$ctx" upgrade --install cmf confluentinc/confluent-manager-for-apache-flink \
    --version "$CMF_VERSION" --namespace "$CONFLUENT_NS" \
    --set cmf.k8s.metadataSync="$metadata_sync" \
    --set cmf.database.type=jdbc \
    --set cmf.database.jdbc.engine=postgresql \
    --set cmf.database.jdbc.url="$POSTGRES_JDBC_HOST" \
    --set cmf.database.jdbc.port="$POSTGRES_PORT" \
    --set cmf.database.jdbc.database="$CMF_DB_NAME" \
    --set cmf.database.jdbc.user="$CMF_DB_USER" \
    --set cmf.database.jdbc.password.kubernetesSecretName=cmf-db \
    --set cmf.database.jdbc.password.kubernetesSecretProperty=password \
    --set encryption.enabled=true \
    --set encryption.key.kubernetesSecretName=cmf-enc \
    --set encryption.key.kubernetesSecretProperty=key >/dev/null

  wait_all_ready "$ctx" "$CONFLUENT_NS" 600s
}

# Patch a cluster's CoreDNS so pods resolve BOTH peer container names to their
# kind-shared IPs (required for cross-cluster Cluster/Schema Linking). Idempotent.
patch_coredns() {
  local ctx="$1"
  local pip="$2"
  local sip="$3"
  local cur
  cur=$(kubectl --context "$ctx" -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}')
  if grep -q "control-plane" <<<"$cur"; then
    echo "[$ctx] CoreDNS already patched"
    return 0
  fi
  local block="    hosts {
       ${pip} ${PRIMARY_CLUSTER}-control-plane
       ${sip} ${SECONDARY_CLUSTER}-control-plane
       fallthrough
    }"
  local new
  new=$(printf '%s\n' "$cur" | sed "/:53 {/a\\
$(printf '%s' "$block" | sed 's/$/\\/')")
  kubectl --context "$ctx" -n kube-system create configmap coredns --from-literal=Corefile="$new" \
     --dry-run=client -o yaml | kubectl --context "$ctx" -n kube-system apply -f - >/dev/null
  kubectl --context "$ctx" -n kube-system rollout restart deployment coredns >/dev/null
  kubectl --context "$ctx" -n kube-system rollout status deployment coredns --timeout=120s >/dev/null
  echo "[$ctx] CoreDNS patched with peer host entries"
}

# Run the minio "mc" client against the shared MinIO. The minio/mc image has no
# shell/grep/awk, so it runs mc only; parse the output on the host. The alias
# "local" comes from the MC_HOST_local env var.
MC() {
  docker run --rm --network cp-flink-services-net \
    -e MC_HOST_local="http://minioadmin:minioadmin@minio:9000" \
    minio/mc:RELEASE.2025-08-13T08-35-41Z "$@"
}

# Sum of end offsets across all partitions of a topic (records present).
# Cap the tool's heap so the extra JVM never OOM-kills the broker pod.
topic_end_offsets() {
  local ctx="$1"
  local topic="$2"
  kubectl --context "$ctx" -n "$CONFLUENT_NS" exec kafka-0 -c kafka -- bash -lc \
    "KAFKA_HEAP_OPTS=-Xmx128m kafka-get-offsets --bootstrap-server localhost:9071 --topic '$topic' --time -1 2>/dev/null | awk -F: '{s+=\$3} END{print s+0}'" 2>/dev/null
}

# Latest schema version JSON for a subject (id + version + schema).
schema_latest() {
  local ctx="$1"
  local subject="$2"
  kubectl --context "$ctx" -n "$CONFLUENT_NS" exec schemaregistry-0 -- bash -lc \
    "curl -s localhost:8081/subjects/'$subject'/versions/latest 2>/dev/null" 2>/dev/null
}

# Latest COMPLETED savepoint path for a job, read from the SHARED CMF catalog
# (Postgres). This is the load-bearing role of the shared metadata DB at failover:
# the secondary reads each job's recovery point from the SAME catalog the (now-dead)
# primary wrote to -- no cross-cluster copy, because they share one database.
latest_savepoint_path() {
  local resource="$1"
  docker exec postgres psql -U "$CMF_DB_USER" -d "$CMF_DB_NAME" -tAc \
    "select path from savepoint where resource_name='$resource' and state='COMPLETED' \
       and path is not null and path <> '' order by creation_time desc limit 1;" 2>/dev/null \
    | tr -d '[:space:]'
}

# Consume Avro records from a topic using a DEDICATED throwaway pod.
# NEVER exec a JVM tool (avro consumer, etc.) inside the schemaregistry/kafka
# pods: a second JVM there exceeds their memory limit and the OOM killer takes
# the pod down. A separate pod has its own memory; LOG_DIR=/tmp avoids the
# read-only-logdir noise.
avro_consume() {
  local ctx="$1"
  local topic="$2"
  local n="${3:-6}"
  kubectl --context "$ctx" -n "$CONFLUENT_NS" run "avro-viewer-$$-$RANDOM" --rm -i --restart=Never \
    --image="confluentinc/cp-schema-registry:${CP_IMAGE_TAG}" \
    --env LOG_DIR=/tmp --env KAFKA_HEAP_OPTS=-Xmx256m --command -- \
    kafka-avro-console-consumer \
      --bootstrap-server kafka.confluent.svc.cluster.local:9071 \
      --formatter-property schema.registry.url=http://schemaregistry.confluent.svc.cluster.local:8081 \
      --topic "$topic" --from-beginning --max-messages "$n" --timeout-ms 40000 2>/dev/null
}

# One "userid=<id> field=<value> ..." line PER USER (deduped, latest value wins)
# from a compacted, per-user upsert topic (event-aggregates) -- used by the
# failover drill to compare the job's output before and after the outage.
# Reuses avro_consume and reshapes its Avro-as-JSON output with jq.
#
# Two console-consumer quirks handled here:
#  - a nullable Avro field prints as a union object {"long": N} instead of a bare
#    N; unwrap it to its single value.
#  - drop any line that is not a JSON object before it reaches jq (a stray CLI
#    banner on stdout would otherwise abort the whole jq parse).
# We sample 50 messages (not a handful) because the demo's userid keyspace is only
# 10 values (user-0..user-9); deduping to the LATEST row per user and sorting by
# userid is what makes the before/after comparison stable and complete.
sample_upsert_rows() {
  local ctx="$1"
  local topic="$2"
  shift 2
  local filter='"userid=" + .userid'
  local f
  for f in "$@"; do
    filter="${filter} + \" ${f}=\" + ((.${f} | if type == \"object\" then (to_entries[0].value) else . end) | tostring)"
  done
  avro_consume "$ctx" "$topic" 50 \
    | grep -E '^\{.*\}$' \
    | jq -r "$filter" 2>/dev/null \
    | awk '{ uid=$1; sub(/^userid=/,"",uid); latest[uid]=$0 } END { for (u in latest) print latest[u] }' \
    | sort
}

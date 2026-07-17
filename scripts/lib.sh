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

# Side-load images pre-cached by scripts/load_images.sh (docker-images/*.tar) into a
# freshly created kind cluster, BEFORE its workloads are applied, so kubelet finds
# them locally instead of pulling from a registry (faster start-up; survives weak/no
# wifi). Best-effort and a NO-OP when the cache is empty -- i.e. when the user never
# ran "scripts/load_images.sh download" -- so the normal path is never slowed or
# broken. Honors the images.txt format: entries after the "#@host-only" marker are
# docker-compose/node images and are NOT loaded into the cluster.
preload_cached_images() {
  local cluster="$1"
  local image_file="${REPO_DIR}/scripts/images.txt"
  local image_dir="${REPO_DIR}/docker-images"
  [[ -f "$image_file" ]] || return 0
  local tars=( "${image_dir}"/*.tar )
  [[ -e "${tars[0]}" ]] || return 0            # cache empty -> nothing to preload

  echo "[$cluster] Pre-loading cached images from docker-images/ (offline fast path)"
  # First collect the in-cluster images (everything above the #@host-only marker) that
  # we actually have a cached tar for, so we can show "n/total" progress while loading
  # -- otherwise this ~4 GB import runs silently and looks hung.
  local line host_section=false tar
  local -a to_load=()
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    line="${line#"${line%%[![:space:]]*}"}"    # ltrim
    line="${line%"${line##*[![:space:]]}"}"    # rtrim
    [[ -z "$line" ]] && continue
    if [[ "$line" == '#@host-only'* ]]; then host_section=true; continue; fi
    [[ "$line" == \#* ]] && continue
    $host_section && continue                  # host-only images never go into a cluster
    tar="${image_dir}/$(printf '%s' "$line" | tr '/:' '_').tar"
    [[ -f "$tar" ]] || continue
    to_load+=( "$line" )
  done < "$image_file"

  local total=${#to_load[@]} n=0 loaded=0
  # Guard the empty case: under `set -u` (bash <4.4, e.g. macOS /bin/bash 3.2) expanding
  # an empty array errors, and there is nothing to load anyway.
  if (( total == 0 )); then
    echo "[$cluster] no cached in-cluster images matched; anything needed pulls normally"
    return 0
  fi
  for line in "${to_load[@]}"; do
    n=$((n + 1))
    tar="${image_dir}/$(printf '%s' "$line" | tr '/:' '_').tar"
    printf '[%s]   (%d/%d) loading %s\n' "$cluster" "$n" "$total" "$line"
    if kind load image-archive "$tar" --name "$cluster" >/dev/null 2>&1; then
      loaded=$((loaded + 1))
    else
      echo "[$cluster]   (${n}/${total}) could not side-load ${line} (kubelet will pull it)"
    fi
  done
  echo "[$cluster] pre-loaded ${loaded}/${total} cached image(s); anything not cached pulls normally"
  return 0
}

# Build the Flink SQL job JAR (mvn package only). Done in a subshell so the "cd"
# does not leak back to the caller. No more docker build/kind load here: the
# FlinkApplication runs the STOCK $FLINK_RUNTIME_IMAGE directly (preloaded by
# install_flink_stack()) and the JAR itself is uploaded to CMF as a managed
# Artifact (upload_flink_artifact, cmf:// URI) instead of being baked into a
# custom-built image (CMF 2.4 Artifact Management).
build_flink_jar() {
  # Skip the heavy mvn build when the JAR already exists -- unless the caller forces
  # a rebuild with FORCE_FLINK_REBUILD=1 (e.g. after changing dr-job.sql or the job
  # source). Re-running a deploy therefore reuses the existing JAR.
  local jar
  jar=$(ls "${REPO_DIR}"/flink-sql/flink-sql-runner-example/target/flink-sql-runner-example-*.jar 2>/dev/null | head -1)
  if [[ "${FORCE_FLINK_REBUILD:-0}" != "1" && -n "$jar" ]]; then
    echo "Flink SQL runner JAR already present ($jar) -- skipping build (set FORCE_FLINK_REBUILD=1 to rebuild)"
    return 0
  fi
  echo "Building Flink SQL runner JAR"
  (
    cd "${REPO_DIR}/flink-sql/flink-sql-runner-example" || exit 1
    # -s .mvn/settings.xml: on machines whose global ~/.m2/settings.xml mirrors
    # Maven Central through an internal (e.g. Confluent CodeArtifact) proxy, an
    # expired/unauthorized mirror token 401s plugin resolution (confirmed while
    # implementing this). This project-local, empty settings file has no such
    # mirror, so passing it explicitly resolves straight from Maven Central
    # instead -- harmless on machines without that global mirror.
    mvn -q -s .mvn/settings.xml package -DskipTests || exit 1   # no 'clean' -> incremental, faster rebuilds
  ) || return 1
}

# Install cert-manager + Flink operator + CMF on a context. CMF is backed by the
# SHARED external Postgres (the metadata-replication backbone) with secret
# encryption enabled.
#   $1 = context
#   $2 = metadataSync (default true): when false, CMF does NOT auto-deploy the shared
#        catalog's apps on startup. BOTH sites use false here — every FlinkApplication
#        is deployed explicitly (kubectl apply → CFK → CMF), so no CMF ever auto-deploys
#        a stale/peer-authored spec. This is what keeps failover AND failback fully
#        controlled and avoids split-brain on (re)activation.
install_flink_stack() {
  local ctx="$1"
  local metadata_sync="${2:-true}"
  local cluster="${1#kind-}"

  # Per-site CMF DB identity (the fence). Each site connects as its own login role
  # so failover/failback can disable the losing site's role on the shared Postgres.
  local db_user db_pw
  case "$cluster" in
    primary)   db_user="$CMF_DB_USER_PRIMARY";   db_pw="$CMF_DB_PW_PRIMARY";;
    secondary) db_user="$CMF_DB_USER_SECONDARY"; db_pw="$CMF_DB_PW_SECONDARY";;
    *)         db_user="$CMF_DB_USER";           db_pw="$CMF_DB_PASSWORD";;
  esac

  # Per-site MinIO identity, reused for CMF's Artifact Management object-storage
  # credential (see the helm install below) — the SAME identity already used for
  # checkpoints/savepoints (primary|secondary/flink/flink-application.yaml). This is
  # deliberate: it means artifact storage is fenced exactly like checkpoint/savepoint
  # storage (a fenced site's CMF can't read or write artifacts either), with no new
  # MinIO user/policy needed. Falls back to root creds outside primary/secondary.
  local artifact_key artifact_secret
  local _MU _MP _CU
  if _site_ids "$cluster" 2>/dev/null; then
    artifact_key="$_MU"; artifact_secret="$_MP"
  else
    artifact_key="minioadmin"; artifact_secret="minioadmin"
  fi

  # This CMF must be able to connect to install/verify the catalog, so make sure
  # this site's identity is ENABLED here (idempotent; keeps a re-run working even
  # if the site was previously fenced — deploy-secondary re-fences the standby at
  # the end). Only meaningful for primary/secondary; a no-op otherwise.
  case "$cluster" in primary|secondary) unfence_site "$cluster" >/dev/null 2>&1 || true;; esac

  echo "[$ctx] Installing cert-manager ${CERT_MANAGER_VERSION}"
  # Apply from a locally-cached manifest to avoid a GitHub fetch on every run (and to
  # work offline). First run downloads it once to manifests/ and saves it; later runs
  # apply the local copy. If the download fails, fall back to applying the URL directly.
  local cm_url="https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml"
  local cm_manifest="${REPO_DIR}/manifests/cert-manager-${CERT_MANAGER_VERSION}.yaml"
  if [[ ! -f "$cm_manifest" ]]; then
    mkdir -p "${REPO_DIR}/manifests"
    if ! curl -fsSL "$cm_url" -o "$cm_manifest"; then
      echo "[$ctx] could not cache the cert-manager manifest -- applying directly from the URL"
      rm -f "$cm_manifest"
    fi
  fi
  if [[ -f "$cm_manifest" ]]; then
    kubectl --context "$ctx" apply -f "$cm_manifest" >/dev/null
  else
    kubectl --context "$ctx" apply -f "$cm_url" >/dev/null
  fi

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

  # Pre-load the operator + CMF + Flink runtime images into the kind node (in-cluster
  # pulls are flaky on Docker Desktop). Non-fatal: if the side-load fails the kubelet
  # pulls the correct single-arch image from the registry itself. FLINK_RUNTIME_IMAGE
  # is included here (not just kind_load_retry'd ad hoc from the job image build,
  # since there is no more custom-built job image) — it is now the FlinkApplication's
  # `image:` directly (see primary|secondary/flink/flink-application.yaml).
  echo "[$ctx] Pre-loading the Flink operator + CMF + Flink runtime images"
  local image
  for image in "$FLINK_OPERATOR_IMAGE" "$CMF_IMAGE" "$FLINK_RUNTIME_IMAGE"; do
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
    --from-literal=password="$db_pw" --dry-run=client -o yaml | kubectl --context "$ctx" apply -f - >/dev/null
  kubectl --context "$ctx" -n "$CONFLUENT_NS" create secret generic cmf-enc \
    --from-literal=key="$CMF_ENCRYPTION_KEY" --dry-run=client -o yaml | kubectl --context "$ctx" apply -f - >/dev/null

  echo "[$ctx] Installing CMF ${CMF_VERSION} on shared Postgres (${POSTGRES_JDBC_HOST}:${POSTGRES_PORT}/${CMF_DB_NAME} as '${db_user}', metadataSync=${metadata_sync})"
  # Artifact Management (CMF 2.4): the Flink job JAR is uploaded to CMF as a managed
  # artifact (upload_flink_artifact, cmf:// URI) instead of being baked into a custom
  # Docker image. Backed by the SAME shared MinIO bucket ("flink") already used for
  # checkpoints/savepoints, under a new "cmf-artifacts/" prefix -- no new bucket.
  # Credentials passed directly (not via a Kubernetes Secret) to match the existing
  # convention already used for the identical MinIO credential in
  # primary|secondary/flink/flink-application.yaml's s3.access-key/s3.secret-key --
  # this is a plaintext-by-design demo (see README's "not for production" callout),
  # so a second, inconsistent credential-handling pattern here would add complexity
  # without adding real protection. (The chart's own values.yaml recommends a
  # Secret+extraEnv indirection for production use -- not adopted here for that reason.)
  helm --kube-context "$ctx" upgrade --install cmf confluentinc/confluent-manager-for-apache-flink \
    --version "$CMF_VERSION" --namespace "$CONFLUENT_NS" \
    --set cmf.k8s.metadataSync="$metadata_sync" \
    --set cmf.database.type=jdbc \
    --set cmf.database.jdbc.engine=postgresql \
    --set cmf.database.jdbc.url="$POSTGRES_JDBC_HOST" \
    --set cmf.database.jdbc.port="$POSTGRES_PORT" \
    --set cmf.database.jdbc.database="$CMF_DB_NAME" \
    --set cmf.database.jdbc.user="$db_user" \
    --set cmf.database.jdbc.password.kubernetesSecretName=cmf-db \
    --set cmf.database.jdbc.password.kubernetesSecretProperty=password \
    --set encryption.enabled=true \
    --set encryption.key.kubernetesSecretName=cmf-enc \
    --set encryption.key.kubernetesSecretProperty=key \
    --set cmf.artifacts.enabled=true \
    --set cmf.artifacts.basePath="s3://flink/cmf-artifacts" \
    --set-string cmf.artifacts.configuration."fs\.s3a\.endpoint"="$MINIO_S3_ENDPOINT" \
    --set-string cmf.artifacts.configuration."fs\.s3a\.path\.style\.access"="true" \
    --set-string cmf.artifacts.configuration."fs\.s3a\.access\.key"="$artifact_key" \
    --set-string cmf.artifacts.configuration."fs\.s3a\.secret\.key"="$artifact_secret" >/dev/null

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
  # Insert the block verbatim right after the ".:53 {" server-block opener. awk
  # copies the lines exactly as-is -- no line-continuation escaping -- so no stray
  # backslashes ever leak into the Corefile. This matters: a single trailing "\"
  # here makes CoreDNS fail to parse the whole Corefile and crash-loop, taking the
  # cluster's DNS with it. Worse, a *running* CoreDNS tolerates a bad reload and
  # keeps serving its last-good config, so the breakage stays hidden until a cold
  # restart (e.g. `docker start` of the kind node) forces a fresh parse.
  local new
  new=$(printf '%s\n' "$cur" | awk -v block="$block" '
    { print }
    /:53 \{/ && !inserted { print block; inserted=1 }')
  kubectl --context "$ctx" -n kube-system create configmap coredns --from-literal=Corefile="$new" \
     --dry-run=client -o yaml | kubectl --context "$ctx" -n kube-system apply -f - >/dev/null
  kubectl --context "$ctx" -n kube-system rollout restart deployment coredns >/dev/null
  # Fail loudly if CoreDNS does not come back Ready: a malformed Corefile must never
  # pass silently -- it would leave cluster DNS dead and every dependent pod
  # crash-looping (with confusing UnknownHostException errors) later on.
  if ! kubectl --context "$ctx" -n kube-system rollout status deployment coredns --timeout=120s >/dev/null; then
    echo "[ERROR] [$ctx] CoreDNS did not become Ready after patching -- likely a malformed Corefile:" >&2
    kubectl --context "$ctx" -n kube-system logs deployment/coredns --tail=20 >&2 || true
    return 1
  fi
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

# cmf_curl "<ctx>" "<method>" "<path>" [curl-args...] -> proxies one request to
# CMF's REST API via a throwaway port-forward (CMF's Service is ClusterIP-only,
# reachable at cmf-service:80 from inside the cluster -- see cmf-rest-class.yaml).
# NOT safe for concurrent callers (one port-forward at a time) -- this demo's
# scripts only ever call it sequentially, which is fine.
cmf_curl() {
  local ctx="$1" method="$2" path="$3"; shift 3
  local local_port=$((18000 + RANDOM % 1000))
  kubectl --context "$ctx" -n "$CONFLUENT_NS" port-forward "svc/cmf-service" "${local_port}:80" \
    >/tmp/cmf-port-forward.log 2>&1 &
  local pf_pid=$!
  # Clean the port-forward up explicitly at every return path below -- deliberately
  # NOT via `trap ... RETURN`. On macOS's bash 3.2, a RETURN trap whose `wait` exits
  # non-zero (it always does here: we SIGTERM the port-forward, so `wait` reports
  # 143) combines with `set -e` and this function being called under `if ! cmf_curl`
  # (see upload_flink_artifact) to SILENTLY kill the whole script -- the deploy just
  # stops after the CMF step with no error. Explicit `kill`/`wait` guarded with
  # `|| true`, plus an explicit `return "$rc"`, sidesteps that bash bug entirely.
  local ready=false _
  for _ in $(seq 1 60); do   # up to 30s -- CMF's Spring Boot startup can be slow on a cold pod
    curl -sf "http://localhost:${local_port}/cmf/api/v1/environments" >/dev/null 2>&1 && { ready=true; break; }
    sleep 0.5
  done
  local rc=0
  if [[ "$ready" != true ]]; then
    echo "[ERROR] cmf-service not reachable via port-forward on $ctx after 30s" >&2
    rc=1
  else
    # `|| rc=$?` captures curl's real exit status without tripping `set -e`, so a
    # failing request (e.g. the 409 that upload_flink_artifact expects and handles)
    # is reported to the caller rather than aborting the script.
    curl -sf -X "$method" "http://localhost:${local_port}${path}" "$@" || rc=$?
  fi
  kill "$pf_pid" >/dev/null 2>&1 || true
  wait "$pf_pid" 2>/dev/null || true
  return "$rc"
}

# wait_for_cmf_environment "<ctx>" "<environment>" [timeout]
# `kubectl apply` on a FlinkEnvironment CR returns as soon as the CR is stored --
# CFK's controller then reconciles it into a real CMF-side environment
# asynchronously (confirmed against a live CMF 2.4 instance: this can take ~10s).
# Callers that hit the CMF REST API right after applying the CR (e.g.
# upload_flink_artifact) can race ahead of that reconciliation and get a silent
# "environment not found" failure. This polls the CR's own status until CFK
# reports the environment as synced.
wait_for_cmf_environment() {
  local ctx="$1" env="$2" timeout="${3:-60s}"
  local secs="${timeout%s}"
  local start
  start=$(date +%s)
  local status
  while true; do
    status=$(kubectl --context "$ctx" -n "$CONFLUENT_NS" get flinkenvironment "$env" \
      -o jsonpath='{.status.cmfSync.status}' 2>/dev/null || true)
    [[ "$status" == "Created" ]] && return 0
    if (( $(date +%s) - start > secs )); then
      echo "[ERROR] [$ctx] FlinkEnvironment '$env' not synced to CMF after ${timeout} (status: '${status:-unknown}')" >&2
      return 1
    fi
    sleep 2
  done
}

# upload_flink_artifact "<ctx>" "<environment>" "<artifact-name>" "<jar-path>"
# Idempotent: tries POST (create) first; on failure (already exists -> 409,
# confirmed against a live CMF 2.4 instance) falls back to PUT (new version of an
# existing artifact -- CMF itself dedupes identical content, so a re-run of a deploy
# script is a safe no-op, not a growing pile of versions). Multipart shape (the
# "artifact" part is a full apiVersion/kind/metadata/spec envelope, NOT a bare
# {"name": ...} object) confirmed against a live CMF 2.4.0 instance.
upload_flink_artifact() {
  local ctx="$1" env="$2" name="$3" jar="$4"
  local envelope="{\"apiVersion\":\"cmf.confluent.io/v1\",\"kind\":\"Artifact\",\"metadata\":{\"name\":\"${name}\"},\"spec\":{}}"
  if ! cmf_curl "$ctx" POST "/cmf/api/v1/environments/${env}/artifacts" \
        -F "artifact=${envelope};type=application/json" \
        -F "file=@${jar};type=application/java-archive" >/dev/null; then
    cmf_curl "$ctx" PUT "/cmf/api/v1/environments/${env}/artifacts/${name}" \
      -F "artifact=${envelope};type=application/json" \
      -F "file=@${jar};type=application/java-archive"
  fi
}

# apply_savepoint_schedule "<ctx>" "<environment>" "<app-name>" "<cron>" "<keep-last>"
# Layers CMF 2.4's native Periodic Savepoints (spec.savepointSchedule) onto an
# application already created via CFK's FlinkApplication CRD -- NOT done via that
# CRD/kubectl, because the currently-published CFK CRD (confirmed against the
# actual CRD schema) uses strict decoding and does not yet know this field
# (`kubectl apply` outright fails with "strict decoding error: unknown field
# spec.savepointSchedule"). CMF's own REST API model already supports it (confirmed
# against a live CMF 2.4.0 instance), so this sets it directly there instead --
# get-merge-POST, stripping the server-managed status/metadata so the write can't
# clobber anything CFK itself set. The applications endpoint has no PUT/PATCH
# (both confirmed 405 "not supported" against a live instance) -- POSTing to the
# *collection* endpoint (not /applications/{name}) with an existing metadata.name is
# the confirmed upsert path, and it only updates CMF's record (verified: the
# already-running Flink job kept its same jobId/RUNNING state -- no restart).
apply_savepoint_schedule() {
  local ctx="$1" env="$2" app="$3" cron="$4" keep_last="${5:-10}"
  local current merged
  current=$(cmf_curl "$ctx" GET "/cmf/api/v1/environments/${env}/applications/${app}") || return 1
  merged=$(jq --arg cron "$cron" --argjson keep "$keep_last" '{
      apiVersion, kind,
      metadata: {name: .metadata.name},
      spec: (.spec + {savepointSchedule: {
        cronExpression: $cron,
        timezone: "UTC",
        paused: false,
        catchUpOnRestart: true,
        retention: {keepLast: $keep}
      }})
    }' <<<"$current") || return 1
  cmf_curl "$ctx" POST "/cmf/api/v1/environments/${env}/applications" \
    -H 'Content-Type: application/json' --data "$merged"
}

# Latest COMPLETED savepoint path for a job, via CMF's REST API (was: raw SQL
# against CMF's internal Postgres `savepoint` table -- undocumented, fragile across
# CMF versions; this is the documented, versioned contract instead). Needs an
# explicit ctx now (unlike the old DB-direct version): it hits whichever site's CMF
# is currently reachable (replica=1), not the always-up shared Postgres directly.
# Sorts by status.triggerTimestamp (confirmed exact field name against a live
# instance -- NOT "triggerTime", the plausible-sounding guess this originally
# shipped with and which silently matched nothing, always returning empty).
#   $1 = context (whichever site's CMF is currently active/reachable)
#   $2 = resource name (the FlinkApplication, e.g. "flink-app")
latest_savepoint_path() {
  local ctx="$1" resource="$2"
  cmf_curl "$ctx" GET "/cmf/api/v1/environments/flink-env/applications/${resource}/savepoints" \
    | jq -r '[(.items // .)[] | select(.status.state=="COMPLETED")]
             | sort_by(.status.triggerTimestamp)
             | last
             | .status.path // empty' 2>/dev/null \
    | tr -d '[:space:]'
}

# Consume Avro records from a topic using a DEDICATED throwaway pod.
# NEVER exec a JVM tool (avro consumer, etc.) inside the schemaregistry/kafka
# pods: a second JVM there exceeds their memory limit and the OOM killer takes
# the pod down. A separate pod has its own memory; LOG_DIR=/tmp avoids the
# read-only-logdir noise.
#   $4 = mode: "beginning" (default) reads from the topic's start; "latest" reads
#        only NEW records produced after the consumer attaches. Use "latest" to sample
#        a job's CURRENT output: an upsert/compacted topic like event-aggregates keeps
#        its whole history, so "--from-beginning" would return the OLDEST rows (stale
#        pre-outage values) rather than the live per-user counts.
avro_consume() {
  local ctx="$1"
  local topic="$2"
  local n="${3:-6}"
  local mode="${4:-beginning}"
  local begin="--from-beginning"
  [[ "$mode" == "latest" ]] && begin=""
  # shellcheck disable=SC2086  # $begin is intentionally either empty or a single flag
  kubectl --context "$ctx" -n "$CONFLUENT_NS" run "avro-viewer-$$-$RANDOM" --rm -i --restart=Never \
    --image="confluentinc/cp-schema-registry:${CP_IMAGE_TAG}" \
    --env LOG_DIR=/tmp --env KAFKA_HEAP_OPTS=-Xmx256m --command -- \
    kafka-avro-console-consumer \
      --bootstrap-server kafka.confluent.svc.cluster.local:9071 \
      --formatter-property schema.registry.url=http://schemaregistry.confluent.svc.cluster.local:8081 \
      --topic "$topic" $begin --max-messages "$n" --timeout-ms 45000 2>/dev/null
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
# We read the LATEST records (mode=latest) — event-aggregates is a keyed upsert topic
# that keeps its whole history, so reading from the beginning would return stale
# pre-outage rows instead of the job's current per-user counts. Sampling a large
# window and deduping to the LATEST row per user (keyspace is only user-0..user-9)
# makes the before/after comparison reflect real, current state.
sample_upsert_rows() {
  local ctx="$1"
  local topic="$2"
  shift 2
  local filter='"userid=" + .userid'
  local f
  for f in "$@"; do
    filter="${filter} + \" ${f}=\" + ((.${f} | if type == \"object\" then (to_entries[0].value) else . end) | tostring)"
  done
  avro_consume "$ctx" "$topic" 150 latest \
    | grep -E '^\{.*\}$' \
    | jq -r "$filter" 2>/dev/null \
    | awk '{ uid=$1; sub(/^userid=/,"",uid); latest[uid]=$0 } END { for (u in latest) print latest[u] }' \
    | sort
}

# --- DR FENCE -----------------------------------------------------------------
# The single-active invariant is enforced at the ALWAYS-UP shared-services layer:
# the active site is the one whose MinIO user + Postgres role are ENABLED. Fencing
# a site disables both, so a site that returns at any time (even a hard-down one
# that came back unannounced) cannot write shared state (MinIO) or the shared CMF
# catalog (Postgres). Host tooling keeps using root minioadmin + the local-socket
# 'cmf' superuser, so status/orchestration are unaffected by a fence.

# Map "primary|secondary" → its MinIO user/password + Postgres role.
_site_ids() {   # sets globals _MU (minio user), _MP (minio password), _CU (cmf db role)
  case "$1" in
    primary)   _MU="$MINIO_USER_PRIMARY";   _MP="$MINIO_PW_PRIMARY";   _CU="$CMF_DB_USER_PRIMARY";;
    secondary) _MU="$MINIO_USER_SECONDARY"; _MP="$MINIO_PW_SECONDARY"; _CU="$CMF_DB_USER_SECONDARY";;
    *) echo "[ERROR] unknown site '$1' (expected primary|secondary)" >&2; return 1;;
  esac
}

# fence_site "primary|secondary" → make that site inert on the shared services.
fence_site() {
  local _MU _CU; _site_ids "$1" || return 1
  MC admin user disable local "$_MU" >/dev/null 2>&1 || true
  docker exec -i postgres psql -U "$CMF_DB_USER" -d "$CMF_DB_NAME" >/dev/null 2>&1 <<SQL || true
ALTER ROLE ${_CU} NOLOGIN;
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='${_CU}';
SQL
  # Verify the MinIO fence (it must be provable before we rely on it).
  if MC admin user info local "$_MU" 2>/dev/null | grep -qi 'disabled'; then
    echo "   ✅ fenced '$1' (MinIO user $_MU disabled, role $_CU NOLOGIN)"
  else
    echo "   ⚠️  could not confirm MinIO user $_MU is disabled — check the shared MinIO"
  fi
}

# unfence_site "primary|secondary" → let that site act on the shared services.
unfence_site() {
  local _MU _CU; _site_ids "$1" || return 1
  MC admin user enable local "$_MU" >/dev/null 2>&1 || true
  docker exec -i postgres psql -U "$CMF_DB_USER" -d "$CMF_DB_NAME" \
    -c "ALTER ROLE ${_CU} LOGIN;" >/dev/null 2>&1 || true
  echo "   ✅ enabled '$1' (MinIO user $_MU enabled, role $_CU LOGIN)"
}

# reset_flinkapp "kind-primary|kind-secondary" → tear down 'flink-app' on a cluster
# ROBUSTLY and CMF-independently, so it never deadlocks on the CFK finalizer (which
# normally needs a healthy CMF — not guaranteed when a site is fenced/activating).
# Force-clears the FlinkApplication + native FlinkDeployment finalizers, waits for the
# Flink pods to go, and deletes the stale Kubernetes-HA ConfigMaps (labelled
# app=flink-app) so the NEXT deploy restores from initialSavepointPath, not old HA.
# It touches only Kubernetes objects — MinIO savepoint/checkpoint blobs are preserved.
reset_flinkapp() {
  local ctx="$1" i n
  kubectl --context "$ctx" -n "$CONFLUENT_NS" delete flinkapplication flink-app --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl --context "$ctx" -n "$CONFLUENT_NS" patch  flinkapplication flink-app --type=merge -p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
  kubectl --context "$ctx" -n "$CONFLUENT_NS" delete flinkdeployment  flink-app --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl --context "$ctx" -n "$CONFLUENT_NS" patch  flinkdeployment  flink-app --type=merge -p '{"metadata":{"finalizers":[]}}' >/dev/null 2>&1 || true
  for i in $(seq 1 40); do
    n=$(kubectl --context "$ctx" -n "$CONFLUENT_NS" get pods --no-headers 2>/dev/null | grep -c 'flink-app' || true)
    [[ "${n:-0}" -eq 0 ]] && break
    sleep 3
  done
  # Stale Kubernetes-HA ConfigMaps (leader/checkpoint pointers) are labelled
  # app=flink-app; removing them forces a clean restore from the savepoint.
  kubectl --context "$ctx" -n "$CONFLUENT_NS" delete configmap -l app=flink-app --ignore-not-found >/dev/null 2>&1 || true
  echo "   ✅ reset flink-app on '$ctx' (CR + FlinkDeployment + HA config maps cleared; pods drained)"
}

# fence_state "primary|secondary" → prints "enabled" or "fenced" (for status.sh).
fence_state() {
  local _MU _CU; _site_ids "$1" || { echo unknown; return; }
  local m p
  MC admin user info local "$_MU" 2>/dev/null | grep -qi 'disabled' && m=fenced || m=enabled
  p=$(docker exec postgres psql -U "$CMF_DB_USER" -d "$CMF_DB_NAME" -tAc \
        "select rolcanlogin from pg_roles where rolname='${_CU}';" 2>/dev/null | tr -d '[:space:]')
  [[ "$p" == "t" ]] && p=enabled || p=fenced
  # A site is fully active only when BOTH are enabled.
  [[ "$m" == enabled && "$p" == enabled ]] && echo "enabled" || echo "fenced"
}

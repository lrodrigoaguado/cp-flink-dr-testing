# 🛟 CP Flink Disaster Recovery — Hands-On Test Environment

> The objective of the demo is to test a **real Confluent Platform for Apache Flink failover** on your laptop: build the
> environment one pillar at a time, watch the primary process data, kill it, and restore the
> Flink job on the secondary from shared object storage so a stateful streaming aggregation
> resumes **exactly where it left off** — with the Kafka data and Avro schemas already waiting
> on the other side.

<p>
<img alt="Confluent Platform 8.2" src="https://img.shields.io/badge/Confluent%20Platform-8.2-blue">
<img alt="CP Flink / CMF 2.3" src="https://img.shields.io/badge/CP%20Flink%20(CMF)-2.3-blue">
<img alt="kind" src="https://img.shields.io/badge/runs%20on-kind%20(2%20clusters)-326ce5">
<img alt="security" src="https://img.shields.io/badge/security-plaintext%20(demo%20only)-lightgrey">
</p>

> ⚠️ **Not for production.** Deliberately plaintext (no mTLS/RBAC/MDS) and minimal, so the focus
> stays on *Disaster Recovery* rather than configuring clusters high availability or security plumbing.

## Contents
- [🛟 CP Flink Disaster Recovery — Hands-On Test Environment](#-cp-flink-disaster-recovery--hands-on-test-environment)
  - [Contents](#contents)
  - [The three pillars](#the-three-pillars)
  - [How CP Flink DR works](#how-cp-flink-dr-works)
  - [Prerequisites](#prerequisites)
  - [Stage 1 · Deploy the three pillars](#stage-1--deploy-the-three-pillars)
    - [1a · Object storage (the shared state carrier)](#1a--object-storage-the-shared-state-carrier)
    - [1b · Primary cluster (the production site)](#1b--primary-cluster-the-production-site)
    - [1c · Secondary cluster (the armed standby)](#1c--secondary-cluster-the-armed-standby)
  - [Stage 2 · Steady state](#stage-2--steady-state)
    - [Everything that is now running](#everything-that-is-now-running)
  - [Stage 3 · Outage \& failover](#stage-3--outage--failover)
  - [Stage 4 · Stabilized on the secondary](#stage-4--stabilized-on-the-secondary)
  - [Stage 5 · Failback to the primary (advanced)](#stage-5--failback-to-the-primary-advanced)
  - [Stage 6 · Cleanup](#stage-6--cleanup)
  - [Reference](#reference)
    - [How the two clusters talk](#how-the-two-clusters-talk)

---

## The three pillars

The demo spins up two independent Kubernetes clusters, called `primary`and `secondary`, using Kind to simulate a real production environment and an associated disaster recovery environment.

Apart from the Kubernetes clusters, an independent, external, object storage accesible from both sites is deployed using Min.io as a docker container.

```mermaid
flowchart LR
    subgraph P["🟢 PRIMARY  (kind: primary)"]
        direction TB
        PD["Datagen Connector<br/>(Avro events)"] --> PK["Kafka + KRaft"]
        PSR["Schema Registry"]
        PF["CP Flink: Operator + CMF<br/>FlinkApplication ▶ RUNNING"]
        PC3["Control Center"]
        PK --> PF
    end
    subgraph S["🟡 SECONDARY  (kind: secondary)"]
        direction TB
        SK["Kafka + KRaft<br/>(events = read-only mirror)"]
        SSR["Schema Registry"]
        SF["CP Flink: Operator + CMF<br/>FlinkApplication ⏸ on failover"]
        SC3["Control Center"]
    end
    PK -- "Cluster Link<br/>(offset-preserving)" --> SK
    PSR -- "Schema Link" --> SSR
    PF -- "checkpoints / savepoints (s3a)" --> M[("📦 MinIO<br/>bucket: flink")]
    M -. "restore on failover (s3a)" .-> SF
```

| Pillar | Directory | Runs |
| --- | --- | --- |
| 🟢 **Primary** | [primary/](primary/) | KRaft Controller + Kafka + Schema Registry · Kafka Connect + Datagen (Avro format) · Flink Operator + CMF · the **running** FlinkApplication · Control Center |
| 🟡 **Secondary** | [secondary/](secondary/) | Same CP + CP-Flink stack, **idle** · destination of the Cluster Link + Schema Link · Control Center · FlinkApplication only after a failover |
| 📦 **Object storage** | [minio/](minio/) | MinIO — the Flink checkpoints & savepoints shared by both clusters |

**Flink job:** The job ([dr-job.sql](flink-sql/flink-sql-runner-example/sql-scripts/dr-job.sql)) is a single
stateful aggregation: read Avro `events`, keep a running per-user `count` + `sum`, write Avro
`event-aggregates`. Those running totals are the **state** that must survive the failover.

## How CP Flink DR works

Three independent layers carry the workload across the failover boundary — miss any one and the
restored job is wrong:

1. **Flink job State** → savepoints / externalized checkpoints in MinIO; restore with the FlinkApplication
   `job.initialSavepointPath` (a raw `s3a://…` path — **not** a CMF savepoint UID, which is
   per-CMF and unknown to the secondary).
2. **Topic Data** → **Cluster Linking**, which is *offset-preserving*. Flink stores its source offsets
   inside the checkpoint, so the mirror must keep the same offsets for the restore to resume
   correctly.
3. **Schemas** → **Schema Linking** replicates `events-value` to the secondary Schema Registry
   preserving the schema **ID**, so the restored job can decode the mirrored Avro.

Keep these three layers in mind — the rest of the demo simply builds them (Stage 1), watches them
in balance (Stage 2), and then proves they all cross the boundary together (Stages 3–4).

## Prerequisites

`kind` (≥ v0.32.0), `kubectl`, `helm`, `docker`, `mvn`, `jq`, `yq`.

Due to the different environments being deployed, your docker will need to have at least 20GB RAM available.

Versions are pinned in [versions.env](versions.env).

---

## Stage 1 · Deploy the three pillars

Deploy the pillars **in this order** — each depends on the previous one, and each script ends with
a summary of *what it deployed* and *the configuration that matters for DR*.

### 1a · Object storage (the shared state carrier)

```bash
scripts/deploy-object-storage.sh
```

Starts MinIO (an S3-compatible object store) as a plain docker container and creates the `flink`
bucket. **This is deployed first on purpose:** it is the only resource *both* clusters touch, and
it is what carries the Flink **state** across the failover boundary.

| DR-relevant | Why it matters |
| --- | --- |
| Both clusters use the **same `s3.endpoint` + bucket** (`http://host.docker.internal:9000`, `flink/`) | A snapshot the primary writes is byte-for-byte readable by the secondary. |
| The store lives **outside** both kind clusters | If a whole cluster is lost, the state it checkpointed still exists here and can be restored elsewhere. |

You can access min.io console at http://localhost:9001 (`minioadmin` / `minioadmin`).

### 1b · Primary cluster (the production site)

```bash
scripts/deploy-primary.sh
```

Creates the shared docker network and the `primary` kind cluster, then deploys a complete CP +
CP-Flink stack and **starts the stateful job**.

The Datagen connector produces `avro` events continuously to the `events` topic and the flink job generates an aggregate and sum and publishes it to the `events_aggregated` topic and continuously checkpoints its state to MinIO.

This is the site that does the real work — and everything that makes that work *recoverable* is configured here:

| DR-relevant configuration | File | Why it matters |
| --- | --- | --- |
| `state.checkpoints.dir = s3a://flink/checkpoints` (+ savepoints) | [flink-application.yaml](primary/flink/flink-application.yaml) | The only copy of Flink state that outlives this cluster lives off-cluster, in MinIO. |
| `externalized-checkpoint-retention = RETAIN_ON_CANCELLATION`, `interval = 10s` | [flink-application.yaml](primary/flink/flink-application.yaml) | In a disaster you can't take a fresh savepoint; the last *retained* checkpoint (≤10 s old) is the recovery point → **RPO ≈ the checkpoint interval**. |
| Kafka external listener advertised as **`primary-control-plane:30092`** | [cp/kafka.yaml](primary/cp/kafka.yaml) | The secondary's Cluster Link reaches this broker by a name it can resolve over the shared network; `localhost` would be unreachable cross-cluster. |
| `confluent.cluster.link.enable=true` + fixed KRaft `clusterID` | [cp/kafka.yaml](primary/cp/kafka.yaml) | This broker is the Cluster Link **source**; the fixed id lets the link name it. |
| Schema Registry `enableSchemaExporter=true` | [cp/kafka.yaml](primary/cp/kafka.yaml) | Source side of Schema Linking — it pushes `events-value` to the secondary SR. |

When it finishes, checkpoints are already accumulating under `s3a://flink/checkpoints` in MinIO.

### 1c · Secondary cluster (the armed standby)

```bash
scripts/deploy-secondary.sh
```

Creates the `secondary` kind cluster, joins it to the shared network, teaches both clusters to
resolve each other (CoreDNS), then deploys the *same* CP + CP-Flink stack — but with **no Flink
job running**. Instead it stands up the replication that keeps the standby continuously ready:

| DR-relevant configuration | File | Why it matters |
| --- | --- | --- |
| **Offset-preserving** Cluster Link, destination-initiated | [cluster-link.yaml](secondary/replication/cluster-link.yaml) | Flink stores source offsets *inside* the checkpoint; the mirror must keep the **same offsets** or the restored job resumes at the wrong place. |
| `consumer.offset.sync.enable=false` | [cluster-link.yaml](secondary/replication/cluster-link.yaml) | Flink tracks offsets in its checkpoint, not in consumer groups — nothing to sync; the offset-for-offset mirror is the part DR relies on. |
| Schema Exporter replicating `events-value` (applied on the **primary**) | [schema-exporter.yaml](secondary/replication/schema-exporter.yaml) | The mirrored `events` are Avro; the restored job can only deserialize them if the secondary SR has that subject at the **same id**. |
| Only the **input** topic is mirrored; `event-aggregates` stays **writable** here | [topics.yaml](secondary/data/topics.yaml) | A Cluster-Linked topic is read-only, but the restored job needs somewhere to write output. |
| **No FlinkApplication at rest** — CMF idle | [flink/](secondary/flink/) | Keeps the standby cheap and makes "failover" a real, observable action. |

<details><summary>What each script does under the hood (helpers in scripts/lib.sh)</summary>

- **Shared network + CoreDNS** — both kind control-planes join the `kind-shared` docker network;
  each cluster's CoreDNS is patched with a hosts entry for the peer (see
  [How the two clusters talk](#how-the-two-clusters-talk)).
- **CP stack** — CFK operator via Helm, then KRaft + Kafka + Schema Registry from `cp/kafka.yaml`.
- **CP-Flink** — cert-manager + Flink Kubernetes Operator + CMF (plaintext, `sql.production=false`).
- **Image** — the shared `flink-sql-runner-example` image is built once and side-loaded into each
  kind cluster (`imagePullPolicy: Never`).
- **Control Center** — deployed *after* CMF on each cluster so it detects Flink.

</details>

---

## Stage 2 · Steady state

At this point, the primary, production cluster is alive and kicking, receiving data and processing it with a Flink job. The Flink job is using an external, durable, storage to store periodic checkpoints, which are accesible from the secondary cluster. And at the same time, Cluster Linking and Schema Linking are syncing the data and schema information to the secondary cluster, making it ready for a Disaster Recovery.

Run these commands to make the different management ports accesible:

```bash
kubectl --context kind-primary -n confluent port-forward svc/controlcenter-ng 9021:9021 > /dev/null 2>&1 &
kubectl --context kind-secondary -n confluent port-forward svc/controlcenter-ng 9022:9021 > /dev/null 2>&1 &
kubectl --context kind-primary -n confluent port-forward svc/flink-app-rest 8081:8081 > /dev/null 2>&1 &
```

And now you can access:

- Primary Control Center: http://localhost:9021
- Primary Flink Dashboard: http://localhost:8081
- Secondary Control Center: http://localhost:9022
- Min.io console: http://localhost:9001 (minioadmin / minioadmin).

Additionally, you can check the health of all the components in the demo by running:

```bash
scripts/status.sh
```

The script verifies also the  **latest recovery point in MinIO and its age** — that age *is* your current RPO.

### Everything that is now running

| Component | Pillar | Role |
| --- | --- | --- |
| `kraftcontroller-0` | primary & secondary | KRaft metadata quorum (replaces ZooKeeper) |
| `kafka-0` | primary & secondary | the broker; primary is the link **source**, secondary the **destination** |
| `schemaregistry-0` | primary & secondary | Avro schemas; Schema Linking source (primary) / destination (secondary) |
| `connect-0` + `datagen-events` | primary | Kafka Connect running the Datagen source → Avro `events` |
| `flink-kubernetes-operator-*` | primary & secondary | reconciles FlinkApplications |
| `confluent-manager-for-apache-flink-*` (CMF) | primary & secondary | control plane for CP Flink |
| `flink-app-*` (JobManager) + `flink-app-taskmanager-*` | primary (secondary on failover) | the running job |
| `controlcenter-ng-0` (+ `prometheus`/`alertmanager`) | primary & secondary | the web UI + its metrics store |
| `confluent-operator-*` | primary & secondary | Confluent for Kubernetes (CFK) operator |
| MinIO (`docker`) | — | shared S3 object store for checkpoints/savepoints |

---

## Stage 3 · Outage & failover

Suddenly, the primary cluster is completely gone. Nothing we expected or planned, so we have to bring the workload up on the secondary by restoring the job from the last snapshot in MinIO. The secondary can take over because **everything except the live
state was already in place** (offset-preserving mirror, linked schema, idle CMF, writable output) the failover is the single act of restoring the state.

Drive it with the narrated script — it prints *what* and *why* at every step:

Stop the primary cluster:

```bash
docker stop primary-control-plane
```

And now execute the necessary steps to start the processing in the secondary cluster:

```bash
scripts/failover.sh
````

The script outputs all the details of the steps being done. These are:

1. **Preflight** — asserts `events-value` is present on the secondary SR. If Schema Linking hadn't replicated it, the restored job couldn't decode the mirrored Avro — *that missing check is the most common way a Flink failover silently fails.*
2. **Find the recovery point** — the latest retained checkpoint (unplanned) or a fresh savepoint (planned) in MinIO; its **age is reported as the RPO** (the data-loss window).
3. **Restore** — applies the secondary FlinkApplication with `job.initialSavepointPath` set to the raw `s3a://…` path.
4. **Watch it come up** — the JobManager log shows `Restoring … from Savepoint …`.
5. **Prove continuity** — reads `event-aggregates` on the secondary and shows the per-user counts **continuing** rather than resetting to 1.

A graceful failover can also be simulated by running:

```bash
scripts/failover.sh --mode planned
````

This will trigger a savepoint before starting the failover process, achieving a RPO very close to zero.

---

## Stage 4 · Stabilized on the secondary

Once the restored job is up, the situation has stabilized: **state (Flink) + data (Kafka) + schemas
(SR)** all crossed the boundary, so the aggregation continues on the secondary as if nothing
happened, and `event-aggregates` keeps advancing there.

Run again:

```bash
scripts/status.sh
```

to see that the Flink job now shows under SECONDARY and the results keep flowing.

Confirm the counts keep climbing (they don't reset to 1) — that is the running state having
survived.

---

## Stage 5 · Failback to the primary (advanced)

Failback — moving the workload *back* to the primary once it recovers — is a genuinely more
involved operation than failover, so this demo **describes** it rather than scripting it. The shape
of it, reusing the exact same three DR layers in reverse:

1. **Let the primary catch up as a follower.** Reverse the replication direction: create a Cluster
   Link **on the primary** with the secondary as source (and a Schema Exporter secondary → primary),
   so the primary re-mirrors the data the secondary produced while it was in charge.
2. **Quiesce the secondary.** Stop the secondary job with a **savepoint** (`upgradeMode: savepoint`)
   so a clean recovery point lands in the shared MinIO bucket, and stop producing.
3. **Restore on the primary.** Apply the primary FlinkApplication with `initialSavepointPath` set to
   that secondary savepoint — the same raw-`s3a`-path restore used for failover, just pointing the
   other way.
4. **Promote & resume.** Make the primary's input topic writable again (mirror-topic promotion),
   start the job, and remove the reverse link once the primary is the source of truth again.

Why it's harder than failover — the caveats to plan for:

- **Both directions of every link.** Failover uses primary → secondary links; failback needs
  secondary → primary links stood up and later torn down, without leaving a replication loop.
- **Mirror-topic promotion.** A Cluster-Linked topic is read-only until promoted; failback requires
  promoting on the side you're handing control to, in the right order.
- **A clean cutover point.** You need a moment where writes have stopped on the secondary and the
  primary has caught up, or you risk gaps/duplicates.

---

## Stage 6 · Cleanup

```bash
cleanup.sh                 # deletes both kind clusters, the shared network, and MinIO (+ volume)
```

It also prints how to remove the `/etc/hosts` entries added during Stage 1 if you want them gone.

---

## Reference

### How the two clusters talk

Two independent kind clusters can't resolve each other's container names from inside pods by
default. The fix (applied automatically in Stage 1c) is a small **CoreDNS hosts entry** in each
cluster pointing the peer's container name at its IP on the shared docker network:

MinIO is reached separately, by both clusters, at `http://host.docker.internal:9000` (no shared
network needed for object storage). Full rationale + the weaknesses this addresses: see
[demo_adaptation.md](demo_adaptation.md) (W1, W6).

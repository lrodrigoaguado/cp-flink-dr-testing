# 🛟 CP Flink Disaster Recovery, a Hands-On Test Environment

> The objective of the demo is to test a **real Confluent Platform for Apache Flink Disaster Recovery scenario** on
> your laptop: build the environment, watch the primary cluster process data with
> **a Flink job**, kill it, and have the secondary cluster **resume it exactly where it left
> off**, using a **shared object store** for job state and a **shared CMF metadata database** for
> the control-plane catalog.

<p>
<img alt="Confluent Platform 8.2" src="https://img.shields.io/badge/Confluent%20Platform-8.2-blue">
<img alt="CP Flink / CMF 2.4" src="https://img.shields.io/badge/CP%20Flink%20(CMF)-2.4-blue">
<img alt="kind" src="https://img.shields.io/badge/runs%20on-kind%20(2%20clusters)-326ce5">
<img alt="security" src="https://img.shields.io/badge/security-plaintext%20(demo%20only)-lightgrey">
</p>

> ⚠️ **Not for production.** Deliberately plaintext (no mTLS/RBAC/MDS) and minimal, so the focus
> stays on *Disaster Recovery* rather than configuring cluster high availability or security plumbing.

## Contents
- [🛟 CP Flink Disaster Recovery, a Hands-On Test Environment](#-cp-flink-disaster-recovery-a-hands-on-test-environment)
  - [Contents](#contents)
  - [The pillars](#the-pillars)
  - [The Processing](#the-processing)
  - [How CP Flink DR works](#how-cp-flink-dr-works)
  - [Why only a FlinkApplication (and not SQL Statements)](#why-only-a-flinkapplication-and-not-sql-statements)
  - [Prerequisites](#prerequisites)
    - [Optional: pre-load images for weak or offline networks](#optional-pre-load-images-for-weak-or-offline-networks)
  - [Stage 1 · Deploy the pillars](#stage-1--deploy-the-pillars)
    - [1a · Shared services (state + metadata backbone)](#1a--shared-services-state--metadata-backbone)
    - [1b · Primary cluster (the production site)](#1b--primary-cluster-the-production-site)
    - [1c · Secondary cluster (the dormant standby)](#1c--secondary-cluster-the-dormant-standby)
  - [Stage 2 · Steady state](#stage-2--steady-state)
  - [Stage 3 · Outage \& failover](#stage-3--outage--failover)
  - [Stage 4 · Stabilized on the secondary](#stage-4--stabilized-on-the-secondary)
  - [Stage 5 · Failback (the primary comes back)](#stage-5--failback-the-primary-comes-back)
    - [5a · The primary returns, and is safely fenced](#5a--the-primary-returns-and-is-safely-fenced)
    - [5b · Reconcile the primary and catch it up](#5b--reconcile-the-primary-and-catch-it-up)
    - [5c · Cut over to the primary](#5c--cut-over-to-the-primary)
    - [5d · Verify continuity](#5d--verify-continuity)
  - [Stage 6 · Cleanup](#stage-6--cleanup)
  - [Reference](#reference)
    - [How the two clusters talk](#how-the-two-clusters-talk)

---

## The pillars

The demo spins up two independent Kubernetes clusters, `primary` and `secondary`, using kind to
simulate a production site and its disaster recovery site. Alongside them, a set of **shared
services** (reachable from both clusters) provides the two things a Flink workload needs to
survive losing a whole cluster:

- **MinIO**: object storage for Flink **checkpoints + savepoints** (the job *state*).
- **Postgres**: the **CMF metadata database**, referenced by *both* clusters' CMF. It holds the
  control-plane *catalog*: environments, applications, and their savepoint references. Because
  both CMFs share this one database, the secondary already knows everything the primary
  authored, **no metadata replication needed**.

<p align="center">
  <img alt="alt text" src="images/image1.png">
</p>

## The Processing

On top of the pillars, the primary runs a small, deliberately **stateful** Flink workload, an
**aggregator** ([dr-job.sql](flink-sql/flink-sql-runner-example/src/main/resources/sql-scripts/dr-job.sql)): a
`FlinkApplication` reading Avro `events`, keeping a per-user running `count` + `sum`, writing Avro
`event-aggregates`. Those totals are the **state** that must be preserved:

<p align="center">
  <img alt="alt text" src="images/image2.png">
</p>

## How CP Flink DR works

Apart from relying on Cluster Linking for mirroring topic data and Schema Linking for mirroring schemas,
CP Flink adds two more stores that we need to care about:

1. **CMF metadata database (Postgres)**. The Confluent Manager for Apache Flink (CMF) stores the
   control-plane catalog in this database: environments, applications, and their savepoint
   references. A shared database is used here for the sake of simplicity. A replicated
   database would probably be more realistic for a production environment.

2. **Job state**, checkpoints and savepoints in a shared object storage (implemented with **MinIO**). The FlinkApplication can resume
   from a retained checkpoint or a raw `s3a://…` path.

<details>
<summary>🔑 Active/passive, enforced by a fence.</summary>

Two live CMF instances against one shared database, or two Flink jobs writing one shared state
store, would corrupt each other (split-brain). The demo keeps **exactly one active site at a
time**, by leveraging access permissions to the resources. Each site has its own MinIO user and
Postgres login role, and failover/failback **disables the losing site's identity** on the
always-up MinIO and Postgres. So a site that comes back **at any moment, even unannounced**, is
unable to access the shared resources: its CMF cannot reach the catalog, and its Flink cannot
reach the state store. Therefore it cannot cause a split-brain situation until a controlled
failback re-enables it. (The secondary CMF is also scaled to 0 while dormant.)

</details>

## Why only a FlinkApplication (and not SQL Statements)

CP Flink can run a workload two ways: as a **`FlinkApplication`** (a packaged job whose state lives
in checkpoints/savepoints, as used here) or as a SQL **`FlinkStatement`** that CMF compiles and runs on a
**`FlinkComputePool`**. This demo deliberately uses **only the FlinkApplication**, because a
Statement's *state* cannot yet survive a cross-CMF failover:

- The **compute pool** is just metadata in the shared catalog, so recreating it on the secondary is
  trivial. That part fails over without issues.
- The **problem is the state.** A Statement's savepoint is bound to the **compiled query plan** CMF
  generated for that SQL. When a *different* CMF instance recompiles the same SQL on the secondary, it can
  produce a **different compiled plan** (it depends on parameters beyond the SQL text itself), and a savepoint
  taken against the old plan is **not compatible** with the new one, so the restored Statement cannot resume
  from its state.

Until that is possible, a Statement failed over to another CMF would have to **start from scratch** rather
than continue.

## Prerequisites

`kind` (≥ v0.32.0), `kubectl`, `helm`, `docker`, `mvn`, `jq`, `yq`, and a **JDK 21** on your `PATH`
(Temurin recommended), since the Flink job JAR is built locally and its runtime image is Java 21.

A considerable amount of RAM. Two full CP + CP-Flink stacks, a Flink job, Control Center on both, an
idle Connect on each side, plus MinIO and Postgres, so give Docker at least **~24 GB RAM**. Versions are
pinned in [versions.env](versions.env).

### Optional: pre-load images for weak or offline networks

The demo pulls a dozen-plus container images. To make start-up faster and resilient to weak or
missing wifi, pre-download them once while you have good connectivity:

```bash
./scripts/load_images.sh download
```

This caches every image as a tarball under `docker-images/` (git-ignored). From then on,
`deploy-primary.sh` and `deploy-secondary.sh` **automatically** side-load the cached images into each
kind cluster right after creating it, so the deploy runs against the local cache instead of the
network, with no other change to the flow. Re-run `download` after bumping any version in
[versions.env](versions.env); `./scripts/load_images.sh delete` clears the cache. Run the script with
no arguments for an interactive menu (`download` / `load` / `delete`).

---

## Stage 1 · Deploy the pillars

Deploy in this order. Each step depends on the previous one, and each script ends with a summary of
*what it deployed* and *the configuration that matters for DR*.

### 1a · Shared services (state + metadata backbone)

First of all, deploy the shared services: the PostgreSQL database (db `cmf`) and the MinIO object storage
(bucket `flink`). These are deployed as Docker containers outside the kind Kubernetes clusters.

```bash
./scripts/deploy-general-services.sh
```

Once up and running, you can access the MinIO console at http://localhost:9001 (`minioadmin` / `minioadmin`).

### 1b · Primary cluster (the production site)

Start the primary environment by running the following script. It will spin up a KRaft Controller, a Kafka
Broker, a Schema Registry, a Connect node with a Datagen connector, a Control Center, the CMF, and the
FlinkApplication, so expect it to take several minutes to complete:

```bash
./scripts/deploy-primary.sh
```

The script will notify each step it takes and will present a final summary of the primary environment.

Notice that [flink-application.yaml](primary/flink/flink-application.yaml) defines
`execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION`, which is the Flink
config key that controls what happens to externalized checkpoints when a job terminates. With the value
`RETAIN_ON_CANCELLATION` it keeps the checkpoint in storage on cancellation and failure, which is
essential for our disaster recovery scenario.

### 1c · Secondary cluster (the dormant standby)

Run the following script to spin up the secondary environment. As previously, the script will notify each
step it takes and will present a final summary of the secondary environment. This script will also take
several minutes to complete.

```bash
./scripts/deploy-secondary.sh
```

The secondary environment has no Datagen connector deployed (but Connect is deployed and the Datagen connector
image is built), and the CMF is configured to point at the same PostgreSQL metadata database and MinIO object
storage bucket as the CMF in the primary cluster, but scaled to 0.

---

## Stage 2 · Steady state

The primary is up and running: the Flink job is running, checkpointing and savepointing to MinIO, and
recording its catalog and metadata in the shared Postgres. Cluster Linking and Schema Linking keep the
secondary's data and schemas current. The secondary CMF sits **dormant**, armed but doing no compute,
and although Connect is deployed there too, the Datagen connector is not.

Port-forward the UIs to access the different management consoles. At this point in the demo, only the
primary's CMF is scaled up, so only its port-forward can be created now, the secondary's CMF is still
scaled to 0 and its port-forward will be created later, once Stage 3 activates it:

```bash
kubectl --context kind-primary   -n confluent port-forward svc/controlcenter-ng 9021:9021 > /dev/null 2>&1 &
kubectl --context kind-secondary -n confluent port-forward svc/controlcenter-ng 9022:9021 > /dev/null 2>&1 &
kubectl --context kind-primary   -n confluent port-forward svc/cmf-service      9080:80   > /dev/null 2>&1 &
```

- Primary Control Center: http://localhost:9021
- Secondary Control Center: http://localhost:9022
- **Primary CMF UI: http://localhost:9080**. New in CMF 2.4, this is now the primary place to look for
  Flink-specific operations: application status, savepoints (including the periodic schedule configured
  below), the uploaded job Artifact, and Application Events. Control Center's Flink dashboard is
  deprecated in 2.4 (still works, kept above for Kafka/Connect/schema visibility), so for anything
  Flink-specific, use the CMF UI instead.
- Secondary CMF UI: http://localhost:9081 (dormant/unreachable until the failover in
  [Stage 3](#stage-3--outage--failover) scales its CMF up and its port-forward is created)
- MinIO console: http://localhost:9001

You can print the status of the whole environment with this command:

```bash
./scripts/status.sh
```

`status.sh` shows the job, the **shared MinIO** contents (+ latest recovery point / RPO), the
**shared Postgres** catalog, the **active/passive CMF** (primary ready=1, secondary ready=0), and
the two data invariants: that `events` offsets match, and that the `events-value` schema id matches.

---

## Stage 3 · Outage & failover

Before simulating the outage, let the primary run for some time, so that it generates enough information
in the topic fed by the Flink job. When you are ready to simulate the outage, check that the primary
cluster's steady state is generating all the recovery data that will be needed for the failover process:

```bash
./scripts/primary-status-checkpoint.sh
```

The script will check:

- whether the schemas are present in the secondary Schema Registry,
- whether the savepoint for the Flink job is being generated in the shared object storage, and
- take some samples of the latest aggregated calculations of the job, so that we can later verify whether the job in the secondary cluster continued from the same state or started from scratch.

This is **NOT** performing any preparation for the failover, just making sure everything is in place.

Suddenly the primary cluster is gone. Simulate it by running the following command:

```bash
docker stop primary-control-plane
```

As soon as possible, so that your RPO stays as low as possible, run the failover procedure to shift the
workloads to the secondary cluster:

```bash
./scripts/failover-takeover.sh
```

The script will:

- first, **fence the primary at the shared-services layer**: disable its MinIO user and Postgres role on the always-up MinIO and Postgres. This is the split-brain guard, and unlike scaling the (already-dead) primary CMF, it holds **even if the primary later comes back unannounced**: its CMF cannot reach the catalog, and its Flink cannot reach the state store,
- promote the `events` topic in the secondary environment from mirror topic to standard topic, so that it becomes writable, and start the Datagen connector so it begins generating data,
- enable the secondary's shared-service credentials and activate its CMF, by scaling it to 1,
- deploy the Flink entities.

The secondary CMF starts with `metadataSync=false`, so it does not automatically start any process, since
that would start it fresh. Keeping the flag false gives full control over the failover process, leveraging
`job.initialSavepointPath` and the shared access to the savepoint in the object store to resume the
processing where it left off.

Now that the secondary's CMF is scaled up and ready, create the port-forward that Stage 2 deferred:

```bash
kubectl --context kind-secondary -n confluent port-forward svc/cmf-service 9081:80 > /dev/null 2>&1 &
```

<details>
<summary>💡 Watch it happen live in the CMF UI.</summary>

Once the secondary's CMF is up (http://localhost:9081), open `flink-app`'s **Events** tab, CMF 2.4's
Application Events feature (zero configuration, always on) shows the FlinkApplication's lifecycle
transitioning in real time as the restore proceeds (`SUSPENDED → UPGRADING → DEPLOYED → STABLE`),
including any Kubernetes Operator errors along the way. This is the clearest live view of the takeover
actually happening.

</details>

Finally, **check the status of the processes in the secondary environment by accessing the [CMF UI](http://localhost:9081)** or the legacy Control Center at http://localhost:9022.

Run the verify script that will confirm that everything moved to the secondary cluster **AND** that the Flink application continued the processing that was being done in the primary cluster instead of starting from scratch:

```bash
./scripts/failover-verify.sh
```

The verify script's **step 1** confirms `events` keeps **growing** (the promoted topic is now produced locally), and **step 2** prints *every* tracked user's restored counter next to its pre-outage value, e.g.:

```text
AFTER  (secondary) : userid=user-0 event_count=52 total_amount=2610
BEFORE (primary)   : userid=user-0 event_count=50 total_amount=2500   ← same user, continuing ✅
AFTER  (secondary) : userid=user-1 event_count=48 total_amount=2385
BEFORE (primary)   : userid=user-1 event_count=46 total_amount=2290   ← same user, continuing ✅
AFTER  (secondary) : userid=user-2 event_count=51 total_amount=2540
BEFORE (primary)   : userid=user-2 event_count=49 total_amount=2455   ← same user, continuing ✅
```

Each user's count picks up from its pre-outage total instead of resetting to 1: this is the demo's proof that the job **resumed exactly where it left off**, shown per user rather than merely asserted.

---

## Stage 4 · Stabilized on the secondary

Once the restored FlinkApplication is up, the situation has stabilized: **state (Flink) + data (Kafka) +
schemas (SR) + control-plane catalog (Postgres)** all crossed the boundary, and `events` is now
**produced locally** on the secondary (promoted mirror + datagen), so the job continues as if nothing
happened.

```bash
./scripts/status.sh
```

The FlinkApplication now shows under **SECONDARY**, the active CMF is the secondary (ready=1, primary=0),
and `event-aggregates` keeps advancing with the **restored** per-user counts (they don't reset to 1). The
running state survived the loss of the primary.

---

## Stage 5 · Failback (the primary comes back)

Sooner or later the infrastructure team repairs the primary site and powers it back on, often
**without warning**. Failover alone does not cover this: without a durable fence, a returning primary
would restart every application it had, collide with the live secondary on the **shared** state store,
CMF catalog, and topic names, and cause a three-layer split-brain. This stage shows how the demo makes
the return **safe by construction** and then performs a controlled **failback** to the primary.

### 5a · The primary returns, and is safely fenced

Bring the primary back exactly as an operator would:

```bash
docker start primary-control-plane
```

Everything on the primary restarts, but it comes back **fenced**: at failover, its MinIO user and
Postgres role were disabled on the always-up shared services, so its CMF cannot reach the catalog and
its Flink cannot reach the state store. It produces only to its own *local* `events` island (harmless).
Confirm with:

```bash
./scripts/status.sh
```

The **fence state** section shows `primary=fenced   secondary=enabled`, and the secondary is still the
sole active site. There is **no split-brain**, since the returning primary cannot write any shared resource.

> 💡 **Re-establish the primary's UI port-forwards.** Stopping the primary node in
> [Stage 3](#stage-3--outage--failover) broke the `kubectl port-forward` processes that exposed its
> Control Center and CMF UI, and the pods come back with fresh identities. Wait only for the
> Kafka-stack pods (the ones that need no shared-service credentials), then recreate the forwards.
> The CMF and Flink pods are **intentionally** in CrashLoopBackOff at this point — the primary is
> still fenced, so they cannot reach MinIO or Postgres. They will recover automatically once the
> fence is lifted in [Stage 5c](#5c--cut-over-to-the-primary). The secondary's `9022`/`9081` forwards
> were unaffected:
>
> ```bash
> pkill -f "kind-primary.*controlcenter-ng" 2>/dev/null
> pkill -f "kind-primary.*cmf-service" 2>/dev/null
> kubectl --context kind-primary -n confluent wait --for=condition=Ready pod \
>   -l confluent-platform=true --timeout=180s
> kubectl --context kind-primary -n confluent port-forward svc/controlcenter-ng 9021:9021 > /dev/null 2>&1 &
> kubectl --context kind-primary -n confluent port-forward svc/cmf-service      9080:80   > /dev/null 2>&1 &
> ```
>
> The primary Control Center is then back at http://localhost:9021, and its CMF UI at
> http://localhost:9080, though it stays fenced/inert until failback actually activates it.

### 5b · Reconcile the primary and catch it up

When you are ready to move back, reconcile the returned primary: drop its divergent island and establish
**reverse replication** (the primary now pulls `events` from the secondary, offset-preserving) so it
catches up on everything produced during the outage. The primary stays fenced throughout. This phase is
Kafka-only and cannot cause split-brain.

```bash
./scripts/failback-prepare.sh
```

It gates on the primary having caught up before you continue (`--force` overrides).

### 5c · Cut over to the primary

This is the switch operation, which represents the reverse of the failover takeover process. It stops the
secondary site by stopping its producer and creating a final savepoint. It then promotes the primary's events
topic, fences the secondary before activating the primary (ensuring that there is never a point at which
both sites are writing simultaneously), clears the primary's stale Flink HA metadata, resumes the job on
the primary from the secondary's final savepoint, and finally re-enables forward DR, leaving the secondary
as the dormant standby once again.

```bash
./scripts/failback-cutover.sh
```

The secondary's CMF is dormant again, so tear down its now-stale UI port-forward (the primary's forwards,
re-established in [5a](#5a--the-primary-returns-and-is-safely-fenced), are still live and need no change):

```bash
pkill -f "kind-secondary.*cmf-service" 2>/dev/null
```

### 5d · Verify continuity

Finally, verify that everything went well by running:

```bash
./scripts/failback-verify.sh
```

As in the failover verify, each user's aggregate **continues** from its pre-cutover value rather than
resetting to 1, confirming that the state crossed back cleanly. Run `./scripts/status.sh` to confirm the
environment is back to the original steady state: `primary=enabled` (active), `secondary=fenced` (dormant
standby), the forward mirror re-armed. The lifecycle is fully **symmetric and repeatable**: you can fail
over and back as many times as you like.

---

## Stage 6 · Cleanup

Tear down any port-forwards still running, then delete both kind clusters, the shared network, and the
shared services (MinIO **and** Postgres, with their volumes):

```bash
pkill -f "port-forward svc/controlcenter-ng" 2>/dev/null
pkill -f "port-forward svc/cmf-service" 2>/dev/null
./cleanup.sh
```

It also prints how to remove the `/etc/hosts` entries added during Stage 1 if you want them gone.

---

## Reference

### How the two clusters talk

Two independent kind clusters can't resolve each other's container names from inside pods by
default. The fix (applied automatically in Stage 1c) is a small **CoreDNS hosts entry** in each
cluster pointing the peer's container name at its IP on the shared docker network `kind-shared`.

The **shared services** are reached separately, by both clusters, over the host:
`http://host.docker.internal:9000` (MinIO) and `host.docker.internal:5432` (Postgres). No shared
network is needed for them.

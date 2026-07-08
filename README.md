# 🛟 CP Flink Disaster Recovery — Hands-On Test Environment

> The objective of the demo is to test a **real Confluent Platform for Apache Flink Disaster Recovery scenario** on
> your laptop: build the environment, watch the primary cluster process data with
> **a Flink job**, kill it, and have the secondary cluster **resume it exactly where it left
> off**, using a **shared object store** for job state and a **shared CMF metadata database** for
> the control-plane catalog.

<p>
<img alt="Confluent Platform 8.2" src="https://img.shields.io/badge/Confluent%20Platform-8.2-blue">
<img alt="CP Flink / CMF 2.3" src="https://img.shields.io/badge/CP%20Flink%20(CMF)-2.3-blue">
<img alt="kind" src="https://img.shields.io/badge/runs%20on-kind%20(2%20clusters)-326ce5">
<img alt="security" src="https://img.shields.io/badge/security-plaintext%20(demo%20only)-lightgrey">
</p>

> ⚠️ **Not for production.** Deliberately plaintext (no mTLS/RBAC/MDS) and minimal, so the focus
> stays on *Disaster Recovery* rather than configuring cluster high availability or security plumbing.

## Contents
- [🛟 CP Flink Disaster Recovery — Hands-On Test Environment](#-cp-flink-disaster-recovery--hands-on-test-environment)
  - [Contents](#contents)
  - [The pillars](#the-pillars)
  - [The Processing](#the-processing)
  - [How CP Flink DR works](#how-cp-flink-dr-works)
  - [Why only a FlinkApplication (and not SQL Statements)](#why-only-a-flinkapplication-and-not-sql-statements)
  - [Prerequisites](#prerequisites)
  - [Stage 1 · Deploy the pillars](#stage-1--deploy-the-pillars)
    - [1a · Shared services (state + metadata backbone)](#1a--shared-services-state--metadata-backbone)
    - [1b · Primary cluster (the production site)](#1b--primary-cluster-the-production-site)
    - [1c · Secondary cluster (the dormant standby)](#1c--secondary-cluster-the-dormant-standby)
  - [Stage 2 · Steady state](#stage-2--steady-state)
  - [Stage 3 · Outage \& failover](#stage-3--outage--failover)
  - [Stage 4 · Stabilized on the secondary](#stage-4--stabilized-on-the-secondary)
  - [Stage 5 · Cleanup](#stage-5--cleanup)
  - [Reference](#reference)
    - [How the two clusters talk](#how-the-two-clusters-talk)

---

## The pillars

The demo spins up two independent Kubernetes clusters, `primary` and `secondary`, using kind to
simulate a production site and its disaster-recovery site. Alongside them, a set of **shared
services** (reachable from both clusters) provides the two things a Flink workload needs to
survive losing a whole cluster:

- **MinIO** — object storage for Flink **checkpoints + savepoints** (the job *state*).
- **Postgres** — the **CMF metadata database**, pointed at by *both* clusters' CMF. It holds the
  control-plane *catalog*: environments, applications, and their savepoint references. Because
  both CMFs share this one database, the secondary already knows everything the primary
  authored — **no metadata replication needed**.

![alt text](images/image1.png)

## The Processing

On top of the pillars, the primary runs a small, deliberately **stateful** Flink workload — an
**aggregator** ([dr-job.sql](flink-sql/flink-sql-runner-example/sql-scripts/dr-job.sql)): a
`FlinkApplication` reading Avro `events`, keeping a per-user running `count` + `sum`, writing Avro
`event-aggregates`. Those totals are the **state** that must survive:

![alt text](images/image2.png)

The job performs a stateful operation that relies on recovering its state to be able to continue
processing in the secondary environment.

## How CP Flink DR works

Apart from relying on Cluster Linking for mirroring topic data and Schema Linking for mirroring Schemas,
CP Flink adds two more repositories that we need to care about:

1. **CMF metadata database (Postgres)**. The Confluent Manager for Apache Flink (AKA CMF) stores the
   control-plane catalog in this database: environments, applications, and their savepoint
   references. A shared database is used here for the sake of simplicity, a replicated
   DB would be probably more realistic for a production environment.

2. **Job state** → checkpoints / savepoints in **MinIO** (shared). The FlinkApplication can resume
   from a retained checkpoint or a raw `s3a://…` path.

> 🔑 **Active/passive.** Two live CMF instances against one shared database could have unexpected consequences, since both would reconcile and run the jobs (split-brain). The demo keeps **exactly
> one CMF live at a time: the secondary CMF is scaled to 0 replicas until failover.

## Why only a FlinkApplication (and not SQL Statements)

CP Flink can run a workload two ways: as a **`FlinkApplication`** (a packaged job whose state lives
in checkpoints/savepoints, as used here) or as SQL **`FlinkStatement`s** that CMF compiles and runs on a **`FlinkComputePool`**. This demo deliberately uses **only the FlinkApplication**, because a
Statement's *state* cannot yet survive a cross-CMF failover:

- The **compute pool** is just metadata in the shared catalog, so recreating it on the secondary is
  trivial — that part fails over fine.
- The **problem is the state.** A Statement's savepoint is bound to the **compiled query plan** CMF
  generated for that SQL. When a *different* CMF instance recompiles the same SQL on the secondary, it can produce a **different compiled plan** (it depends on parameters beyond the SQL text itself), and a savepoint taken against the old plan is **not compatible** with the new one — so the restored Statement cannot resume from its state.
- Confluent is addressing this with a **carry-over offsets** capability that is **not yet available**.

Until that ships, a Statement failed over to another CMF would have to **start from scratch** rather
than continue, which would break the "resume exactly where it left off" guarantee this demo exists to prove. So the demo stays on the FlinkApplication path, which works end-to-end today; the Statement scenario can be added once carry-over offsets lands.

## Prerequisites

`kind` (≥ v0.32.0), `kubectl`, `helm`, `docker`, `mvn`, `jq`, `yq`.

Two full CP + CP-Flink stacks, a Flink job, Control Center on both, an idle Connect on each side,
plus MinIO + Postgres — give Docker at least **~24 GB RAM**. Versions are pinned in
[versions.env](versions.env).

---

## Stage 1 · Deploy the pillars

Deploy in this order. Each step depends on the previous one, and each script ends with a summary of
*what it deployed* and *the configuration that matters for DR*.

### 1a · Shared services (state + metadata backbone)

First of all, deploy the shared services: the PostgreSQL database (db `cmf`) and the Min.io object storage
(bucket `flink`). These are deployed as docker containers outside the kind kubernetes clusters.

```bash
./scripts/deploy-general-services.sh
```

Once up and running, you can access the Min.io console at http://localhost:9001 (`minioadmin` / `minioadmin`).

### 1b · Primary cluster (the production site)

Start the primary environment by running the following script. It will spin up a KRaft Controller, a Kafka
Broker, a Schema Registry, a Connect node with a Datagen connector, a Control Center, the CMF, and the
FlinkApplication, so expect it to take several minutes to complete:

```bash
./scripts/deploy-primary.sh
```

The script will notify each step it takes and will present a final summary of the primary environment.

Notice that [flink-application.yaml](primary/flink/flink-application.yaml) defines `execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION`, which is the Flink config key that controls what happens to externalized checkpoints when a job terminates. With the value `RETAIN_ON_CANCELLATION` it keeps the checkpoint in the storage on cancellation and failure, which is essential for our Disaster Recovery Scenario.

### 1c · Secondary cluster (the dormant standby)

Run the following script to spin up the secondary environment. As previously, the script will notify each step it takes and will present a final summary of the primary environment. This script will also take several minutes to complete.

```bash
./scripts/deploy-secondary.sh
```

The secondary environment has no Datagen connector deployed (but Connect is deployed and the Datagen connector image is built) and the CMF is configured to point at the same PostgeSQL metadata database and Min.io object storage bucket as the CMF in the Primary cluster, but scaled to 0.

---

## Stage 2 · Steady state

The primary is alive and kicking: the Flink job running, checkpointing to MinIO and recording
its catalog + periodic savepoints in the shared Postgres. Cluster Linking and Schema Linking keep
the secondary's data and schemas current, and the secondary CMF sits **dormant**, armed but doing
no compute and Connect is deployed, but the Datagen connector is not.

Port-forward the UIs to access the different management consoles:

```bash
kubectl --context kind-primary   -n confluent port-forward svc/controlcenter-ng 9021:9021 > /dev/null 2>&1 &
kubectl --context kind-secondary -n confluent port-forward svc/controlcenter-ng 9022:9021 > /dev/null 2>&1 &
kubectl --context kind-primary   -n confluent port-forward svc/flink-app-rest 8081:8081 > /dev/null 2>&1 &
```

- Primary Control Center: http://localhost:9021
- Primary Flink dashboard: http://localhost:8081
- Secondary Control Center: http://localhost:9022
- MinIO console: http://localhost:9001

Then snapshot the whole environment:

```bash
./scripts/status.sh
```

`status.sh` shows the job, the **shared MinIO** contents (+ latest recovery point / RPO), the
**shared Postgres** catalog, the **active/passive CMF** (primary ready=1, secondary ready=0), and
the two data invariants, `events` offsets match, and `events-value` schema id matches.

---

## Stage 3 · Outage & failover

Before simulating the outage, let the primary run for some minutes, so that it generates enough information in the topic fed by the Flink job. When you are ready to simulate the outage, check that the steady situation in the primary cluster is generating all the recovery data that will be needed in the failover process:

```bash
./scripts/primary-status-checkpoint.sh
```

The script will check:

- if the schemas are present in the secondary Schema Registry,
- the savepoint for the Flink job is being generated in the shared object storage and
- will take some samples of the latest aggregated calculations of the job, so that we can later check if the job in the secondary cluster continued from the same state, or started from scratch.

Suddenly the primary cluster is gone. Simulate it by running the following command:

```bash
docker stop primary-control-plane
```

And as soon as possible, so that your RPO keeps as low as possible, you want to run your failover procedures to shift the workloads to the secondary cluster. Run this script to perform it:

```bash
./scripts/failover-takeover.sh
```

The script will:

- first, make sure that the primary CMF is unreachable, to avoid a split-brain scenario.
- promote the 'events' topic in the secondary environment from mirror-topic to standard topic, so that it is writeable, and start the Datagen connector to start generating information,
- activate the CMF in the secondary cluster, by scaling it to 1.
- deploy the Flink entities

The secondary CMF is started with `metadataSync=false` so that it does not automatically start any process, since it would start it fresh. Instead, it keeps it to false to have full control of the failover process, and leverages `job.initialSavepointPath` and the shared access to the savepoint in the object store to resume the processing where it left off.

Finally, **check the status of the processes accesing the Control Center** on the secondary environment at http://localhost:9022, or run the verify script:

```bash
./scripts/failover-verify.sh
```

The verify script's **step 1** confirms `events` keeps **growing** (the promoted topic is now produced
locally), and **step 2** prints *every* tracked user's restored counter next to its pre-outage value,
e.g.:

```text
AFTER  (secondary) : userid=user-0 event_count=52 total_amount=2610
BEFORE (primary)   : userid=user-0 event_count=50 total_amount=2500   ← same user, continuing ✅
AFTER  (secondary) : userid=user-1 event_count=48 total_amount=2385
BEFORE (primary)   : userid=user-1 event_count=46 total_amount=2290   ← same user, continuing ✅
AFTER  (secondary) : userid=user-2 event_count=51 total_amount=2540
BEFORE (primary)   : userid=user-2 event_count=49 total_amount=2455   ← same user, continuing ✅
```

Each user's count picks up from its pre-outage total instead of resetting to 1 — the demo's proof that
the job **resumed exactly where it left off**, shown per user rather than merely asserted.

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
and `event-aggregates` keeps advancing with the **restored** per-user counts (they don't reset to 1) —
the running state survived the loss of the primary.

---

## Stage 5 · Cleanup

Delete both kind clusters, the shared network, and the shared services (MinIO **and** Postgres, with
their volumes):

```bash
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
`http://host.docker.internal:9000` (MinIO) and `host.docker.internal:5432` (Postgres) — no shared
network needed for them.

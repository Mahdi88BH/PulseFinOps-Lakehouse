# GPU Cluster FinOps & Scheduling Telemetry Lakehouse

**Technical Documentation**

| Item | Value |
|------|-------|
| Project | Containerized GPU cluster telemetry lakehouse |
| Dataset | Alibaba `cluster-trace-gpu-v2023` CSV traces |
| Processing | Apache Spark 3.5 + Apache Iceberg 1.5 (Hadoop catalog) |
| Storage | SeaweedFS S3-compatible object store |
| Orchestration | Apache Airflow 2.9 (`silver_to_gold` DAG) |
| Serving | Spark Thrift Server, MLflow, Streamlit, Apache Superset |
| ML | Spark MLlib + MLflow 2.17.2 tracking, registry and model serving |
| Sharing | Nextcloud over WebDAV |

---

## Table of Contents

1. [Application Overview](#1-application-overview)
2. [System Architecture](#2-system-architecture)
3. [Medallion Data Pipeline](#3-medallion-data-pipeline)
4. [Table Relationships and Data Model](#4-table-relationships-and-data-model)
5. [Analytics and Visualizations](#5-analytics-and-visualizations)
6. [How to Run](#6-how-to-run)
7. [Appendix A: Reference Data Profile](#appendix-a-reference-data-profile)
8. [Appendix B: Threats to Validity and Review Notes](#appendix-b-threats-to-validity-and-review-notes)

---

## 1. Application Overview

### 1.1 Purpose

This project is an end-to-end **GPU Cluster FinOps and Scheduling Telemetry
Lakehouse**. It ingests raw cluster-management records for GPU nodes and pods,
converts the append-only database change stream into a normalized, queryable
lakehouse, and exposes analytical marts that answer three operational
questions:

1. **Where does GPU money go?** Cost attribution per pod, GPU model, and QoS.
2. **Can the scheduler place work?** Candidate-node counts and eligibility
   under explicit and flexible GPU constraints.
3. **Is the pool oversubscribed?** Supply (node GPU capacity) versus demand
   (cumulative pod GPU requests) per GPU model.
4. **Which pods are at risk of failing?** A Spark MLlib classifier tracked and
   served through MLflow scores pod failure risk from Silver lifecycle and
   resource features.

The logical data model follows a **Medallion architecture** (Bronze → Silver →
Gold). PostgreSQL is the simulated operational source, Debezium and Kafka
capture change-data-capture (CDC) events, and Spark materializes Iceberg tables
in SeaweedFS. Airflow schedules the transformation chain, while a Spark Thrift
Server provides a single SQL endpoint for the two user interfaces: Streamlit
(the primary application) and Superset (the deep-dive dashboard layer).

### 1.2 End-to-End Data Flow

1. **Load** — `loader` hydrates PostgreSQL incrementally with
   `scripts/live_stream_loader.py`: one interleaved node/pod row per cycle,
   committed per row (upsert by primary key) so Debezium sees each WAL change.
   Both tables use `REPLICA IDENTITY FULL` so Debezium can emit complete
   before/after images. `scripts/load_all.py` remains a manual bulk fallback.
2. **Capture** — `connect-init` registers the `pg-connector` Debezium connector
   automatically; Debezium Connect tails PostgreSQL logical replication and
   publishes bare JSON envelopes to Kafka topics
   `pgserver.public.openb_node` and `pgserver.public.openb_pod`.
3. **Bronze** — `streaming_bronze.py` reads both topics with Spark Structured
   Streaming and appends the raw envelopes to
   `lakehouse.bronze.raw_gpu_nodes` / `lakehouse.bronze.raw_gpu_pods` using the
   `availableNow` micro-batch trigger. Checkpoints live under
   `s3a://lakehouse-checkpoints/`. It runs as the first (`bronze`) task of the
   `silver_to_gold` DAG and remains runnable manually via `make bronze`.
4. **Silver** — `silver_build.py` parses the envelopes, deterministically
   de-duplicates CDC events, and produces `dim_nodes`, `dim_gpu_models`,
   `fct_pods`, and the normalized bridge table
   `bridge_pod_allowed_gpu_models`.
5. **Gold** — `gold_build.py` derives three serving marts:
   scheduling eligibility, supply-versus-demand, and FinOps cost attribution.
   Each run appends one snapshot identified by a `window_ts`.
6. **Quality gate** — `dq_gate.py` validates Silver invariants and the Gold
   FinOps no-double-count invariant. It is an Airflow task and a standalone
   `make` target.
7. **Serve** — `spark-thrift` exposes the Iceberg catalog at
   `hive://spark-thrift:10000/lakehouse`. Streamlit queries it through a raw
   PyHive connection; Superset reaches it through its SQLAlchemy/PyHive
   dialect. Both read the same Iceberg tables.
8. **ML** — `notebooks/02_ml_pod_failure.ipynb` reads Silver `fct_pods`,
   trains three Spark MLlib classifiers with `CrossValidator`, logs every run
   to MLflow (`http://mlflow:5000`), and registers the best as
   `pod_failure_classifier` in stage `Production`. The `mlflow-serving`
   container serves predictions at `http://mlflow-serving:5001/invocations`
   to the Streamlit **ML Predict** page.
9. **Share** — `spark/export_assets.py` writes CSV/YAML extracts into
   `exports/`; `opencloud/export_gold.py` refreshes only the three Gold CSVs
   through the Thrift Server. Both feed the optional Nextcloud WebDAV sync.

### 1.3 Core Design Invariants

- **One row per pod** in `fct_pods`; the Silver MERGE is keyed on `pod_name`.
- **No fabricated pod-to-node placement.** The trace does not carry a node
  assignment; the model therefore never fans a pod out across nodes in a fact
  table.
- **No double-counted cost.** Multi-model pods split cost with
  `share_factor = 1/N`; per-pod shares always sum to `1.0`.
- **Snapshot semantics.** Gold tables accumulate one snapshot per pipeline
  run; every consumer must pin to `MAX(window_ts)` (or deliberately compare
  windows) to avoid summing the same pod repeatedly.
- **All trace timestamps are seconds.** No millisecond conversion is applied
  to `creation_time`, `scheduled_time`, or `deletion_time`. These values are
  trace-relative offsets, not Unix wall-clock epochs; only Gold `window_ts` is
  a real pipeline timestamp.
- **Filters are defensive.** Empty sidebar selections add no predicate, so the
  generated `WHERE` clause defaults to `1=1`; a date filter is applied only
  when the queried table exposes a real timestamp column.
- **ML serving contract.** The notebook writes
  `exports/reports/ml_input_schema.json` (also copied to
  `s3a://lakehouse-warehouse/ml/input_schema.json`) with the exact serving
  column order. Predictions use the `Production` stage of
  `pod_failure_classifier`, pinned to MLflow `2.17.2`, and return the class
  label plus both class probabilities.

---

## 2. System Architecture

### 2.1 Container Roles

| Service | Image | Responsibility | Host port |
|---|---|---|---|
| `postgres` | `postgres:16` | Operational source; logical WAL; `openb_node` / `openb_pod` | 5432 |
| `loader` | local build | Incremental streaming CSV → PostgreSQL loader (`live_stream_loader.py`); `load_all.py` is a manual bulk fallback | — |
| `kafka` | `confluentinc/cp-kafka:7.5.0` | KRaft broker for CDC topics | 9092 |
| `debezium-connect` | `quay.io/debezium/connect:2.7.4.Final` | PostgreSQL logical-replication connector | 8083 |
| `connect-init` | `curlimages/curl:latest` | One-shot automatic Debezium `pg-connector` registration | — |
| `redpanda-console` | `docker.redpanda.com/redpandadata/console:v2.4.6` | Live Kafka/CDC topic browser | 8086 |
| `seaweedfs` | `chrislusf/seaweedfs` | S3 gateway + master/volume/filer (`weed mini`) | 8333, 9333, 8080, 8888 |
| `spark` | custom `gpu-lakehouse-spark:3.5` | Batch/streaming Spark jobs, notebooks | 8081 (UI), 7077 |
| `airflow` | custom `apache/airflow:2.9.3-python3.11` | Scheduler + web UI; LocalExecutor | 8082 → 8080 |
| `spark-thrift` | same Spark image | Hive/Spark Thrift endpoint for BI tools | 10000 |
| `mlflow` | custom `python:3.11-slim` | MLflow tracking server, model registry, artifact proxy; Postgres `mlflow_meta`; volume `mlflow_artifacts` | 5000 |
| `mlflow-serving` | custom from `gpu-lakehouse-spark:3.5` | Waits for Production `pod_failure_classifier`; serves `/invocations` | 5001 |
| `superset` | custom `apache/superset:3.1.3` | Deep-dive dashboards | 8088 |
| `streamlit` | custom `python:3.11-slim` | Primary user application | 8501 |
| `nextcloud` | `nextcloud:29-apache` | WebDAV sharing of `exports/` | 8085 |

The Spark image is the shared runtime for Bronze, Silver, Gold, DQ, exports,
and the Thrift server. It contains the Iceberg runtime, `hadoop-aws`, and the
AWS SDK bundle, and configures path-style S3 access to SeaweedFS.

### 2.2 Architecture Diagram

```mermaid
flowchart LR
    subgraph Source
        CSV["cluster-trace-gpu-v2023 CSV"]
        PG[("PostgreSQL 16<br/>openb_node / openb_pod")]
        CSV -->|"live_stream_loader.py<br/>row-by-row commit"| PG
    end

    subgraph Ingestion
        PG -->|"logical WAL<br/>REPLICA IDENTITY FULL"| DBZ["Debezium Connect 2.7"]
        CI["connect-init"] -.->|"registers pg-connector"| DBZ
        DBZ --> KAFKA[("Kafka (cp-kafka 7.5.0, KRaft)<br/>pgserver.public.openb_node<br/>pgserver.public.openb_pod")]
    end

    subgraph Lakehouse
        KAFKA --> BRONZE["Bronze stream<br/>Spark availableNow"]
        BRONZE --> S3[("SeaweedFS S3<br/>lakehouse-warehouse<br/>lakehouse-checkpoints")]
        S3 --- ICE["Apache Iceberg<br/>bronze / silver / gold"]
    end

    subgraph Orchestration
        AIRFLOW["Airflow 2.9<br/>silver_to_gold DAG"] --> BRONZETASK["streaming_bronze.py"]
        AIRFLOW --> SILVER["silver_build.py"]
        AIRFLOW --> DQGATE["dq_gate.py"]
        AIRFLOW --> GOLD["gold_build.py"]
        BRONZETASK --> ICE
        SILVER --> ICE
        DQGATE --> ICE
        GOLD --> ICE
    end

    subgraph Serving
        ICE --> THRIFT["Spark Thrift Server<br/>:10000"]
        THRIFT --> STREAMLIT["Streamlit :8501<br/>primary UI"]
        THRIFT --> SUPERSET["Superset :8088<br/>deep-dive dashboards"]
        SUPERSET -.->|"embedded iframes"| STREAMLIT
        ICE --> EXPORT["export_assets.py"]
        THRIFT --> EXPORTGOLD["export_gold.py"]
        EXPORT --> NC["Nextcloud :8085<br/>WebDAV /exports"]
        EXPORTGOLD --> NC
        ICE -->|"Silver fct_pods"| MLN["02_ml_pod_failure.ipynb<br/>Spark MLlib CrossValidator"]
        MLN --> MLF["MLflow :5000<br/>tracking + registry"]
        MLF --> MLS["mlflow-serving :5001<br/>models:/.../Production"]
        MLS --> STREAMLIT
    end
```

### 2.3 Orchestration and Query Plane

- **Airflow DAG `silver_to_gold`** runs every 15 minutes
  (`schedule="*/15 * * * *"`, `catchup=False`, `max_active_runs=1`).
  Dependency chain: `bronze → silver → dq_gate → gold`. The `bronze` task runs
  `streaming_bronze.py --prefix pgserver --bootstrap kafka:29092`; the `gold`
  task runs `gold_build.py` followed by `dq_gate.py --require-gold`, so the
  FinOps invariant is enforced on the snapshot just written. Tasks shell out to
  `spark-submit --master 'local[*]'`.
- **Spark Thrift Server** uses the same Iceberg catalog configuration as the
  batch jobs. PyHive connects with
  `hive://spark-thrift:10000/lakehouse`. An empty namespace
  `lakehouse.lakehouse` is created at startup so PyHive's `USE lakehouse`
  issued from the URI succeeds while `spark.sql.defaultCatalog=lakehouse`
  resolves two-part dataset names such as `gold.finops_gpu_cost_attribution`.
- **Superset** stores metadata in `superset_meta` on the shared PostgreSQL
  instance. The bootstrap script uses the Superset ORM (not the REST API) to
  create the "Spark SQL" database, three Gold datasets, one table chart per
  dashboard, and three published dashboards. Charts are linked through the
  dashboard's `slices` relationship; `position_json` is intentionally not
  written, so a chart may need to be dragged onto the canvas once in the
  dashboard editor.
- **Streamlit** uses a cached raw PyHive connection (`get_connection()`) and a
  single cached `query(sql, params)` function (60-second TTL). Named `:p_*`
  filter placeholders are normalized to PyHive `%s` placeholders before
  `pd.read_sql()`. The app also embeds the Superset dashboards as iframes.

### 2.4 Storage Layout

| Location | Contents |
|---|---|
| `s3a://lakehouse-warehouse/iceberg/` | Iceberg warehouse for `lakehouse.bronze`, `.silver`, `.gold` |
| `s3a://lakehouse-checkpoints/` | Structured Streaming checkpoints |
| `s3a://lakehouse-bronze\|silver\|gold/` | Provisioned layer buckets for organized exports/extracts |
| `s3a://lakehouse-warehouse/ml/input_schema.json` | Exact serving input column order published by the notebook |
| Postgres `mlflow_meta` | MLflow experiment/run metadata and model registry |
| Docker volume `mlflow_artifacts` | MLflow artifact store (`/mlflow/artifacts`) behind the `mlflow-artifacts:/` proxy |
| `./exports/` | Host-visible artifacts (CSV, YAML, SQL, PNG, `reports/ml_input_schema.json`) |

Iceberg tables use format version 2 and a Hadoop catalog named `lakehouse`.
All tables are addressed as `<catalog>.<namespace>.<table>`, e.g.
`lakehouse.gold.finops_gpu_cost_attribution`.

---

## 3. Medallion Data Pipeline

### 3.1 Bronze Layer — Immutable CDC Events

**Objective:** preserve the raw change stream exactly as received, so that
every downstream result is reproducible and auditable.

`spark/streaming_bronze.py` subscribes to the two Debezium topics with
`startingOffsets=earliest` and `failOnDataLoss=false`. Each record is stored
with Kafka metadata:

| Column | Type | Meaning |
|---|---|---|
| `kafka_key` | string | Kafka message key (primary key of the source row) |
| `kafka_value` | string | Raw Debezium JSON envelope |
| `topic` | string | `pgserver.public.openb_node` or `pgserver.public.openb_pod` |
| `partition` | int | Kafka partition |
| `offset` | bigint | Kafka offset |
| `kafka_ts` | timestamp | Broker timestamp |
| `ingest_ts` | timestamp | Processing timestamp |

Key properties:

- **Append-only.** No events are updated or deleted in Bronze.
- **Micro-batch, not continuous.** `trigger(availableNow=True)` drains
  currently available offsets, then terminates.
- **Resumable.** Checkpoints are separated per topic
  (`bronze_nodes`, `bronze_pods`) under `s3a://lakehouse-checkpoints/`.
- **Delete events retained.** Debezium `op='d'` events are kept as raw rows
  (the before-image carries the deleted record).
- **Sparse envelopes.** Debezium is configured with
  `schemas.enable=false`, so the payload is the bare
  `{before, after, source, op, ts_ms}` object, not a `{schema, payload}`
  wrapper.

The Bronze verification report prints row counts, min/max offsets, and the
distribution of `$.op` values per table.

### 3.2 Silver Layer — Cleansing, De-duplication, Normalization

`spark/silver_build.py` converts Bronze into four conformed tables.

#### 3.2.1 Envelope Parsing and Event Ordering

For each raw row, the job parses the Debezium envelope and derives:

- `event_op` — `c` (create), `u` (update), `d` (delete), or `r` (snapshot).
- `event_ts_ms` — `source.ts_ms`, falling back to envelope `ts_ms`.
- `lsn`, `tx_id`, `offset`, `partition`, `ingest_ts` — tie-breakers.
- `rec` — the after-image, except for deletes, which use the before-image so
  deleted pods survive as one historical row.

De-duplication is two-stage and deterministic:

1. **Stage 1:** partition by `(primary key, event_ts_ms)` and keep one row.
   This collapses exact retries emitted with the same transaction timestamp.
2. **Stage 2:** partition by primary key and keep the latest row ordered by
   `event_ts_ms DESC, lsn DESC, tx_id DESC, offset DESC, ingest_ts DESC`.

`fct_pods` is then `MERGE`d 1:1 on `pod_name`. Before the MERGE the job
asserts there are zero duplicate `pod_name` rows. `dim_nodes` is MERGE'd on
`node_sn`; `dim_gpu_models` is MERGE'd on `gpu_model`. The bridge table is
fully derived and is rebuilt with `INSERT OVERWRITE` each run, so a shrinking
allowed-model set cannot leave stale pairs.

#### 3.2.2 GPU-Spec Classification

`spark/gpu_spec.py` implements the constraint parser used by Silver and the
DQ gate. Inputs are `num_gpu` and the raw `gpu_spec` string.

| `num_gpu` | `gpu_spec` | Result | `allowed_models` | Example |
|---|---|---|---|---|
| `0` | null/empty | `CPU_ONLY` | `[]` | CPU-only batch pod |
| `>=1` | null/empty | `ANY_GPU` | all distinct models from `dim_gpu_models` | Unspecific GPU request |
| `>=1` | `A100` | `PINNED_SINGLE` | `[A100]` | One explicit model |
| `>=1` | ` a100 \| A100 ` | `PINNED_SINGLE` | `[A100]` | Case/whitespace normalization |
| `>=1` | `A100\|V100M32` | `MULTI_SPEC` | `[A100, V100M32]` | Two explicit models |
| `>=1` | `T4\|P100\|T4` | `MULTI_SPEC` | `[P100, T4]` | De-duplicated tokens |

Normalization rules: trim, uppercase, split on `|`, drop empty tokens,
de-duplicate, and sort. `effective_gpu_units` always equals `num_gpu`;
`allowed_model_count` is the size of the allowed-model set.

The parser has a six-case self-test (`python spark/gpu_spec.py`) that is also
exercised by the test suite.

#### 3.2.3 Derived Metrics

All trace timestamps are interpreted as **seconds**:

- `queue_wait_sec = scheduled_time − creation_time` when
  `scheduled_time > 0` and `creation_time` is present.
- `run_duration_sec = deletion_time − scheduled_time` when both are `> 0`.

Otherwise the metric is `NULL`. This deliberately preserves the distinction
between "not scheduled" and "scheduled/ran for zero seconds"; Gold treats
`NULL` duration as zero GPU-hours.

#### 3.2.4 Silver Tables and Grain

| Table | Grain | Notes |
|---|---|---|
| `lakehouse.silver.dim_nodes` | one row per `node_sn` | `gpu_count`, `gpu_model`, `is_gpu_node = gpu_count > 0` |
| `lakehouse.silver.dim_gpu_models` | one row per model | distinct non-null models from GPU nodes |
| `lakehouse.silver.fct_pods` | one row per `pod_name` | latest CDC state, including deletes |
| `lakehouse.silver.bridge_pod_allowed_gpu_models` | one row per `(pod_name, gpu_model)` | only `PINNED_SINGLE` / `MULTI_SPEC` with `num_gpu > 0` |

The original `gpu_milli` column is retained in PostgreSQL as an approved
schema extension but is not propagated to Silver, because the analytical
model uses `num_gpu` as the allocatable GPU unit.

#### 3.2.5 Silver Invariants

`silver_build.py` verifies:

- `fct_pods` row count equals the number of distinct pod names observed in
  Bronze.
- No duplicate `pod_name` exists in `fct_pods`.
- The bridge contains no rows for `ANY_GPU`, `CPU_ONLY`, or `num_gpu = 0`.
- Per-pod bridge cardinality matches `allowed_model_count`:
  `COUNT(bridge rows per pod) = fct_pods.allowed_model_count`. The same check
  is repeated by the DQ gate.

### 3.3 Gold Layer — Business Logic

`spark/gold_build.py` derives three marts. Every run computes a `window_ts`
equal to the pipeline run timestamp truncated to the minute. Writes are
`MERGE`s keyed on the natural key plus `window_ts`, so a retry within the same
minute updates that snapshot rather than duplicating it.

#### 3.3.1 Demand Classes

| `gpu_constraint_type` | `demand_class` | Interpretation |
|---|---|---|
| `PINNED_SINGLE` | `PINNED` | Pod must run on exactly one named model |
| `MULTI_SPEC` | `FLEXIBLE` | Pod accepts any one of several named models |
| `ANY_GPU` | `ANY_GPU` | Pod accepts any GPU model |
| `CPU_ONLY` | `CPU_ONLY` | No GPU demand |

#### 3.3.2 Scheduling Eligibility

`lakehouse.gold.pod_scheduling_eligibility` answers: *given the current node
inventory, how many nodes could host this pod?*

- **PINNED / FLEXIBLE:** join `fct_pods → bridge` on `pod_name`, then join
  `dim_nodes` on `gpu_model`, `gpu_count >= num_gpu`, and node CPU/memory
  capacity at least the pod request. Candidate nodes across all allowed
  models are unioned and counted with `COUNT(DISTINCT node_sn)`.
- **ANY_GPU:** join all GPU nodes with sufficient GPU count and CPU/memory.
- **CPU_ONLY:** join any node with sufficient CPU/memory (GPU nodes are
  allowed).

`candidate_node_count` is coalesced to `0`; `is_eligible` is
`candidate_node_count > 0`. The table has exactly one row per pod per window.
Candidate counts are aggregate cardinalities; the pod fact is never fanned
out.

#### 3.3.3 Supply versus Demand

`lakehouse.gold.gpu_pool_supply_vs_demand` is computed per GPU model:

- `total_nodes` — distinct GPU nodes of that model.
- `total_gpu_capacity` — sum of `gpu_count` for those nodes.
- `pinned_demand_pods` / `pinned_demand_gpus` — distinct PINNED pods and their
  requested GPUs, joined through the bridge to the model.
- `flexible_demand_pods` / `flexible_demand_gpus` — MULTI_SPEC demand per
  allowed model, plus ANY_GPU demand allocated proportionally.

ANY_GPU demand is allocated once across models in proportion to each model's
share of total GPU capacity:

```text
any_demand_on_model = any_total_demand × (model_capacity / total_capacity)
```

This prevents ANY_GPU demand from being counted in full against every model.
Values are rounded to integers. `utilization_ratio` is:

```text
utilization_ratio = (pinned_demand_gpus + flexible_demand_gpus)
                    / total_gpu_capacity
```

Because demand is the cumulative set of pods in the trace (not an
instantaneous queue), a ratio above `1.0` flags **structural
oversubscription across the trace**, not a point-in-time overload.

#### 3.3.4 FinOps Cost Attribution

`lakehouse.gold.finops_gpu_cost_attribution` assigns a monetary cost to every
non-CPU pod.

GPU-hours:

```text
gpu_hours = num_gpu × run_duration_sec / 3600      (NULL or negative → 0)
```

Cost rates (USD per GPU-hour):

| Model | Rate | Model | Rate |
|---|---|---|---|
| `A100` | 2.50 | `P100` | 1.00 |
| `V100M32` | 1.50 | `G2` | 1.00 |
| `V100M16` | 1.50 | `G3` | 1.00 |
| `T4` | 0.50 | `A10` | 1.20 |

Attribution rules:

| Constraint | Rows emitted | `gpu_model` | `share_factor` |
|---|---|---|---|
| `PINNED_SINGLE` | 1 | the pinned model | `1.0` |
| `MULTI_SPEC` | one per allowed model (`N`) | each allowed model | `1/N` |
| `ANY_GPU` | 1 | synthetic `ANY_GPU_POOL` | `1.0` |
| `CPU_ONLY` | 0 | — | — |

`cost_usd = gpu_hours × rate × share_factor`.

The `ANY_GPU_POOL` rate is the arithmetic mean of the rates of the GPU models
actually present in `dim_gpu_models` (falling back to all configured rates if
none are present). On the reference data the present models average to
**1.10 USD/GPU-hour**.

Gold assertions check that eligibility has one row per pod, supply has one row
per present model, FinOps has `bridge rows + ANY_GPU pods` rows, every pod's
shares sum to `1.0`, attributed cost equals `gpu_hours × blended rate`, no
negative values exist, no `CPU_ONLY` pod leaks into FinOps, and every non-CPU
pod is covered.

#### 3.3.5 Data-Quality Gate

`spark/dq_gate.py` always validates Silver and validates Gold when a snapshot
exists. The DAG runs it after Silver (Gold optional) and again after Gold with
`--require-gold`. Checks include:

- Silver tables are non-empty; pod phases are in
  `{Pending, Running, Succeeded, Failed, Unknown}`; durations are
  non-negative; `fct_pods` is unique on `pod_name`; the bridge has no orphan
  pods, no non-explicit rows, and no duplicate `(pod_name, gpu_model)` pairs.
- Gold FinOps rows have non-null, non-negative cost/GPU-hours; per-pod,
  per-window `SUM(share_factor) = 1`; every `gpu_model` has a configured rate;
  attributed cost equals the blended real cost; `CPU_ONLY` pods are excluded.
- Eligibility and supply are unique on `(pod_name, window_ts)` and
  `(gpu_model, window_ts)` respectively.

The gate exits non-zero if any check fails.

---

## 4. Table Relationships and Data Model

### 4.1 Why There Is No Direct Pod-to-Node Join

The source trace describes **what pods requested**, not **where they ran**.
`openb_pod` contains `num_gpu` and `gpu_spec`, but no `node_sn`, hostname, or
node identifier. The only link between the two domains is the GPU **model
constraint**: a pod either names one model, names several acceptable models,
accepts any GPU, or requests no GPU.

There are therefore two tempting but incorrect designs:

1. **Fabricate a placement.** Pick an arbitrary matching node for each pod.
   This invents facts that the trace does not contain and makes every
   per-node utilization or cost figure indefensible.
2. **Fan the pod out across all matching nodes.** Join each pod to every node
   that could host it. This multiplies pod rows by the number of candidates,
   corrupts pod counts, and double-counts GPU-hours and cost.

The implemented model avoids both. It stores the **constraint** as a
normalized bridge table and computes **candidate sets** only as aggregates
(`COUNT(DISTINCT node_sn)`), never as expanded fact rows. This preserves the
correct grain of `fct_pods` (one row per pod) and makes the assumption
explicit: eligibility and supply are *capability-based estimates*, not
observed placements.

### 4.2 The Bridge Table: One-to-Many from Pods to Allowed Models

`lakehouse.silver.bridge_pod_allowed_gpu_models` normalizes the array-like
`gpu_spec` constraint:

| Column | Meaning |
|---|---|
| `pod_name` | Foreign key to `fct_pods.pod_name` |
| `gpu_model` | One allowed model |
| `allowed_model_count` | `N`, the number of models allowed for that pod |

Cardinality:

- `PINNED_SINGLE` pod → exactly **1** bridge row.
- `MULTI_SPEC` pod → **N** bridge rows, one per distinct allowed model.
- `ANY_GPU` and `CPU_ONLY` pods → **0** bridge rows by design. `ANY_GPU`
  eligibility is evaluated directly against all GPU nodes; `CPU_ONLY` against
  any node with capacity.

Thus the relationship is:

```text
fct_pods (1) ──── (0..N) bridge_pod_allowed_gpu_models
```

The `(pod_name, gpu_model)` pair is unique. Gold always joins the bridge back
to `fct_pods` on `pod_name`; it never treats bridge rows as independent pods.

### 4.3 How the Bridge Connects to `dim_nodes`

There is **no stored foreign key** from the bridge to `dim_nodes`. The
connection is a *capability predicate* evaluated at query time:

```text
candidate node n for pod p and bridge row b:

  n.gpu_model   = b.gpu_model
  n.gpu_count  >= p.num_gpu
  n.cpu_milli  >= p.cpu_milli
  n.memory_mib >= p.memory_mib
```

`dim_nodes` is a pure dimension: one row per physical node, with
`gpu_count`, `gpu_model`, CPU, and memory. For a given bridge row, many nodes
may satisfy the predicate; the eligible candidate count is the number of
distinct nodes over the union of all allowed models. This makes the bridge ↔
nodes relationship conceptually **many-to-many on model**, but it is never
materialized row-by-row in a fact table.

`dim_gpu_models` is derived from `dim_nodes` and lists the models for which
capacity exists. It is used to expand `ANY_GPU` constraints and to compute the
synthetic `ANY_GPU_POOL` cost rate.

### 4.4 Entity-Relationship Diagram

```mermaid
erDiagram
    FCT_PODS ||--o{ BRIDGE_POD_ALLOWED_GPU_MODELS : "pod_name"
    DIM_GPU_MODELS ||--o{ BRIDGE_POD_ALLOWED_GPU_MODELS : "gpu_model"
    DIM_NODES }o--o{ BRIDGE_POD_ALLOWED_GPU_MODELS : "model + capacity predicate"
    FCT_PODS ||--o{ GOLD_ELIGIBILITY : "pod_name per window"
    FCT_PODS ||--o{ GOLD_FINOPS : "pod_name per model/window"
    DIM_NODES ||--o{ GOLD_SUPPLY : "capacity per model/window"

    FCT_PODS {
        string pod_name PK
        int cpu_milli
        int memory_mib
        int num_gpu
        string gpu_spec_raw
        string gpu_constraint_type
        int effective_gpu_units
        int allowed_model_count
        string qos
        string pod_phase
        bigint creation_time
        bigint scheduled_time
        bigint deletion_time
        bigint queue_wait_sec
        bigint run_duration_sec
        string event_op
    }

    BRIDGE_POD_ALLOWED_GPU_MODELS {
        string pod_name FK
        string gpu_model FK
        int allowed_model_count
    }

    DIM_NODES {
        string node_sn PK
        int cpu_milli
        int memory_mib
        int gpu_count
        string gpu_model
        boolean is_gpu_node
    }

    DIM_GPU_MODELS {
        string gpu_model PK
    }

    GOLD_ELIGIBILITY {
        string pod_name FK
        string gpu_constraint_type
        string demand_class
        int allowed_model_count
        int candidate_node_count
        boolean is_eligible
        timestamp window_ts
    }

    GOLD_FINOPS {
        timestamp window_ts
        string pod_name FK
        string gpu_model
        string qos
        string demand_class
        double gpu_hours
        double cost_usd
        double share_factor
    }

    GOLD_SUPPLY {
        string gpu_model FK
        timestamp window_ts
        int total_nodes
        int total_gpu_capacity
        int pinned_demand_gpus
        int flexible_demand_gpus
        double utilization_ratio
    }
```

### 4.5 Relationship Summary

| Relationship | Key | Cardinality | Implementation |
|---|---|---|---|
| `fct_pods` → bridge | `pod_name` | 1 : 0..N | Bridge rows only for explicit-spec, GPU-requesting pods |
| bridge → `dim_nodes` | `gpu_model` + capacity | N : M (conceptual) | Join predicate in Gold eligibility/supply |
| `dim_nodes` → `dim_gpu_models` | `gpu_model` | N : 1 | Distinct GPU models from GPU nodes |
| `fct_pods` → Gold eligibility | `pod_name`, `window_ts` | 1 : 1 per window | MERGE key `(pod_name, window_ts)` |
| `fct_pods` → Gold FinOps | `pod_name`, `gpu_model`, `window_ts` | 1 : 0..N per window | MERGE key `(window_ts, pod_name, gpu_model)` |
| `dim_nodes` → Gold supply | `gpu_model`, `window_ts` | N : 1 per window | MERGE key `(gpu_model, window_ts)` |

---

## 5. Analytics and Visualizations

### 5.1 Business Meaning of the Gold Tables

| Gold table | Business question | Unit of analysis |
|---|---|---|
| `finops_gpu_cost_attribution` | What did each pod/model/QoS cost? | One row per pod per attributed model per snapshot |
| `pod_scheduling_eligibility` | Could the cluster place this pod? How many nodes qualify? | One row per pod per snapshot |
| `gpu_pool_supply_vs_demand` | Is each GPU model oversubscribed? | One row per model per snapshot |

### 5.2 The `share_factor` Logic: Avoiding Double Counting

A multi-spec pod may run on any one of several models, but it consumes its
GPUs only once. If the pipeline emitted the full pod cost against every
allowed model, total spend would be inflated by a factor of `N`.

The FinOps table therefore emits `N` rows for a multi-spec pod and assigns
each row `share_factor = 1/N`. Cost is computed as:

```text
cost_usd = gpu_hours × model_rate × share_factor
```

Example: a pod requests 2 GPUs, runs 3 hours, and accepts `A100` or `T4`:

| Row | GPU-hours | Rate | Share | Cost |
|---|---|---|---|---|
| `A100` | 6.0 | 2.50 | 0.5 | 7.50 |
| `T4` | 6.0 | 0.50 | 0.5 | 1.50 |
| **Total** | | | **1.0** | **9.00** |

The total equals `6 × mean(2.50, 0.50) = 9.00`: the pod's blended expected
cost. Summing `cost_usd` over all rows for a pod always yields its true cost,
because `SUM(share_factor) = 1.0`. This invariant is enforced in
`gold_build.py` and independently in `dq_gate.py` (grouped by `window_ts`).

Special cases:

- **PINNED_SINGLE:** one row, share `1.0`, exact model rate.
- **ANY_GPU:** one synthetic `ANY_GPU_POOL` row, share `1.0`, rate equal to
  the mean of present model rates.
- **CPU_ONLY:** no rows; there is no GPU spend to attribute.

### 5.3 Streamlit — Primary Application (`http://localhost:8501`)

The home page (`streamlit/app.py`) shows four KPIs and navigation:

- **Total pods** — `COUNT(DISTINCT pod_name)` from Silver `fct_pods`; this is a
  global fleet count and deliberately ignores sidebar filters.
- **Average queue wait** — `AVG(queue_wait_sec)` from Silver `fct_pods` where
  the value is not null; also global.
- **Total GPU-hours** — `SUM(gpu_hours)` from the latest Gold FinOps snapshot,
  respecting the `gpu_model`, `qos`, and `window_ts` date filters.
- **Total spend** — `SUM(cost_usd)` from the same latest FinOps snapshot.
- **Last pipeline run** — `MAX(window_ts)` from Gold.

Gold KPIs pin to `MAX(window_ts)` so accumulated snapshots are never summed.
Every page shares a sidebar filter block (`gpu_model`, `qos`, `pod_phase`,
`gpu_constraint_type`, date range), a "Last refreshed HH:MM:SS" caption, and a
"Refresh data" button that clears the query cache.

Sidebar option queries use `SELECT DISTINCT <column> AS v FROM <table> WHERE
<column> IS NOT NULL ORDER BY v` and are wrapped in `query(...)` so a failing
source table cannot crash the page. Empty selections are omitted entirely, so
the generated predicate defaults to `1=1`; no `IN (NULL)` or `IN ()` is ever
emitted. The date range is applied only where the table exposes a real
timestamp (`window_ts`), never to Silver `creation_time`.

| Page | What it shows | Why it matters |
|---|---|---|
| **1. FinOps** | Spend KPIs; spend by model (bar); spend by QoS (pie); cost over relative pod creation day (area); top 20 pods by cost; share-factor audit table and flexible-pod detail rows | Identifies expensive models/QoS and spend concentration; the audit table proves no pod is double-counted |
| **2. Scheduling** | Pod-phase distribution; queue-wait histogram; run-duration box plot by QoS; P50/P95 queue wait by QoS | Exposes queue bottlenecks and QoS-level latency; reveals failed/pending share of the fleet |
| **3. Pool Supply vs Demand** | Grouped bars of capacity vs pinned vs flexible demand per model; utilization-ratio heatmap across pipeline runs | Flags structurally oversubscribed GPU models and tracks how pressure evolves between runs |
| **4. Eligibility** | Candidate-node histogram; demand-class distribution; eligibility rate per allowed GPU model | Shows whether pending work is placeable; highlights model/capacity gaps |
| **5. ML Predict** | Existing-pod lookup and manual feature form; calls MLflow serving `/invocations`; compares recent MLflow runs | Turns the model registry into an interactive pod failure-risk tool with class probabilities |
| **6. Superset Embedded** | Three 900px Superset dashboards embedded as iframes, with captions | Provides a single entry point to the deep-dive layer while stating that interactive filters live in Superset |

Filter scope by page:

- **FinOps** applies `gpu_model`, `qos`, and the `window_ts` date range to Gold.
- **Scheduling** applies only `qos`. Silver has no `gpu_model`, and its
  `creation_time` is a trace-relative offset rather than a wall-clock epoch, so
  the page deliberately applies no date filter and always queries
  `silver.fct_pods` with `1=1` when no QoS is selected.
- **Pool Supply vs Demand** applies `gpu_model` and the `window_ts` date range
  to Gold; the heatmap deliberately spans all pipeline runs.
- **Eligibility** applies `gpu_constraint_type` and the `window_ts` date range
  to Gold; the per-model chart additionally joins the Silver bridge.
- **ML Predict** reads Silver `fct_pods` for pod lookup, reads
  `exports/reports/ml_input_schema.json` for the serving column order, and
  calls `http://mlflow-serving:5001/invocations`; it also queries MLflow at
  `http://mlflow:5000` for recent runs. Sidebar Gold filters do not restrict
  the prediction form.

The FinOps "cost over time" chart joins the latest FinOps snapshot to Silver
`fct_pods` on `pod_name` and groups by `to_date(creation_time)`. Because
`creation_time` is a relative trace offset, the x-axis is a relative workload
day index, not a calendar date. For actual pipeline-run history, use
`window_ts` (for example, the Pool page heatmap).

### 5.4 Superset — Deep-Dive Dashboards (`http://localhost:8088`)

The bootstrap script (`superset/bootstrap_superset.py`) runs inside the
Superset container after the app is healthy. It uses the Superset ORM, not the
REST API, so CSRF tokens and anonymous-user ownership are not involved:

1. Create or reuse the `Spark SQL` database with URI
   `hive://spark-thrift:10000/lakehouse`.
2. Create or reuse one dataset per Gold table, in schema `gold`, owned by the
   admin user.
3. Create or reuse one table chart per dashboard, owned by the admin user.
4. Create or reuse three published dashboards, owned by the admin user, and
   append each chart to `dashboard.slices`.

No `position_json` is written. The chart is formally linked to the dashboard,
but its tile must be dragged onto the canvas once in the Superset dashboard
editor. This avoids the brittle hand-written layout that previously left
dashboards blank.

| Dashboard | Slug | Dataset | Primary use |
|---|---|---|---|
| GPU FinOps Spend | `gpu-finops` | `finops_gpu_cost_attribution` | Model/QoS spend exploration, pod-level cost tables, share-factor inspection |
| Cluster Scheduling Health | `cluster-health` | `pod_scheduling_eligibility` | Candidate-node distribution, demand classes, eligibility rates |
| Pool Supply vs Demand | `pool-supply-demand` | `gpu_pool_supply_vs_demand` | Capacity versus pinned/flexible demand and utilization ratios |

Datasets are registered with two-part names (`gold.<table>`) because the
Thrift session defaults to the `lakehouse` catalog. Dashboards are published
and use `PUBLIC_ROLE_LIKE = "Gamma"` so the anonymous iframe embed works.
`TALISMAN_ENABLED = False` is a local development setting that allows the
Streamlit iframes; a shared deployment should replace it with an explicit
`frame-ancestors` allowlist. The admin credentials default to `admin/admin`
and are overridden with `SUPERSET_ADMIN_*`.

Note the division of responsibility: the Superset "Cluster Scheduling Health"
dashboard is built on **Gold eligibility**, whereas the Streamlit Scheduling
page is built on **Silver lifecycle metrics**. The two are complementary:
eligibility asks *can this pod be placed?*, while scheduling asks *how long
did it wait and how long did it run?*

### 5.5 Machine Learning — Pod Failure Prediction (`http://localhost:8501/ML_Predict`)

The ML pipeline reads `lakehouse.silver.fct_pods` and predicts whether a pod
ends in phase `Failed` (`label = 1` when `pod_phase = 'Failed'`, otherwise `0`;
the notebook documents the optional terminal-phase variant `Failed` vs
`Succeeded`).

- **Features:** numeric `cpu_milli`, `memory_mib`, `num_gpu`,
  `effective_gpu_units`, `allowed_model_count`, `queue_wait_sec` (coalesced to
  0), and `run_duration_sec` (coalesced to 0); categorical `qos` and
  `gpu_constraint_type`. Rows with null label or categoricals are dropped and
  remaining numeric gaps are filled with 0.
- **Candidates:** `LogisticRegression`, `RandomForestClassifier`, and
  `GBTClassifier`, each tuned with 3-fold `CrossValidator` against AUC:
  Logistic `regParam=[0.01, 0.1]` and `elasticNetParam=[0.0, 0.5]`; Random
  Forest `numTrees=[50, 100]` and `maxDepth=[5, 10]`; GBT
  `maxIter=[20, 40]` and `maxDepth=[3, 5]`. Preprocessing uses `StringIndexer`
  + `OneHotEncoder` and a `StandardScaler` over numeric features.
- **Tracking:** every candidate logs one run in experiment `gpu-pod-failure`
  with params and test AUC, accuracy, F1, weighted precision, and weighted
  recall. The best model by test AUC (F1 fallback) is registered as
  `pod_failure_classifier` in stage `Production`.
- **Serving model:** MLflow's built-in Spark pyfunc wrapper returns only the
  class label, so the notebook logs the Spark `PipelineModel` and registers a
  thin `mlflow.pyfunc` wrapper (`mlflow/pod_failure_model.py`) returning
  `prediction`, `failed_probability`, and `not_failed_probability`.
- **Payload contract:** `{"dataframe_split": {"columns": [...], "data":
  [[...]]}}` with the exact column order written to
  `exports/reports/ml_input_schema.json` and copied to
  `s3a://lakehouse-warehouse/ml/input_schema.json`.
- **Streamlit ML Predict page:** Section A loads an existing pod from Silver
  and fills the form; Section B submits a panel of manual features to
  `http://mlflow-serving:5001/invocations`; Section C lists recent MLflow runs
  from the experiment REST API for comparison.
- **Version note:** the stack pins MLflow `2.17.2` and stage `Production`. If
  upgraded to MLflow 3.x, use a registry alias such as `champion` consistently
  in the notebook, `mlflow/start_serving.sh`, and the Streamlit page.

### 5.6 Decision Support Value

- **Wasted or concentrated spend:** top-pod and per-model spend isolate the
  workloads and hardware classes that dominate the bill; the QoS breakdown
  shows whether best-effort or latency-sensitive work drives cost.
- **Queue bottlenecks:** queue-wait histograms and P50/P95 tables per QoS
  distinguish a broadly slow scheduler from a QoS-specific delay.
- **Oversubscription:** a supply-demand ratio above 1.0 for a model indicates
  that cumulative demand exceeds installed capacity; the per-run heatmap shows
  whether the gap is widening.
- **Eligibility gaps:** a high share of pods with zero candidate nodes points
  to an unsatisfiable constraint or insufficient CPU/memory, even when GPUs
  exist.
- **Accounting integrity:** the share-factor audit is a first-class product
  feature, not just a test; it lets an operator verify that reported spend
  equals the sum of real pod costs.

---

## 6. How to Run

### 6.1 Prerequisites

- Docker Engine with Docker Compose v2.
- The reference CSV files in `./data/` (see `data/README.md` for checksums).
- At least ~8 GB of free disk for images, Iceberg data, and volumes.
- Ports from the table below must be free (notably 8080 is used by SeaweedFS,
  so Airflow is mapped to 8082 and the Spark UI to 8081).

### 6.2 Configuration

```bash
cp .env.example .env
# edit .env: set strong passwords; the defaults are for local development only
```

All credentials are injected from `.env`. The SeaweedFS development IAM
(`seaweedfs/s3.json`) is aligned with `S3_ACCESS_KEY` / `S3_SECRET_KEY`.
`LIVE_LOAD_DELAY` controls the startup streaming hydration speed: `0.01`
hydrates the ~9,675 rows in roughly 1–2 minutes, while `0.3` is a slow live
demo for Redpanda Console.

### 6.3 Quick Start

```bash
# 1) Source database + incremental hydration + automatic connector registration
docker compose up -d postgres kafka debezium-connect connect-init loader

# 2) Manual bulk fallback only (not run automatically)
# docker compose run --rm loader python /app/scripts/load_all.py

# 3) Object storage and Spark
docker compose up -d seaweedfs
docker compose run --rm s3-init
docker compose up -d spark

# 4) Lakehouse builds
make bronze      # Kafka -> Bronze (availableNow)
make silver      # Bronze -> Silver
make gold        # Silver -> Gold
make dq          # DQ gate (Silver + current Gold)

# 5) Orchestration (optional for scheduled runs)
docker compose up -d airflow
make airflow-trigger   # trigger silver_to_gold immediately

# 6) Serving
docker compose up -d spark-thrift superset streamlit

# 7) ML (build, track/train headless, serve, refresh Streamlit)
docker compose build mlflow mlflow-serving
docker compose up -d mlflow
docker compose run --rm --entrypoint bash mlflow-serving -lc \
  "cd /opt/app && /opt/venv/bin/jupyter-nbconvert --to markdown --execute --stdout --ExecutePreprocessor.timeout=1800 notebooks/02_ml_pod_failure.ipynb"
docker compose up -d mlflow-serving
docker compose build streamlit
docker compose up -d --force-recreate streamlit

# 8) Sharing
docker compose up -d nextcloud
make exports
make sync-exports
make verify-opencloud
```

Alternatively, `docker compose up -d` starts the streaming hydration path:
`connect-init` registers `pg-connector`, then `loader` runs
`live_stream_loader.py` and exits after the incremental load. `load_all.py`
remains a manual bulk fallback (`docker compose run --rm loader python
/app/scripts/load_all.py`). `s3-init` is still a one-shot bucket setup job.

### 6.4 Ports and Credentials

| Service | URL / port | Local credentials |
|---|---|---|
| PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Debezium Connect | `http://localhost:8083` | — |
| Redpanda Console | `http://localhost:8086` | — |
| SeaweedFS S3 | `http://localhost:8333` | `S3_ACCESS_KEY` / `S3_SECRET_KEY` |
| SeaweedFS master / filer / volume | `9333` / `8080` / `8888` | — |
| Spark UI | `http://localhost:8081` | — |
| Airflow | `http://localhost:8082` | `admin` / `admin` (`AIRFLOW_ADMIN_*`) |
| Spark Thrift | `spark-thrift:10000` | — |
| MLflow | `http://localhost:5000` | — (`mlflow` container, Postgres `mlflow_meta`) |
| MLflow Serving | `http://localhost:5001` | — (`POST /invocations`) |
| Superset | `http://localhost:8088` | `admin` / `admin` (`SUPERSET_ADMIN_*`) |
| Streamlit | `http://localhost:8501` | — |
| Nextcloud | `http://localhost:8085` | `admin` / `admin` (`NEXTCLOUD_ADMIN_*`) |

Default credentials are development conveniences and must be changed outside
a trusted local environment.

### 6.5 Verification

```bash
make dq            # Silver + Gold invariants (exit non-zero on failure)
make thrift-query  # PyHive smoke test: row counts, total cost, top spenders
```

Expected dashboard URLs:

- `http://localhost:8088/superset/dashboard/gpu-finops/`
- `http://localhost:8088/superset/dashboard/cluster-health/`
- `http://localhost:8088/superset/dashboard/pool-supply-demand/`

The Streamlit application is at `http://localhost:8501`; its ML Predict page
calls MLflow serving, and its Superset Embedded page embeds the three
dashboards. After a new Airflow run, press **Refresh data** in the Streamlit
sidebar (or wait for the 60-second cache to expire) to read the new Gold
snapshot.

ML verification:

```bash
curl -fsS http://localhost:5000/health
curl -fsS http://localhost:5001/health
```

A ready serving endpoint returns `OK`; if `mlflow-serving` is still waiting,
run the notebook first so `pod_failure_classifier` has a `Production` version.

### 6.6 Operational Notes

- `docker compose down` stops containers but preserves volumes; do not use
  `down -v` unless you intend to destroy PostgreSQL, Kafka, SeaweedFS,
  Airflow, and Nextcloud state.
- `docker compose logs -f <service>` tails a component; `make ps` summarizes
  service health.
- Re-running `make gold` within the same minute updates the existing
  `window_ts` snapshot instead of adding a duplicate.
- `make exports` copies CSVs/YAML out of the Spark container (which runs as a
  non-root user) via `docker compose cp`, avoiding host bind-mount permission
  issues.
- The pipeline is a local development stack: plaintext Kafka/S3, default
  credentials, and `TALISMAN_ENABLED=False` in Superset. Harden these before
  any shared deployment.

### 6.7 ML Pipeline Commands and Notes

Build the MLflow server image and start tracking:

```bash
docker compose build mlflow mlflow-serving
docker compose up -d mlflow
```

Run the notebook headless (do not start `mlflow-serving` before a registered
model exists, because its entrypoint waits for stage `Production`):

```bash
docker compose run --rm --entrypoint bash mlflow-serving -lc \
  "cd /opt/app && /opt/venv/bin/jupyter-nbconvert --to markdown --execute --stdout --ExecutePreprocessor.timeout=1800 notebooks/02_ml_pod_failure.ipynb"
```

The one-off container uses the serving image (PySpark + MLflow + nbconvert)
and the mounted `notebooks`, `exports`, and `mlflow` directories. After the
notebook registers `pod_failure_classifier`, start serving and refresh
Streamlit:

```bash
docker compose up -d mlflow-serving
docker compose build streamlit
docker compose up -d --force-recreate streamlit
```

- MLflow server: `--backend-store-uri` points at Postgres `mlflow_meta`;
  `--default-artifact-root mlflow-artifacts:/` makes clients upload artifacts
  through the server, and `--artifacts-destination /mlflow/artifacts` stores
  them on the shared `mlflow_artifacts` volume.
- `mlflow-serving` runs `mlflow models serve -m models:/pod_failure_classifier/Production
  --env-manager=local` and exposes `POST http://localhost:5001/invocations`.
- If MLflow returns a 404 for the model, run the notebook or restart
  `mlflow-serving`; if Streamlit shows the fallback schema warning, check that
  `exports/reports/ml_input_schema.json` exists.
- MLflow is pinned to `2.17.2` (stage-based registry). For MLflow 3.x, switch
  all consumers to alias `champion`.

---

## Appendix A: Reference Data Profile

The bundled `cluster-trace-gpu-v2023` subset is expected to produce the
following reference profile. These values are used as acceptance expectations;
confirm them on a runtime host with `make dq` and the Silver/Gold reports.

| Metric | Expected value |
|---|---|
| `openb_node` rows | 1,523 |
| `openb_pod` rows | 8,152 |
| `silver.dim_nodes` | 1,523 |
| `silver.dim_gpu_models` | 7 (`A10`, `G2`, `G3`, `P100`, `T4`, `V100M16`, `V100M32`) |
| `silver.fct_pods` | 8,152 |
| `silver.bridge_pod_allowed_gpu_models` | 3,139 rows |
| Constraint distribution | `ANY_GPU` 4,676; `CPU_ONLY` 1,088; `MULTI_SPEC` 378; `PINNED_SINGLE` 2,010 |
| Non-CPU pods | 7,064 |
| `gold.pod_scheduling_eligibility` (per snapshot) | 8,152 |
| `gold.gpu_pool_supply_vs_demand` (per snapshot) | 7 |
| `gold.finops_gpu_cost_attribution` (per snapshot) | 7,815 (3,139 bridge rows + 4,676 ANY_GPU pods) |
| Total attributed cost | ≈ 60,146.18 USD |
| `ANY_GPU_POOL` rate | 1.10 USD/GPU-hour |

Pod phases in the reference load: `Running` 5,193, `Failed` 1,870,
`Pending` 897, `Succeeded` 192.

---

## Appendix B: Threats to Validity and Review Notes

### B.1 Capability-Based, Not Observed, Placement

The trace has no pod-to-node assignment. Eligibility, supply, and utilization
are therefore **counterfactual capacity analyses**, not measured placement.
They answer "could this pod have been placed?" and "does cumulative demand
exceed installed capacity?", not "which node did it use?". All narrative and
dashboards should preserve that distinction.

### B.2 Pipeline-Time Snapshots

`window_ts` is the pipeline run time, not an event time. Gold tables
accumulate snapshots, so summing across windows double-counts pods. Consumers
must pin to `MAX(window_ts)` unless they are intentionally comparing runs. The
Streamlit pages and exports do this; the supply heatmap deliberately shows
multiple windows.

### B.3 Flexible Demand Is a Per-Model Upper Bound

A MULTI_SPEC pod is counted against every allowed model in the supply table,
so `flexible_demand_gpus` is an upper bound per model and is **not additive
across models**. The resulting ratio is a conservative oversubscription
signal, not an exact instantaneous utilization. ANY_GPU demand is allocated
proportionally precisely to avoid a second, larger inflation.

### B.4 Cost Rate Assumptions

Cost rates are a fixed USD/GPU-hour schedule, and ANY_GPU cost uses the mean
of present-model rates. These are modeling assumptions for comparative FinOps,
not billing records.

### B.5 Bridges and Deletes

Deleted pods (`op='d'`) are retained as one row using the before-image. Their
`run_duration_sec` is still computed from the recorded timestamps, so they
contribute historical cost. Null or non-positive durations contribute zero
GPU-hours rather than being dropped.

### B.6 Bridge Cardinality Check

The implemented invariant is the number of bridge rows per pod, not the sum of
their `allowed_model_count` values:

```text
COUNT(bridge rows per pod) = fct_pods.allowed_model_count
```

Both `spark/silver_build.py` and `spark/dq_gate.py` use `COUNT(b.gpu_model)`
grouped by `pod_name` and compare it with `fct_pods.allowed_model_count`.
Summing `allowed_model_count` across bridge rows would produce `N²` for a
multi-spec pod and is therefore not used.

### B.7 Trace Timestamps Are Relative Offsets

`creation_time`, `scheduled_time`, and `deletion_time` are trace-relative
seconds (for example `427061`), not Unix epochs. Converting them with
`from_unixtime()` yields 1970 dates, so applying a calendar date filter to
Silver would incorrectly return zero rows. The Scheduling page therefore
applies no date filter; date filtering is reserved for Gold `window_ts`, which
is a real pipeline timestamp. The FinOps cost-over-time chart uses
`to_date(creation_time)` only as a relative workload-day index.

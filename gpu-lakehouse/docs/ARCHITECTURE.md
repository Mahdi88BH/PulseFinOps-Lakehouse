# Architecture

## Data flow (ASCII)

```
 Alibaba CSVs (data/*.csv)
        │
        │  scripts/live_stream_loader.py (startup) / load_all.py (fallback)
        ▼
 ┌──────────────────────────────┐
 │ Postgres 16                  │  openb_node, openb_pod
 │ wal_level=logical            │  REPLICA IDENTITY FULL
 │ role debezium (REPLICATION)  │  publication dbz_publication
 └───────────────┬──────────────┘
                 │ pgoutput, slot dbz_slot
                 ▼
 ┌──────────────────────────────┐        ┌───────────────────────────┐
 │ Debezium Connect 2.7         │───────▶│ Kafka (KRaft, no ZK)      │
 │ decimal.handling.mode=string │        │ topics: pgserver.public.* │
 └──────────────────────────────┘        └─────────────┬─────────────┘
                                                       │ readStream
                                                       ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │ SeaweedFS (weed mini) — S3 path-style on :8333                       │
 │                                                                     │
 │  s3a://lakehouse-bronze   s3a://lakehouse-silver                    │
 │  s3a://lakehouse-gold     s3a://lakehouse-checkpoints               │
 │  s3a://lakehouse-warehouse/iceberg (Iceberg hadoop catalog)         │
 │                                                                     │
 │  BRONZE  raw_gpu_nodes, raw_gpu_pods                                │
 │  SILVER  dim_nodes, dim_gpu_models, fct_pods,                       │
 │          bridge_pod_allowed_gpu_models                              │
 │  GOLD    pod_scheduling_eligibility,                                │
 │          gpu_pool_supply_vs_demand,                                 │
 │          finops_gpu_cost_attribution                                │
 └───────────────────────────────┬─────────────────────────────────────┘
                                 │ Spark Thrift Server :10000
                                 │ hive://spark-thrift:10000/lakehouse
                 ┌───────────────┴────────────────┐
                 ▼                                ▼
       ┌────────────────────┐          ┌────────────────────────┐
       │ Streamlit :8501    │  iframe  │ Superset :8088         │
       │ PRIMARY UI         │─────────▶│ deep-dive BI dashboards│
       └─────────┬──────────┘          └────────────────────────┘
                 │
                 ▼
       ┌────────────────────┐
       │ OpenCloud space    │  shared artifacts (exports/)
       └────────────────────┘
```

## Components

| Component        | Tech / image              | Role                                                    | Port(s)                | Phase |
|------------------|---------------------------|---------------------------------------------------------|------------------------|-------|
| Postgres         | postgres:16               | Source OLTP tables + Airflow/Superset metadata DBs      | 5432                   | 1     |
| Loader           | custom (scripts/)         | Streaming CSV → Postgres (`live_stream_loader.py`); `load_all.py` fallback | —            | 1     |
| Kafka            | confluentinc/cp-kafka:7.5.0 (KRaft) | CDC event bus                                  | 9092                   | 2     |
| Debezium Connect | quay.io/debezium/connect:2.7.4.Final | pgoutput → Kafka, slot `dbz_slot`              | 8083                   | 2     |
| Connect Init     | curlimages/curl:latest    | Auto-register `pg-connector` from `debezium/connector.json` | —                  | 2     |
| Redpanda Console | docker.redpanda.com/redpandadata/console:v2.4.6 | Live CDC topic browser | 8086                | 11    |
| SeaweedFS        | chrislusf/seaweedfs       | S3 object store / Iceberg warehouse                     | 8333 / 9333 / 8080 / 8888 | 3  |
| Spark            | apache/spark:3.5.0 custom | Batch + structured streaming, Iceberg 1.5               | 8081 (host UI), 7077   | 3     |
| Spark Thrift     | same Spark image          | Single query engine for UI/BI                           | 10000                  | 8     |
| Airflow          | apache/airflow:2.9        | Orchestrate bronze → silver → DQ gate → gold (`*/15`)    | 8080 (host 8082)       | 7     |
| Superset         | apache/superset:3.x       | Embedded deep-dive dashboards                           | 8088                   | 8     |
| Streamlit        | python:3.11 custom        | Primary UI (native Gold queries + Superset iframes)     | 8501                   | 9     |
| OpenCloud        | Nextcloud / WebDAV        | Artifact sharing                                        | 8080/WebDAV            | 10    |

## Correctness invariants

1. `fct_pods` has exactly one row per distinct pod (no pod→node fan-out).
2. `bridge_pod_allowed_gpu_models` only contains `PINNED_SINGLE` + `MULTI_SPEC`
   pods with `num_gpu > 0` (never `ANY_GPU` / `CPU_ONLY` / `num_gpu = 0`).
3. Per pod, `COUNT(bridge rows) == fct_pods.allowed_model_count`.
4. FinOps no-double-count: per pod `SUM(share_factor) == 1.0`, so
   `SUM(cost_usd)` per pod equals its real cost (MULTI_SPEC splits 1/N).

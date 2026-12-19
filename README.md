# GPU Cluster FinOps & Scheduling Telemetry Lakehouse

End-to-end medallion lakehouse built from the Alibaba
**cluster-trace-gpu-v2023** CSVs:

```
Postgres -> Debezium/Kafka CDC -> Bronze (raw Iceberg)
        -> Silver (normalized, bridge-modeled)
        -> Gold (FinOps + scheduling eligibility + supply/demand)
```

Visualization is delivered through a **Streamlit** app (primary UI) that
queries the Gold Iceberg tables natively and also embeds **Superset**
dashboards for deep-dive BI. Artifacts are shared via an **OpenCloud**
space.

## Architecture

```
        ┌────────────────────┐
        │  Alibaba CSV files │  (data/*.csv)
        └─────────┬──────────┘
                  │ live_stream_loader.py (startup) / load_all.py (fallback)
                  ▼
        ┌────────────────────┐
        │  Postgres 16       │  openb_node, openb_pod
        │  wal_level=logical │  REPLICA IDENTITY FULL
        └─────────┬──────────┘
                  │ pgoutput (slot dbz_slot)
                  ▼
        ┌────────────────────┐        ┌────────────────────┐
        │  Debezium Connect  │───────▶│  Kafka (KRaft)     │
        │  2.7               │        │  dbz topics        │
        └────────────────────┘        └─────────┬──────────┘
                                                │ readStream
                                                ▼
   ┌───────────────────────────────────────────────────────────────┐
   │  SeaweedFS S3 (path-style)  ──  Iceberg warehouse               │
   │                                                                 │
   │  BRONZE  raw_gpu_nodes, raw_gpu_pods                           │
   │  SILVER  dim_nodes, dim_gpu_models, fct_pods,                  │
   │          bridge_pod_allowed_gpu_models                         │
   │  GOLD    pod_scheduling_eligibility,                           │
   │          gpu_pool_supply_vs_demand,                            │
   │          finops_gpu_cost_attribution                           │
   └───────────────────────────────┬───────────────────────────────┘
                                   │ Spark Thrift (port 10000)
                    ┌──────────────┴───────────────┐
                    ▼                              ▼
          ┌──────────────────┐          ┌──────────────────┐
          │  Streamlit :8501 │  iframe  │  Superset :8088  │
          │  primary UI      │─────────▶│  deep-dive BI    │
          └──────────────────┘          └──────────────────┘
                    │
                    ▼
          ┌──────────────────┐          ┌──────────────────────────────┐
          │  OpenCloud space │          │ ML branch: Silver fct_pods   │
          │  shared artifacts│          │ → Spark MLlib notebook       │
          └──────────────────┘          │ → MLflow :5000 registry      │
                                        │ → mlflow-serving :5001       │
                                        └──────────────────────────────┘
```

The ML branch reads Silver `fct_pods`, trains three Spark MLlib candidates
with CrossValidator, tracks runs in MLflow, registers the best as
`pod_failure_classifier` in stage `Production`, and serves predictions to the
Streamlit **ML Predict** page.

## UI map

| Surface      | Role                         | What lives there                                                        |
|--------------|------------------------------|-------------------------------------------------------------------------|
| Streamlit    | **Primary UI**               | Home KPIs + FinOps, Scheduling, Pool Supply/Demand, Eligibility, ML Predict pages |
| Superset     | **Deep-dive BI (embedded)**  | `gpu-finops`, `cluster-health`, `pool-supply-demand` dashboards in iframes |
| OpenCloud    | **Sharing**                  | YAML inventories, SQL/PySpark, Gold CSV extracts, dashboard snapshots   |

Native Streamlit pages query Gold through `streamlit/query.py`
(raw PyHive connection → Spark Thrift, cached 60s). Superset dashboards are
embedded via `st.components.v1.iframe()` on the same origin.

## GPU-spec edge cases

`spark/gpu_spec.py` normalizes `(num_gpu, gpu_spec)` into a constraint type.
Tokens are trimmed, uppercased, split on `|`, de-duplicated.

| gpu_spec raw          | num_gpu | constraint_type | allowed_models            |
|-----------------------|---------|-----------------|---------------------------|
| `NULL` / `''`         | 0       | `CPU_ONLY`      | `[]`                      |
| `NULL` / `''`         | >=1     | `ANY_GPU`       | all distinct GPU models   |
| `A100`                | 1       | `PINNED_SINGLE` | `[A100]`                  |
| `a100 \| A100`        | 1       | `PINNED_SINGLE` | `[A100]` (deduped)        |
| `A100\|V100M32`       | 2       | `MULTI_SPEC`    | `[A100, V100M32]` sorted  |
| `T4\|P100\|T4`        | 1       | `MULTI_SPEC`    | `[P100, T4]` (deduped)    |

Bridge table stores **only** `PINNED_SINGLE` + `MULTI_SPEC` with
`num_gpu > 0`. `ANY_GPU` lives on `fct_pods` only. Pod→node mapping is
many-to-many via `(gpu_spec ↔ nodes.model)`; **never** fabricate a
fan-out join.

## Phases & commands

| Phase | Command / action |
|-------|------------------|
| 0  | `find . -maxdepth 3 \| sort` (scaffold only) |
| 1  | `docker compose up -d postgres kafka debezium-connect connect-init loader` (or `docker compose up -d`): `loader` hydrates incrementally via `live_stream_loader.py` (`LIVE_LOAD_DELAY`, default `0.01`) |
| 2  | Automatic via `connect-init` (registers `pg-connector`); manual fallback: `bash debezium/register-connector.sh` |
| 3  | `docker compose up -d seaweedfs spark` then run `notebooks/01_test_pyspark.ipynb` |
| 4  | `docker compose exec spark spark-submit .../streaming_bronze.py` |
| 5  | `docker compose exec spark spark-submit .../silver_build.py` |
| 6  | `docker compose exec spark spark-submit .../gold_build.py` |
| 7  | `docker compose up -d airflow` (UI :8082, DAG `silver_to_gold` runs `bronze -> silver -> dq_gate -> gold`, `*/15`); trigger with `make airflow-trigger` |
| 8  | `docker compose up -d spark-thrift superset` (dashboards + Thrift :10000) |
| 9  | `docker compose up -d streamlit` (UI :8501, ML prediction page + embedded Superset) |
| 10 | `docker compose up -d nextcloud` (or `./exports` + WebDAV sync) |
| 11 | `docker compose up -d redpanda-console` (optional Kafka/CDC UI, :8086) |
| 12 | `docker compose build mlflow mlflow-serving && docker compose up -d mlflow`; execute `notebooks/02_ml_pod_failure.ipynb` headless; `docker compose up -d mlflow-serving`; rebuild/recreate `streamlit` (MLflow :5000, serving :5001) |

`load_all.py` remains available as a manual bulk fallback, but is not run by
`docker compose up`: `docker compose run --rm loader python /app/scripts/load_all.py`.
Set `LIVE_LOAD_DELAY=0.3` for a slower live demo in Redpanda Console.

## Ports

| Service         | Port  |
|-----------------|-------|
| Postgres        | 5432  |
| Kafka           | 9092  |
| Debezium Connect| 8083  |
| Redpanda Console| 8086  |
| SeaweedFS S3    | 8333  |
| SeaweedFS master/filer/volume | 9333 / 8080 / 8888 |
| Airflow         | 8082  |
| Spark Thrift    | 10000 |
| MLflow          | 5000  |
| MLflow Serving  | 5001  |
| Superset        | 8088  |
| Streamlit       | 8501  |

## Phase 8: Spark Thrift + Superset

`docker compose up -d spark-thrift superset` starts the Thrift server on
:10000 and Superset on :8088. Superset startup creates `superset_meta`,
migrates, creates the admin, then bootstraps the database, datasets and
dashboards:

| Dashboard | Slug | Gold table |
|---|---|---|
| GPU FinOps Spend | `gpu-finops` | `gold.finops_gpu_cost_attribution` |
| Cluster Scheduling Health | `cluster-health` | `gold.pod_scheduling_eligibility` |
| Pool Supply vs Demand | `pool-supply-demand` | `gold.gpu_pool_supply_vs_demand` |

Open `http://localhost:8088/superset/dashboard/<slug>/` and log in with
`admin` / `admin` (override via `SUPERSET_ADMIN_*`). Check the Thrift server
with `make thrift-query`; re-run provisioning with `make superset-bootstrap`.

Datasets use schema `gold` because the Thrift session defaults to the
`lakehouse` catalog; a `lakehouse.lakehouse` namespace is created at startup
so PyHive's `USE \`lakehouse\`` (from the connection URI) succeeds.

The bootstrap adds one table chart per dashboard — edit the dashboard to add
more. If the Gold tables do not exist yet, dataset creation fails and the
dashboards are empty: run `make gold` then `make superset-bootstrap`.

`TALISMAN_ENABLED=False` is **local dev only** (lets Streamlit iframe the
dashboards); use an explicit `frame-ancestors http://localhost:8501` CSP for
a shared deployment.

## Phase 9: Streamlit primary UI

`docker compose up -d streamlit` serves http://localhost:8501. The app queries
the Thrift server (`hive://spark-thrift:10000/lakehouse`) via
`streamlit/query.py` (`get_connection()` + cached `query(sql, params)`, TTL 60s).

Pages: home KPIs and links, FinOps, Scheduling, Pool Supply vs Demand,
Eligibility, ML Predict, and Superset Embedded. Each page shares the
`streamlit/theme.py` sidebar filters (GPU model, QoS, pod phase, GPU
constraint, date range) and a **Refresh data** button that clears the query
cache. Gold pages pin to `MAX(window_ts)` so accumulated snapshots are not
double counted.

Optional screenshots (one PNG per page into
`exports/dashboard_snapshots/streamlit/`):

```bash
pip install playwright && playwright install chromium
python scripts/capture_streamlit_screenshots.py   # or: make streamlit-screenshots
```

If Playwright is unavailable, capture the seven pages manually. The ML page
reads the model schema from `exports/reports/ml_input_schema.json`; the
Superset page expects `http://localhost:8088` (override with
`SUPERSET_PUBLIC_URL`). If an iframe is blank, check the browser console for
X-Frame-Options/CSP errors and see the Phase 8 `TALISMAN_ENABLED` note.

## Phase 10: OpenCloud sharing layer

Artifacts are generated into `./exports/` and published to a Nextcloud
instance over WebDAV.

| Item | Value |
|------|-------|
| Nextcloud | `http://localhost:8085` (`NEXTCLOUD_PORT`) |
| WebDAV | `http://localhost:8085/remote.php/dav/files/<user>/exports/` |
| Login | `NEXTCLOUD_ADMIN_USER` / `NEXTCLOUD_ADMIN_PASSWORD` |

Folders: `exports/yaml` (node inventory), `exports/sql` (`init.sql` +
`analytics.sql`), `exports/reports` (Gold CSVs), and
`exports/dashboard_snapshots/{superset,streamlit}`. See `exports/README.md`
and `opencloud/README.md`.

```bash
docker compose up -d nextcloud
make exports            # run make gold first; writes CSVs/YAML/SQL
make sync-exports       # WebDAV MKCOL + PUT of ./exports
make verify-opencloud   # PROPFIND a report, expects HTTP 207
```

The plain `./exports/` folder remains usable without Nextcloud; the WebDAV
sync is the optional publishing step.

## Phase 12: ML pod-failure prediction with MLflow

The ML pipeline reads `lakehouse.silver.fct_pods` and predicts
`pod_phase == 'Failed'` (`label = 1`, otherwise `0`).

- **Features:** numeric `cpu_milli`, `memory_mib`, `num_gpu`,
  `effective_gpu_units`, `allowed_model_count`, `queue_wait_sec`,
  `run_duration_sec`; categorical `qos`, `gpu_constraint_type`. Rows with null
  label/categoricals are dropped; numeric gaps are filled with `0`.
- **Candidates:** LogisticRegression, RandomForestClassifier, GBTClassifier,
  each tuned with 3-fold `CrossValidator` on AUC.
- **Tracking:** experiment `gpu-pod-failure`; params and test metrics (AUC,
  accuracy, F1, weighted precision, weighted recall) are logged for every
  candidate. The best model by test AUC (F1 fallback) is registered as
  `pod_failure_classifier` in stage `Production`.
- **Serving:** `http://localhost:5001/invocations` accepts
  `{"dataframe_split": {"columns": [...], "data": [[...]]}}` and returns
  `prediction`, `failed_probability`, and `not_failed_probability`.
- **MLflow state:** metadata in Postgres `mlflow_meta`, artifacts in named
  volume `mlflow_artifacts` through the `mlflow-artifacts:/` proxy; MLflow UI
  at `http://localhost:5000`.

The notebook writes `exports/reports/ml_input_schema.json` and copies it to
`s3a://lakehouse-warehouse/ml/input_schema.json`. MLflow is pinned to
`2.17.2`; if upgraded to 3.x, replace stage `Production` with alias `champion`
in the notebook, `start_serving.sh`, and Streamlit.

```bash
docker compose build mlflow mlflow-serving
docker compose up -d mlflow
# execute headless without modifying the notebook:
docker compose run --rm --entrypoint bash mlflow-serving -lc \
  "cd /opt/app && /opt/venv/bin/jupyter-nbconvert --to markdown --execute --stdout --ExecutePreprocessor.timeout=1800 notebooks/02_ml_pod_failure.ipynb"
docker compose up -d mlflow-serving
docker compose build streamlit
docker compose up -d --force-recreate streamlit
```

Open `http://localhost:8501/ML_Predict` to load an existing pod, manually
enter features, call the serving endpoint, and compare recent MLflow runs.

## Secrets

All secrets come from `.env` (never committed). Copy `.env.example` to
`.env` and set values before booting any phase.

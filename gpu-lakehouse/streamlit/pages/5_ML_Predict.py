"""ML page: pod failure risk prediction from the MLflow serving endpoint."""
import json
import math
import os
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import plotly.express as px  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    SILVER_FCT,
    last_refreshed,
    show_df,
    sidebar_filters,
)

st.set_page_config(page_title="ML — Pod failure risk prediction", layout="wide")
st.title("ML — Pod failure risk prediction")
st.caption(
    "Predict whether a pod will end in the Failed phase from Silver pod "
    "features, and compare the trained MLflow candidates."
)

filters = sidebar_filters()
last_refreshed()
st.sidebar.info(
    "This page reads pod features from Silver fct_pods and calls the "
    "MLflow model-serving endpoint for predictions."
)

TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
SERVING_URL = os.getenv(
    "MLFLOW_SERVING_URL", "http://mlflow-serving:5001"
).rstrip("/")
EXPERIMENT_NAME = "gpu-pod-failure"
SCHEMA_PATH = pathlib.Path(
    os.getenv(
        "ML_INPUT_SCHEMA_PATH",
        "/opt/streamlit/exports/reports/ml_input_schema.json",
    )
)

# Serving contract: the notebook writes exports/reports/ml_input_schema.json and
# copies it to s3a://lakehouse-warehouse/ml/input_schema.json. The payload below
# must use exactly this column order:
#   {"dataframe_split": {"columns": [...], "data": [[...]]}}
FALLBACK_NUMERIC = [
    "cpu_milli",
    "memory_mib",
    "num_gpu",
    "effective_gpu_units",
    "allowed_model_count",
    "queue_wait_sec",
    "run_duration_sec",
]
FALLBACK_CATEGORICAL = ["qos", "gpu_constraint_type"]
FALLBACK_COLUMNS = FALLBACK_NUMERIC + FALLBACK_CATEGORICAL

NUMERIC_LABELS = {
    "cpu_milli": "CPU millicores",
    "memory_mib": "Memory MiB",
    "num_gpu": "Number of GPUs",
    "effective_gpu_units": "Effective GPU units",
    "allowed_model_count": "Allowed GPU model count",
    "queue_wait_sec": "Queue wait (seconds)",
    "run_duration_sec": "Run duration (seconds)",
}
CATEGORICAL_LABELS = {
    "qos": "QoS",
    "gpu_constraint_type": "GPU constraint type",
}


def _load_schema() -> dict:
    if not SCHEMA_PATH.exists():
        return {}
    try:
        return json.loads(SCHEMA_PATH.read_text())
    except (OSError, ValueError):
        return {}


schema = _load_schema()
columns = schema.get("columns") or FALLBACK_COLUMNS
numeric_columns = schema.get("numeric_columns") or FALLBACK_NUMERIC
categorical_columns = schema.get("categorical_columns") or FALLBACK_CATEGORICAL

if not schema:
    st.info(
        f"Input schema not found at `{SCHEMA_PATH}` yet; using fallback "
        "column order. Run the ML notebook to publish the schema."
    )

POD_PROMPT = "— select a pod —"


@st.cache_data(ttl=60)
def _pod_names() -> list[str]:
    df = query(
        f"""
        SELECT DISTINCT pod_name
        FROM {SILVER_FCT}
        WHERE pod_name IS NOT NULL
        ORDER BY pod_name
        LIMIT 200
        """
    )
    return [str(value) for value in df["pod_name"].tolist()]


@st.cache_data(ttl=60)
def _distinct_values(column: str) -> list[str]:
    df = query(
        f"""
        SELECT DISTINCT {column} AS value
        FROM {SILVER_FCT}
        WHERE {column} IS NOT NULL
        ORDER BY value
        """
    )
    return [str(value) for value in df["value"].tolist() if value not in (None, "")]


@st.cache_data(ttl=60)
def _failure_frequency() -> pd.DataFrame:
    return query(
        """
        SELECT CASE WHEN pod_phase = 'Failed' THEN 'Failed'
                    ELSE 'Not Failed' END AS status,
               COUNT(*) AS pod_count
        FROM lakehouse.silver.fct_pods
        GROUP BY 1
        ORDER BY 1
        """
    )


@st.cache_data(ttl=60)
def _failed_pods() -> pd.DataFrame:
    return query(
        """
        SELECT pod_name, gpu_constraint_type, qos, num_gpu,
               allowed_model_count, queue_wait_sec, run_duration_sec
        FROM lakehouse.silver.fct_pods
        WHERE pod_phase = 'Failed'
        ORDER BY pod_name
        """
    )


def _fetch_pod_features(pod_name: str) -> dict | None:
    df = query(
        f"""
        SELECT pod_name,
               cpu_milli,
               memory_mib,
               num_gpu,
               effective_gpu_units,
               allowed_model_count,
               coalesce(queue_wait_sec, 0) AS queue_wait_sec,
               coalesce(run_duration_sec, 0) AS run_duration_sec,
               qos,
               gpu_constraint_type
        FROM {SILVER_FCT}
        WHERE pod_name = :pod_name
        ORDER BY event_ts_ms DESC
        LIMIT 1
        """,
        {"pod_name": pod_name},
    )
    if df.empty:
        return None
    return df.iloc[0].to_dict()


def _number(value) -> float:
    try:
        if value is None or pd.isna(value):
            return 0.0
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _is_failed_label(value) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"1", "1.0", "true", "failed"}
    try:
        return float(value) >= 0.5
    except (TypeError, ValueError):
        return bool(value)


def _as_probability(value) -> float | None:
    try:
        if value is None or pd.isna(value):
            return None
        number = float(value)
        if not math.isfinite(number) or not 0.0 <= number <= 1.0:
            return None
        return number
    except (TypeError, ValueError):
        return None


def _probability_from_vector(vector) -> tuple[float | None, float | None]:
    if isinstance(vector, dict):
        not_failed = _as_probability(vector.get("0"))
        if not_failed is None:
            not_failed = _as_probability(vector.get(0))
        failed = _as_probability(vector.get("1"))
        if failed is None:
            failed = _as_probability(vector.get(1))
        return not_failed, failed
    if isinstance(vector, (list, tuple)) and len(vector) >= 2:
        return _as_probability(vector[0]), _as_probability(vector[1])
    return None, None


def _parse_prediction(body: dict) -> tuple[bool, float | None, float | None]:
    if not isinstance(body, dict):
        raise ValueError("response body is not a JSON object")
    predictions = body.get("predictions")
    if isinstance(predictions, dict):
        predictions = [predictions]
    if not isinstance(predictions, list) or not predictions:
        raise ValueError("response has no predictions")
    first = predictions[0]
    if isinstance(first, dict):
        label = first.get("prediction")
        failed = _as_probability(first.get("failed_probability"))
        not_failed = _as_probability(first.get("not_failed_probability"))
        vector_not_failed, vector_failed = _probability_from_vector(
            first.get("probability")
        )
        if not_failed is None:
            not_failed = vector_not_failed
        if failed is None:
            failed = vector_failed
    elif isinstance(first, (list, tuple)):
        label = first[0] if first else None
        failed = first[1] if len(first) > 1 else None
        not_failed = first[2] if len(first) > 2 else None
        failed = _as_probability(failed)
        not_failed = _as_probability(not_failed)
    else:
        label = first
        failed = None
        not_failed = None

    if failed is None and not_failed is not None:
        failed = max(0.0, min(1.0, 1.0 - not_failed))
    elif not_failed is None and failed is not None:
        not_failed = max(0.0, min(1.0, 1.0 - failed))

    return (
        _is_failed_label(label),
        failed,
        not_failed,
    )


cat_options = {
    column: _distinct_values(column) for column in categorical_columns
}

if "ml_defaults_ready" not in st.session_state:
    for column in numeric_columns:
        st.session_state.setdefault(f"ml_{column}", 0.0)
    for column in categorical_columns:
        options = cat_options.get(column) or [""]
        st.session_state.setdefault(f"ml_{column}", options[0])
    st.session_state["ml_defaults_ready"] = True


def _apply_features_to_state(row: dict) -> None:
    for column in numeric_columns:
        st.session_state[f"ml_{column}"] = _number(row.get(column))
    for column in categorical_columns:
        value = row.get(column)
        st.session_state[f"ml_{column}"] = (
            "" if value is None or pd.isna(value) else str(value)
        )


def _on_pod_change() -> None:
    selected = st.session_state.get("ml_pod_select")
    if not selected or selected == POD_PROMPT:
        st.session_state.pop("ml_loaded_pod", None)
        return
    try:
        row = _fetch_pod_features(selected)
    except Exception as exc:  # noqa: BLE001
        st.session_state["ml_pod_error"] = str(exc)
        return
    if not row:
        st.session_state["ml_pod_error"] = f"Pod {selected} not found in Silver."
        return
    st.session_state.pop("ml_pod_error", None)
    st.session_state["ml_loaded_pod"] = row
    _apply_features_to_state(row)


st.subheader("Cluster-wide pod failure frequency")
frequency_df = _failure_frequency()
total_pods = 0
failed_count = 0
if frequency_df.empty:
    st.info("No pods found in Silver.")
else:
    counts = frequency_df.set_index("status")["pod_count"].to_dict()
    not_failed_count = int(counts.get("Not Failed", 0))
    failed_count = int(counts.get("Failed", 0))
    total_pods = not_failed_count + failed_count
    failed_pct = (failed_count / total_pods * 100.0) if total_pods else 0.0
    metric_cols = st.columns(2)
    metric_cols[0].metric("Total pods", f"{total_pods:,}")
    metric_cols[1].metric(
        "Failed pods", f"{failed_count:,} ({failed_pct:.1f}%)"
    )
    frequency_plot_df = pd.DataFrame(
        {
            "Status": ["Not Failed", "Failed"],
            "Pod count": [not_failed_count, failed_count],
        }
    )
    frequency_fig = px.bar(
        frequency_plot_df,
        x="Status",
        y="Pod count",
        color="Status",
        color_discrete_map={
            "Not Failed": "#2e7d32",
            "Failed": "#c62828",
        },
        text="Pod count",
    )
    frequency_fig.update_traces(textposition="outside", cliponaxis=False)
    frequency_fig.update_layout(
        title="Pod failure frequency (Silver layer)",
        xaxis_title="Status",
        yaxis_title="Pod count",
        showlegend=False,
    )
    st.plotly_chart(frequency_fig, use_container_width=True)

st.subheader("Failed pods list")
failed_df = _failed_pods()
if failed_df.empty:
    st.caption(f"Showing 0 failed pods out of {total_pods:,} total pods.")
    st.info("No failed pods found in Silver.")
else:
    filter_cols = st.columns([2, 1])
    pod_search = filter_cols[0].text_input(
        "Filter failed pods by pod name",
        key="ml_failed_pod_search",
    )
    qos_options = sorted(
        {str(value) for value in failed_df["qos"].dropna().tolist()}
    )
    qos_filter = filter_cols[1].selectbox(
        "QoS",
        ["All"] + qos_options,
        key="ml_failed_pod_qos",
    )
    filtered_failed_df = failed_df
    if pod_search.strip():
        filtered_failed_df = filtered_failed_df[
            filtered_failed_df["pod_name"]
            .astype(str)
            .str.contains(pod_search.strip(), case=False, na=False, regex=False)
        ]
    if qos_filter != "All":
        filtered_failed_df = filtered_failed_df[
            filtered_failed_df["qos"].astype(str) == qos_filter
        ]
    st.caption(
        f"Showing {len(filtered_failed_df):,} failed pods out of "
        f"{total_pods:,} total pods."
    )
    st.dataframe(filtered_failed_df, use_container_width=True, hide_index=True)
    st.download_button(
        "Download failed pods CSV",
        filtered_failed_df.to_csv(index=False),
        "failed_pods.csv",
        "text/csv",
        key="ml_failed_pods_download",
    )

st.subheader("A. Predict from an existing pod")
st.caption(
    "Pick a pod from Silver fct_pods to auto-fill the feature form below. "
    "The form stays editable after loading."
)
pod_options = [POD_PROMPT] + _pod_names()
selected_pod = st.selectbox(
    "Existing pod",
    options=pod_options,
    key="ml_pod_select",
    on_change=_on_pod_change,
)

if st.session_state.get("ml_pod_error"):
    st.warning(st.session_state["ml_pod_error"])

loaded_pod = st.session_state.get("ml_loaded_pod")
if loaded_pod:
    st.caption(f"Loaded Silver features for `{loaded_pod.get('pod_name')}`.")
    preview_cols = [
        column
        for column in ["pod_name"] + numeric_columns + categorical_columns
        if column in loaded_pod
    ]
    show_df(pd.DataFrame([{c: loaded_pod.get(c) for c in preview_cols}]))

st.subheader("B. Manual features")
st.caption(
    "The payload is sent to the MLflow serving endpoint with the exact schema "
    "column order logged by the notebook."
)
with st.form("ml_predict_form"):
    form_cols = st.columns(3)
    feature_values: dict = {}
    for index, column in enumerate(numeric_columns):
        with form_cols[index % 3]:
            feature_values[column] = st.number_input(
                NUMERIC_LABELS.get(column, column),
                min_value=0.0,
                step=0.01,
                format="%.2f",
                key=f"ml_{column}",
            )
    for index, column in enumerate(categorical_columns):
        options = list(cat_options.get(column) or [""])
        current = st.session_state.get(f"ml_{column}")
        if current not in options:
            options = [current] + options
        with form_cols[(len(numeric_columns) + index) % 3]:
            feature_values[column] = st.selectbox(
                CATEGORICAL_LABELS.get(column, column),
                options=options,
                key=f"ml_{column}",
            )
    submitted = st.form_submit_button("Predict", type="primary")

if submitted:
    ordered_columns = list(columns)
    ordered_values = [
        feature_values.get(column) for column in ordered_columns
    ]
    payload = {
        "dataframe_split": {
            "columns": ordered_columns,
            "data": [ordered_values],
        }
    }
    try:
        response = requests.post(
            f"{SERVING_URL}/invocations", json=payload, timeout=30
        )
        response.raise_for_status()
        is_failed, failed_prob, not_failed_prob = _parse_prediction(
            response.json()
        )
    except requests.RequestException as exc:
        st.warning(
            f"Prediction could not reach the MLflow serving endpoint at "
            f"`{SERVING_URL}`. Start it with "
            "`docker compose up -d mlflow-serving` and make sure the notebook "
            f"registered a Production `pod_failure_classifier` model. "
            f"Details: {exc}"
        )
    except (ValueError, KeyError, TypeError) as exc:
        st.warning(
            f"The MLflow serving endpoint returned an unexpected response: {exc}"
        )
    else:
        if failed_prob is None:
            st.metric(
                "Predicted class", "Failed" if is_failed else "Not Failed"
            )
            st.info("probability not returned by the serving wrapper")
        else:
            not_failed_display = (
                not_failed_prob
                if not_failed_prob is not None
                else max(0.0, 1.0 - failed_prob)
            )
            result_cols = st.columns(3)
            result_cols[0].metric(
                "Predicted class", "Failed" if is_failed else "Not Failed"
            )
            result_cols[1].metric(
                "Failure probability", f"{failed_prob:.1%}"
            )
            result_cols[2].metric(
                "Not-failed probability", f"{not_failed_display:.1%}"
            )
            st.progress(min(max(failed_prob, 0.0), 1.0))
            probability_df = pd.DataFrame(
                {
                    "Class label": ["Not Failed", "Failed"],
                    "Probability": [not_failed_display, failed_prob],
                    "Label": [
                        f"{not_failed_display:.0%}",
                        f"{failed_prob:.0%}",
                    ],
                }
            )
            fig = px.bar(
                probability_df,
                x="Class label",
                y="Probability",
                color="Class label",
                color_discrete_map={
                    "Not Failed": "#2e7d32",
                    "Failed": "#c62828",
                },
                text="Label",
            )
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_layout(
                title="Predicted failure probability for this pod",
                xaxis_title="Class label",
                yaxis_title="Probability",
                showlegend=False,
            )
            fig.update_yaxes(range=[0, 1], tickformat=".0%")
            st.plotly_chart(fig, use_container_width=True)
            risk = (
                "High"
                if failed_prob >= 0.7
                else "Medium"
                if failed_prob >= 0.4
                else "Low"
            )
            st.caption(f"Failure risk: {failed_prob:.0%} — {risk}")

st.subheader("C. Compare MLflow runs")
st.caption(
    f"Recent runs in experiment `{EXPERIMENT_NAME}` from `{TRACKING_URI}`."
)
try:
    experiment_response = requests.get(
        f"{TRACKING_URI}/api/2.0/mlflow/experiments/get-by-name",
        params={"experiment_name": EXPERIMENT_NAME},
        timeout=10,
    )
    if experiment_response.status_code == 404:
        runs = []
    else:
        experiment_response.raise_for_status()
        experiment_id = experiment_response.json()["experiment"]["experiment_id"]
        runs_response = requests.post(
            f"{TRACKING_URI}/api/2.0/mlflow/runs/search",
            json={
                "experiment_ids": [experiment_id],
                "max_results": 20,
                "order_by": ["attributes.start_time DESC"],
            },
            timeout=15,
        )
        runs_response.raise_for_status()
        runs = runs_response.json().get("runs", [])
except requests.RequestException as exc:
    st.info(
        f"MLflow tracking is unreachable at `{TRACKING_URI}`. Start it with "
        "`docker compose up -d mlflow` and run the notebook to log candidate "
        f"runs. Details: {exc}"
    )
else:
    if not runs:
        st.info(
            f"No runs logged yet in `{EXPERIMENT_NAME}`. Run the ML notebook "
            "to train the three candidates."
        )
    else:
        rows = []
        for run in runs:
            info = run.get("info", {})
            data = run.get("data", {})
            params = {
                item.get("key"): item.get("value")
                for item in data.get("params", [])
            }
            metrics = {
                item.get("key"): item.get("value")
                for item in data.get("metrics", [])
            }
            row = {
                "run_name": info.get("run_name") or info.get("run_id", "")[:8],
                "model_type": params.get("model_type"),
                "status": info.get("status"),
                "started": pd.to_datetime(
                    info.get("start_time"), unit="ms", errors="coerce"
                ),
                "run_id": info.get("run_id"),
            }
            for key, value in params.items():
                if key.startswith("best_") or key in {
                    "label_definition",
                    "train_rows",
                    "test_rows",
                }:
                    row[key] = value
            for key in ("auc", "accuracy", "f1", "precision", "recall"):
                if key in metrics:
                    try:
                        row[key] = round(float(metrics[key]), 4)
                    except (TypeError, ValueError):
                        row[key] = metrics[key]
            rows.append(row)
        runs_df = pd.DataFrame(rows)
        preferred = [
            "run_name",
            "model_type",
            "status",
            "started",
            "auc",
            "accuracy",
            "f1",
            "precision",
            "recall",
        ]
        best_columns = [
            column
            for column in runs_df.columns
            if column.startswith("best_")
        ]
        ordered = [
            column
            for column in preferred + sorted(best_columns) + ["run_id"]
            if column in runs_df.columns
        ]
        if ordered:
            runs_df = runs_df[ordered]
        show_df(runs_df)

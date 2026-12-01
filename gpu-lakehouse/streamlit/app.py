"""GPU lakehouse home page."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    FIN,
    SILVER_FCT,
    combine,
    fmt_int,
    fmt_num,
    fmt_usd,
    last_refreshed,
    latest_snapshot,
    sidebar_filters,
    where_clause,
)

st.set_page_config(page_title="GPU Lakehouse", layout="wide")

st.title("GPU Cluster FinOps & Scheduling Lakehouse")
st.caption(
    "Streamlit is the primary UI; the Superset dashboards are the "
    "deep-dive layer. Query engine: Spark Thrift Server over Iceberg."
)

filters = sidebar_filters()
last_refreshed()

try:
    last_run = query(f"SELECT max(window_ts) AS ts FROM {FIN}").iloc[0]["ts"]
except Exception:  # noqa: BLE001
    last_run = None

fin_where, fin_params = where_clause(
    filters,
    {"gpu_model", "qos", "window_ts"},
    date_col="window_ts",
)
fin_kpi = query(
    f"""
    SELECT count(DISTINCT pod_name) AS pods,
           round(sum(gpu_hours), 2) AS gpu_hours,
           round(sum(cost_usd), 2) AS spend
    FROM {FIN}
    WHERE {combine(latest_snapshot(FIN), fin_where)}
    """,
    fin_params,
)

sil_where, sil_params = where_clause(
    filters,
    {"pod_phase", "gpu_constraint_type", "creation_time", "queue_wait_sec"},
    date_col="creation_time",
    epoch=True,
)
sil_kpi = query(
    f"""
    SELECT count(*) AS pods,
           round(avg(queue_wait_sec), 1) AS avg_queue_wait_sec
    FROM {SILVER_FCT}
    WHERE {sil_where}
    """,
    sil_params,
)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total pods", fmt_int(sil_kpi.iloc[0]["pods"]))
c2.metric("Total GPU-hours", fmt_num(fin_kpi.iloc[0]["gpu_hours"], 1))
c3.metric("Total spend", fmt_usd(fin_kpi.iloc[0]["spend"]))
c4.metric("Avg queue wait (s)", fmt_num(sil_kpi.iloc[0]["avg_queue_wait_sec"], 1))

st.caption(f"Last pipeline run: {last_run}")

st.subheader("Explore")
links = [
    ("pages/1_FinOps.py", "FinOps — spend, cost attribution, double-count audit"),
    ("pages/2_Scheduling.py", "Scheduling — phases, queue wait, run durations"),
    ("pages/3_Pool_Supply_Demand.py", "Pool supply vs demand — capacity and utilization"),
    ("pages/4_Eligibility.py", "Eligibility — candidate nodes and demand classes"),
    ("pages/5_Superset_Embedded.py", "Superset embedded — Deep-dive dashboards"),
]
for target, label in links:
    try:
        st.page_link(target, label=label)
    except AttributeError:
        st.markdown(f"- {label}")

st.divider()
st.caption(
    "Gold tables hold one snapshot per pipeline run; KPIs above use the "
    "latest snapshot (MAX(window_ts)) to avoid double counting. "
    "Use Refresh data after a new Airflow run."
)

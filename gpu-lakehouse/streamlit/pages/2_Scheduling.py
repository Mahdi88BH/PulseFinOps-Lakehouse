"""Scheduling page: phases, queue wait and run durations from Silver."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    SILVER_FCT,
    fmt_num,
    last_refreshed,
    show_df,
    sidebar_filters,
    where_clause,
)

st.set_page_config(page_title="Scheduling", layout="wide")
st.title("Scheduling — pod lifecycle and wait times")
st.caption("Metrics come from Silver fct_pods (one row per pod).")

filters = sidebar_filters()
last_refreshed()

COLS = {
    "qos", "pod_phase", "gpu_constraint_type", "creation_time",
    "queue_wait_sec", "run_duration_sec",
}
where, params = where_clause(
    filters, COLS, date_col="creation_time", epoch=True
)
base = f"FROM {SILVER_FCT} WHERE {where}"

kpi = query(
    f"""
    SELECT count(*) AS pods,
           round(avg(queue_wait_sec), 1) AS avg_queue_wait_sec,
           round(avg(run_duration_sec), 1) AS avg_run_duration_sec
    {base}
    """,
    params,
)
c1, c2, c3 = st.columns(3)
c1.metric("Pods", fmt_num(kpi.iloc[0]["pods"], 0))
c2.metric("Avg queue wait (s)", fmt_num(kpi.iloc[0]["avg_queue_wait_sec"], 1))
c3.metric("Avg run duration (s)", fmt_num(kpi.iloc[0]["avg_run_duration_sec"], 1))

phase = query(
    f"SELECT pod_phase, count(*) AS pods {base} "
    f"GROUP BY pod_phase ORDER BY pods DESC",
    params,
)
fig = px.bar(phase, x="pod_phase", y="pods", title="Pod phase distribution",
             text="pods")
fig.update_traces(textposition="outside")
fig.update_layout(margin=dict(t=50, b=10))
st.plotly_chart(fig, use_container_width=True)

left, right = st.columns(2)
with left:
    waits = query(
        f"SELECT queue_wait_sec {base} AND queue_wait_sec IS NOT NULL",
        params,
    )
    if waits.empty:
        st.info("No queue-wait values for the current filters.")
    else:
        fig = px.histogram(
            waits, x="queue_wait_sec", nbins=60,
            title="Queue wait (seconds, binned)",
        )
        fig.update_layout(margin=dict(t=50, b=10))
        st.plotly_chart(fig, use_container_width=True)
with right:
    runs = query(
        f"SELECT qos, run_duration_sec {base} AND run_duration_sec IS NOT NULL",
        params,
    )
    if runs.empty:
        st.info("No run-duration values for the current filters.")
    else:
        fig = px.box(
            runs, x="qos", y="run_duration_sec", points=False,
            title="Run duration by QoS",
        )
        fig.update_layout(margin=dict(t=50, b=10))
        st.plotly_chart(fig, use_container_width=True)

st.subheader("Queue wait percentiles by QoS")
pct = query(
    f"""
    SELECT qos, count(*) AS pods,
           percentile_approx(queue_wait_sec, 0.5) AS p50_queue_wait_sec,
           percentile_approx(queue_wait_sec, 0.95) AS p95_queue_wait_sec
    {base}
    GROUP BY qos ORDER BY qos
    """,
    params,
)
show_df(pct)

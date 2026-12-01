"""Eligibility page (Gold + Silver bridge)."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    ELIG,
    combine,
    fmt_num,
    last_refreshed,
    latest_snapshot,
    show_df,
    sidebar_filters,
    where_clause,
)

st.set_page_config(page_title="Eligibility", layout="wide")
st.title("Scheduling eligibility")
st.caption(
    "candidate_node_count = nodes that can host the pod given its GPU "
    "constraint, GPU count and CPU/memory capacity."
)

filters = sidebar_filters()
last_refreshed()

COLS = {
    "pod_name", "gpu_constraint_type", "demand_class",
    "candidate_node_count", "is_eligible", "window_ts",
}
where, params = where_clause(filters, COLS, date_col="window_ts")
base = f"FROM {ELIG} WHERE {combine(latest_snapshot(ELIG), where)}"

kpi = query(
    f"""
    SELECT count(*) AS pods,
           sum(CASE WHEN is_eligible THEN 1 ELSE 0 END) AS eligible_pods,
           round(avg(CASE WHEN is_eligible THEN 1.0 ELSE 0.0 END), 4)
             AS eligibility_rate
    {base}
    """,
    params,
)
c1, c2, c3 = st.columns(3)
c1.metric("Pods", fmt_num(kpi.iloc[0]["pods"], 0))
c2.metric("Eligible pods", fmt_num(kpi.iloc[0]["eligible_pods"], 0))
c3.metric("Eligibility rate", fmt_num(kpi.iloc[0]["eligibility_rate"], 4))

left, right = st.columns(2)
with left:
    hist = query(f"SELECT candidate_node_count {base}", params)
    if hist.empty:
        st.info("No eligibility rows for the current filters.")
    else:
        fig = px.histogram(
            hist, x="candidate_node_count", nbins=50,
            title="Candidate node count distribution",
        )
        fig.update_layout(margin=dict(t=50, b=10))
        st.plotly_chart(fig, use_container_width=True)
with right:
    classes = query(
        f"SELECT demand_class, count(*) AS pods {base} "
        f"GROUP BY demand_class ORDER BY pods DESC",
        params,
    )
    fig = px.bar(classes, x="demand_class", y="pods",
                 title="Pods by demand class", text="pods")
    fig.update_traces(textposition="outside")
    fig.update_layout(margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)

st.subheader("Eligibility rate per allowed GPU model")
st.caption(
    "Joins the Silver bridge (pods with explicit GPU specs) to the latest "
    "Gold eligibility snapshot; ANY_GPU pods have no explicit model row."
)
where_e, params_e = where_clause(
    filters, COLS, alias="e.", date_col="window_ts"
)
rate = query(
    f"""
    SELECT b.gpu_model,
           count(*) AS pods,
           round(avg(CASE WHEN e.is_eligible THEN 1.0 ELSE 0.0 END), 4)
             AS eligibility_rate
    FROM lakehouse.silver.bridge_pod_allowed_gpu_models b
    JOIN {ELIG} e ON b.pod_name = e.pod_name
    WHERE {combine(latest_snapshot(ELIG, "e."), where_e)}
    GROUP BY b.gpu_model
    ORDER BY b.gpu_model
    """,
    params_e,
)
if rate.empty:
    st.info("No bridge rows for the current filters.")
else:
    fig = px.bar(
        rate, x="gpu_model", y="eligibility_rate",
        title="Eligibility rate by GPU model", text="eligibility_rate",
    )
    fig.update_traces(texttemplate="%{text:.2%}", textposition="outside")
    fig.update_yaxes(range=[0, 1.05])
    fig.update_layout(margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)
    show_df(rate)

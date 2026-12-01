"""FinOps page: spend, attribution and the no-double-count audit."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    FIN,
    SILVER_FCT,
    combine,
    fmt_num,
    fmt_usd,
    last_refreshed,
    latest_snapshot,
    show_df,
    sidebar_filters,
    where_clause,
)

st.set_page_config(page_title="FinOps", layout="wide")
st.title("FinOps — GPU cost attribution")
st.caption("Cost per pod/model from Gold; CPU-only pods are excluded from GPU spend.")

filters = sidebar_filters()
last_refreshed()

COLS = {
    "window_ts", "pod_name", "gpu_model", "qos", "demand_class",
    "gpu_hours", "cost_usd", "share_factor",
}
where, params = where_clause(filters, COLS, date_col="window_ts")
base = f"FROM {FIN} WHERE {combine(latest_snapshot(FIN), where)}"

kpi = query(
    f"""
    SELECT count(DISTINCT pod_name) AS pods,
           round(sum(gpu_hours), 2) AS gpu_hours,
           round(sum(cost_usd), 2) AS spend
    {base}
    """,
    params,
)

c1, c2, c3 = st.columns(3)
c1.metric("GPU pods", fmt_num(kpi.iloc[0]["pods"], 0))
c2.metric("GPU-hours", fmt_num(kpi.iloc[0]["gpu_hours"], 1))
c3.metric("Total spend", fmt_usd(kpi.iloc[0]["spend"]))

by_model = query(
    f"SELECT gpu_model, round(sum(cost_usd), 2) AS cost_usd {base} "
    f"GROUP BY gpu_model ORDER BY cost_usd DESC",
    params,
)

left, right = st.columns(2)
with left:
    fig = px.bar(
        by_model, x="gpu_model", y="cost_usd",
        title="Spend by GPU model", text="cost_usd",
    )
    fig.update_traces(texttemplate="$%{text:,.0f}", textposition="outside")
    fig.update_layout(margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)
with right:
    by_qos = query(
        f"SELECT qos, round(sum(cost_usd), 2) AS cost_usd {base} "
        f"GROUP BY qos ORDER BY cost_usd DESC",
        params,
    )
    fig = px.pie(by_qos, names="qos", values="cost_usd",
                 title="Spend by QoS", hole=0.35)
    fig.update_layout(margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)

where_c, params_c = where_clause(filters, COLS, alias="c.", date_col="window_ts")
over_time = query(
    f"""
    SELECT to_date(f.creation_time) AS day,
           round(sum(c.cost_usd), 2) AS cost_usd
    FROM {FIN} c
    JOIN {SILVER_FCT} f ON c.pod_name = f.pod_name
    WHERE {combine(latest_snapshot(FIN, "c."), where_c)}
      AND f.creation_time IS NOT NULL
    GROUP BY to_date(f.creation_time)
    ORDER BY day
    """,
    params_c,
)
if over_time.empty:
    st.info("No cost history for the current filters.")
else:
    fig = px.area(
        over_time, x="day", y="cost_usd", markers=True,
        title="Cost over time (by pod creation date)",
    )
    fig.update_layout(margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)

st.subheader("Top 20 pods by cost")
top = query(
    f"""
    SELECT pod_name, round(sum(cost_usd), 2) AS cost_usd,
           round(sum(gpu_hours), 2) AS gpu_hours
    {base}
    GROUP BY pod_name ORDER BY cost_usd DESC LIMIT 20
    """,
    params,
)
show_df(top)

st.subheader("No double-count audit")
st.caption(
    "For multi-model (FLEXIBLE) pods cost is split across allowed models with "
    "share_factor = 1/N, so SUM(share_factor) per pod must be 1.0. Summing "
    "cost_usd per pod therefore equals the full pod cost (no double counting)."
)
audit = query(
    f"""
    SELECT pod_name, count(*) AS model_rows,
           round(sum(share_factor), 6) AS share_sum,
           round(sum(cost_usd), 2) AS cost_usd
    {base}
    GROUP BY pod_name
    ORDER BY share_sum ASC, cost_usd DESC
    """,
    params,
)
bad = audit[(audit["share_sum"] - 1.0).abs() > 1e-6]
c1, c2 = st.columns(2)
c1.metric("Pods audited", fmt_num(len(audit), 0))
c2.metric("Pods with share_sum != 1", fmt_num(len(bad), 0))
if bad.empty:
    st.success("All pods have share_factor summing to 1.0.")
else:
    st.warning("Pods with a share_factor anomaly:")
    show_df(bad.head(50))

st.subheader("Share factor rows (flexible pods)")
multi = query(
    f"""
    SELECT pod_name, gpu_model, demand_class, round(gpu_hours, 4) AS gpu_hours,
           round(cost_usd, 4) AS cost_usd, share_factor
    {base} AND demand_class = 'FLEXIBLE'
    ORDER BY pod_name, gpu_model LIMIT 100
    """,
    params,
)
show_df(multi)

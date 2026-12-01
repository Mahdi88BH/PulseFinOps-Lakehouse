"""Pool supply vs demand page (Gold)."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import plotly.graph_objects as go  # noqa: E402
import streamlit as st  # noqa: E402

from query import query  # noqa: E402
from theme import (  # noqa: E402
    SUPPLY,
    combine,
    last_refreshed,
    latest_snapshot,
    show_df,
    sidebar_filters,
    where_clause,
)

st.set_page_config(page_title="Pool Supply vs Demand", layout="wide")
st.title("Pool supply vs demand")
st.caption(
    "Capacity is node GPU count per model; demand is cumulative pod GPU "
    "requests. utilization_ratio > 1 means oversubscription."
)

filters = sidebar_filters()
last_refreshed()

COLS = {
    "gpu_model", "window_ts", "total_nodes", "total_gpu_capacity",
    "pinned_demand_pods", "pinned_demand_gpus", "flexible_demand_pods",
    "flexible_demand_gpus", "utilization_ratio",
}
where, params = where_clause(filters, COLS, date_col="window_ts")

latest = query(
    f"""
    SELECT gpu_model, total_nodes, total_gpu_capacity,
           pinned_demand_gpus, flexible_demand_gpus, utilization_ratio
    FROM {SUPPLY}
    WHERE {combine(latest_snapshot(SUPPLY), where)}
    ORDER BY gpu_model
    """,
    params,
)

if latest.empty:
    st.info("No supply rows for the current filters.")
else:
    fig = go.Figure()
    fig.add_bar(
        name="Total GPU capacity", x=latest["gpu_model"],
        y=latest["total_gpu_capacity"],
    )
    fig.add_bar(
        name="Pinned demand", x=latest["gpu_model"],
        y=latest["pinned_demand_gpus"],
    )
    fig.add_bar(
        name="Flexible demand", x=latest["gpu_model"],
        y=latest["flexible_demand_gpus"],
    )
    fig.update_layout(
        barmode="group", title="Capacity vs pinned vs flexible demand",
        margin=dict(t=50, b=10), legend_title_text="",
    )
    st.plotly_chart(fig, use_container_width=True)
    show_df(latest)

st.subheader("Utilization ratio over pipeline runs")
heat = query(
    f"""
    SELECT gpu_model, window_ts, utilization_ratio
    FROM {SUPPLY}
    WHERE {where}
    ORDER BY window_ts, gpu_model
    """,
    params,
)
if heat.empty:
    st.info("No utilization history for the current filters.")
else:
    pivot = heat.pivot_table(
        index="gpu_model", columns="window_ts",
        values="utilization_ratio", aggfunc="max",
    )
    fig = go.Figure(
        go.Heatmap(
            z=pivot.values,
            x=[str(c) for c in pivot.columns],
            y=list(pivot.index),
            colorscale="YlOrRd",
            colorbar_title="ratio",
            hovertemplate="model=%{y}<br>run=%{x}<br>ratio=%{z:.3f}<extra></extra>",
        )
    )
    fig.update_layout(
        title="Utilization ratio by model and pipeline run",
        margin=dict(t=50, b=10),
    )
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Each column is one Gold snapshot (pipeline run).")

"""Superset embedded dashboards page."""
import os
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import streamlit as st  # noqa: E402
import streamlit.components.v1 as components  # noqa: E402

from theme import last_refreshed, sidebar_filters  # noqa: E402

st.set_page_config(page_title="Superset Embedded", layout="wide")
st.title("Superset embedded dashboards")
st.caption(
    "Deep-dive dashboards rendered by Superset and embedded in the "
    "Streamlit app as iframes."
)

filters = sidebar_filters()
last_refreshed()

st.sidebar.info(
    "These iframes are rendered by Superset. Interactive filters and "
    "drill-downs live inside each Superset dashboard, not in the "
    "Streamlit sidebar."
)

base = os.getenv("SUPERSET_PUBLIC_URL", "http://localhost:8088").rstrip("/")
DASHBOARDS = [
    ("GPU FinOps Spend", "gpu-finops"),
    ("Cluster Scheduling Health", "cluster-health"),
    ("Pool Supply vs Demand", "pool-supply-demand"),
]

for title, slug in DASHBOARDS:
    st.subheader(title)
    components.iframe(
        f"{base}/superset/dashboard/{slug}/",
        height=900,
        scrolling=True,
    )
    st.caption(
        f"Superset-rendered dashboard '{title}' embedded via iframe "
        f"({base}/superset/dashboard/{slug}/)."
    )

st.caption(
    "If an iframe is blank, check the browser console for "
    "X-Frame-Options/CSP errors and confirm superset_config.py keeps "
    "TALISMAN_ENABLED=False for local development."
)

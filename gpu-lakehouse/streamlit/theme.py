"""Shared sidebar filters, SQL clause builders and display helpers."""
from datetime import date, datetime

import pandas as pd
import streamlit as st

from query import query

SILVER_FCT = "lakehouse.silver.fct_pods"
FIN = "lakehouse.gold.finops_gpu_cost_attribution"
SUPPLY = "lakehouse.gold.gpu_pool_supply_vs_demand"
ELIG = "lakehouse.gold.pod_scheduling_eligibility"

DEFAULT_START = date(2020, 1, 1)
DEFAULT_END = date(2030, 12, 31)

FILTER_COLUMNS = ("gpu_model", "qos", "pod_phase", "gpu_constraint_type")


def _safe_distinct(table: str, column: str) -> list[str]:
    sql = (
        f"SELECT DISTINCT {column} AS v FROM {table} "
        f"WHERE {column} IS NOT NULL ORDER BY v"
    )
    try:
        df = query(sql)
        return [str(v) for v in df["v"].tolist() if v not in (None, "")]
    except Exception:  # noqa: BLE001
        return []


def _filter_choices() -> dict[str, list[str]]:
    return {
        "gpu_model": _safe_distinct(SUPPLY, "gpu_model"),
        "qos": _safe_distinct(FIN, "qos"),
        "pod_phase": _safe_distinct(SILVER_FCT, "pod_phase"),
        "gpu_constraint_type": _safe_distinct(
            SILVER_FCT, "gpu_constraint_type"
        ),
    }


def sidebar_filters() -> dict:
    """Render the shared sidebar and return the selected filter values."""
    choices = _filter_choices()
    st.sidebar.header("Filters")
    st.sidebar.caption(
        "Filters apply to the columns each table exposes; Superset pages "
        "keep their own filters."
    )
    selected = {
        "gpu_model": st.sidebar.multiselect("GPU model", choices["gpu_model"]),
        "qos": st.sidebar.multiselect("QoS", choices["qos"]),
        "pod_phase": st.sidebar.multiselect("Pod phase", choices["pod_phase"]),
        "gpu_constraint_type": st.sidebar.multiselect(
            "GPU constraint", choices["gpu_constraint_type"]
        ),
    }
    picked = st.sidebar.date_input(
        "Date range", value=(DEFAULT_START, DEFAULT_END)
    )
    if isinstance(picked, (tuple, list)) and len(picked) == 2:
        start, end = picked
    else:
        start = end = picked
    selected["date_range"] = (start, end)

    if st.sidebar.button("Refresh data"):
        st.cache_data.clear()
        st.rerun()

    return selected


def where_clause(
    filters: dict,
    columns: set[str] | tuple[str, ...],
    alias: str = "",
    date_col: str | None = None,
    epoch: bool = False,
) -> tuple[str, dict]:
    """Build a parameterised WHERE fragment for the given filter set."""
    columns = set(columns)
    clauses: list[str] = []
    params: dict = {}
    for name in FILTER_COLUMNS:
        values = filters.get(name) or []
        if not values or name not in columns:
            continue
        key = f"p_{name}"
        clauses.append(f"{alias}{name} IN :{key}")
        params[key] = list(values)

    start, end = filters.get("date_range", (None, None))
    if date_col and date_col in columns and start and end:
        col = f"{alias}{date_col}"
        expr = f"to_date(from_unixtime({col}))" if epoch else f"to_date({col})"
        clauses.append(f"{expr} BETWEEN :p_start AND :p_end")
        params["p_start"] = str(start)
        params["p_end"] = str(end)

    return (" AND ".join(clauses) if clauses else "1=1"), params


def latest_snapshot(table: str, alias: str = "") -> str:
    """Predicate keeping only the newest pipeline snapshot."""
    return f"{alias}window_ts = (SELECT max(window_ts) FROM {table})"


def combine(*clauses: str) -> str:
    return " AND ".join(f"({c})" for c in clauses if c)


def last_refreshed() -> None:
    st.caption(f"Last refreshed {datetime.now().strftime('%H:%M:%S')}")


def fmt_int(value) -> str:
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return "0"


def fmt_usd(value) -> str:
    try:
        return f"${float(value):,.2f}"
    except (TypeError, ValueError):
        return "$0.00"


def fmt_num(value, digits: int = 2) -> str:
    try:
        return f"{float(value):,.{digits}f}"
    except (TypeError, ValueError):
        return "0"


def show_df(df: pd.DataFrame, **kwargs) -> None:
    st.dataframe(df, use_container_width=True, hide_index=True, **kwargs)

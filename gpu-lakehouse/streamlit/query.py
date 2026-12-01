"""Single Thrift query entry point for every Streamlit page."""
import re

import pandas as pd
import streamlit as st
from pyhive import hive

_PARAM_RE = re.compile(r":([A-Za-z_][A-Za-z0-9_]*)")


@st.cache_resource
def get_connection():
    return hive.Connection(
        host="spark-thrift",
        port=10000,
        username="admin",
        database="lakehouse",
    )


def _positional(sql: str, params):
    """Turn the named ``:p`` filters into PyHive-style ``%s`` placeholders."""
    if not params:
        return sql, None
    if not isinstance(params, dict):
        return sql, tuple(params)

    values = []

    def replace(match):
        key = match.group(1)
        if key not in params:
            return match.group(0)
        value = params[key]
        if isinstance(value, (list, tuple, set)):
            items = list(value)
            if not items:
                return "(NULL)"
            values.extend(items)
            return "(" + ", ".join(["%s"] * len(items)) + ")"
        values.append(value)
        return "%s"

    return _PARAM_RE.sub(replace, sql), tuple(values)


@st.cache_data(ttl=60, show_spinner="Querying Spark Thrift...")
def query(sql: str, params: dict | tuple | list | None = None) -> pd.DataFrame:
    """Run `sql` with `params` and return a DataFrame."""
    sql, params = _positional(sql, params)
    try:
        conn = get_connection()
        return pd.read_sql(sql, conn, params=params)
    except Exception as exc:  # noqa: BLE001
        st.error(
            f"Query failed: {exc}\n\n**SQL**\n```sql\n{sql}\n```\n"
            f"**params** `{params}`"
        )
        raise

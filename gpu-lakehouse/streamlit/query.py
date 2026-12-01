"""Single Thrift query entry point for every Streamlit page."""
import os

import pandas as pd
import streamlit as st
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import Engine


@st.cache_resource
def get_engine() -> Engine:
    host = os.getenv("SPARK_THRIFT_HOST", "spark-thrift")
    port = os.getenv("SPARK_THRIFT_PORT", "10000")
    user = os.getenv("SPARK_THRIFT_USER", "admin")
    uri = f"hive://{user}@{host}:{port}/lakehouse"
    return create_engine(uri, pool_pre_ping=True, pool_recycle=1800)


@st.cache_data(ttl=60, show_spinner="Querying Spark Thrift...")
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    """Run `sql` with bound `params` and return a DataFrame.

    List/tuple values are used for ``IN :param`` clauses via SQLAlchemy
    expanding bind parameters (PyHive does not support them natively).
    """
    params = params or {}
    stmt = text(sql)
    for key, value in params.items():
        if isinstance(value, (list, tuple, set)):
            stmt = stmt.bindparams(bindparam(key, expanding=True))
    try:
        with get_engine().connect() as conn:
            return pd.read_sql(stmt, conn, params=params)
    except Exception as exc:  # noqa: BLE001
        st.error(
            f"Query failed: {exc}\n\n**SQL**\n```sql\n{sql}\n```\n"
            f"**params** `{params}`"
        )
        raise

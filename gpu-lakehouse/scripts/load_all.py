"""Load both Alibaba CSVs into Postgres.

Pipeline: rename map -> canonical columns, numeric coercion, empty
strings -> NULL for ``model``/``gpu_spec``, dedupe on the primary key,
then a per-table try/except summary. Exits non-zero if any table fails.
"""
import logging
import os
import sys

import pandas as pd
from dotenv import load_dotenv

from data_loading import get_connection, load_table

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("load_all")

DATA_DIR = os.getenv("DATA_DIR", "/app/data")

NODE_CSV = os.path.join(DATA_DIR, "openb_node_list_all_node.csv")
POD_CSV = os.path.join(DATA_DIR, "openb_pod_list_gpuspec33.csv")

NODE_RENAME = {
    "sn": "sn",
    "cpu_milli": "cpu_milli",
    "memory_mib": "memory_mib",
    "gpu": "gpu",
    "model": "model",
}
POD_RENAME = {
    "name": "name",
    "cpu_milli": "cpu_milli",
    "memory_mib": "memory_mib",
    "num_gpu": "num_gpu",
    "gpu_milli": "gpu_milli",
    "gpu_spec": "gpu_spec",
    "qos": "qos",
    "pod_phase": "pod_phase",
    "creation_time": "creation_time",
    "deletion_time": "deletion_time",
    "scheduled_time": "scheduled_time",
}

NODE_COLUMNS = list(NODE_RENAME.values())
POD_COLUMNS = list(POD_RENAME.values())

INT_COLUMNS = [
    "cpu_milli", "memory_mib", "gpu", "num_gpu", "gpu_milli",
    "creation_time", "scheduled_time", "deletion_time",
]
NULLABLE_STRINGS = ["model", "gpu_spec"]


def _prepare(df, rename, pk):
    df = df.rename(columns=rename)

    missing = [c for c in rename.values() if c not in df.columns]
    if missing:
        raise ValueError(f"missing expected columns: {missing}")
    df = df[list(rename.values())].copy()

    for col in INT_COLUMNS:
        if col in df.columns:
            df[col] = (
                pd.to_numeric(df[col], errors="coerce").fillna(0).astype("int64")
            )

    for col in NULLABLE_STRINGS:
        if col in df.columns:
            values = [
                None
                if pd.isna(v) or str(v).strip() == ""
                else str(v).strip()
                for v in df[col]
            ]
            # Assign an object Series so None is preserved (apply turns it
            # into NaN, which psycopg2 would send as the string 'NaN').
            df[col] = pd.Series(values, index=df.index, dtype=object)

    before = len(df)
    df = df.drop_duplicates(subset=[pk], keep="last").reset_index(drop=True)
    dropped = before - len(df)
    if dropped:
        log.warning("%s: dropped %d duplicate %s row(s)", pk, dropped, pk)
    return df


def _rows(df, columns):
    # tolist() yields native Python scalars (psycopg2 cannot adapt numpy types)
    data = {}
    for c in columns:
        vals = df[c].tolist()
        # Guard: any residual float NaN becomes SQL NULL, never 'NaN'.
        data[c] = [
            None if (isinstance(v, float) and pd.isna(v)) else v for v in vals
        ]
    return [tuple(data[c][i] for c in columns) for i in range(len(df))]


def main():
    try:
        conn = get_connection()
    except Exception as exc:  # noqa: BLE001
        log.error("cannot connect to Postgres: %s", exc)
        return 1

    results = {}
    specs = [
        ("openb_node", NODE_CSV, NODE_RENAME, "sn", NODE_COLUMNS),
        ("openb_pod", POD_CSV, POD_RENAME, "name", POD_COLUMNS),
    ]

    try:
        for table, path, rename, pk, columns in specs:
            try:
                log.info("loading %s from %s", table, path)
                df = pd.read_csv(path, dtype=str, keep_default_na=False)
                df = _prepare(df, rename, pk)
                rows = _rows(df, columns)
                n = load_table(conn, table, columns, rows, debug_rows=True)
                results[table] = ("OK", n)
            except Exception as exc:  # noqa: BLE001
                conn.rollback()
                log.exception("%s failed: %s", table, exc)
                results[table] = ("FAIL", str(exc))
    finally:
        conn.close()

    print("\n=== load summary ===")
    failed = False
    for table, (status, info) in results.items():
        print(f"{table:12s} {status:4s} {info}")
        if status == "FAIL":
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

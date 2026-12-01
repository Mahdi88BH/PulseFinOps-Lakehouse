"""Phase 10: export Gold snapshots to CSV through the Spark Thrift Server.

Writes into ``<exports-dir>/reports``:
  finops_gpu_cost_attribution.csv
  pod_scheduling_eligibility.csv
  gpu_pool_supply_vs_demand.csv

By default each file contains the newest Gold snapshot (MAX(window_ts)).
Pass ``--all-windows`` to dump every accumulated snapshot instead.

Run from the repository root (host with pyhive installed):
    python opencloud/export_gold.py

Run inside the Compose network (for example from the Streamlit image):
    python /opt/opencloud/export_gold.py \
        --host spark-thrift --exports-dir /opt/exports
"""
import argparse
import csv
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TABLES = (
    "finops_gpu_cost_attribution",
    "pod_scheduling_eligibility",
    "gpu_pool_supply_vs_demand",
)


def _sql(table: str, all_windows: bool) -> str:
    fq = f"lakehouse.gold.{table}"
    if all_windows:
        return f"SELECT * FROM {fq}"
    return (
        f"SELECT * FROM {fq} "
        f"WHERE window_ts = (SELECT max(window_ts) FROM {fq})"
    )


def _columns(cursor) -> list[str]:
    return [str(col[0]).split(".")[-1] for col in cursor.description]


def export_table(conn, table: str, out_dir: Path, all_windows: bool) -> int:
    cursor = conn.cursor()
    try:
        cursor.execute(_sql(table, all_windows))
        path = out_dir / f"{table}.csv"
        rows = 0
        with open(path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(_columns(cursor))
            while True:
                batch = cursor.fetchmany(5000)
                if not batch:
                    break
                writer.writerows(batch)
                rows += len(batch)
        print(f"wrote {path} ({rows} rows)")
        return rows
    finally:
        cursor.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--host",
        default=os.getenv("SPARK_THRIFT_HOST", "localhost"),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("SPARK_THRIFT_PORT", "10000")),
    )
    parser.add_argument(
        "--user",
        default=os.getenv("SPARK_THRIFT_USER", "admin"),
    )
    parser.add_argument(
        "--database",
        default=os.getenv("SPARK_THRIFT_DB", "lakehouse"),
    )
    parser.add_argument(
        "--exports-dir",
        default=os.getenv("EXPORTS_DIR", str(ROOT / "exports")),
    )
    parser.add_argument(
        "--all-windows",
        action="store_true",
        help="dump every Gold snapshot instead of only MAX(window_ts)",
    )
    args = parser.parse_args(argv)

    out_dir = Path(args.exports_dir) / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        from pyhive import hive
    except ImportError:
        print(
            "ERROR: pyhive is required. Run inside the Streamlit image or "
            "install pyhive thrift-sasl pure-sasl.",
            file=sys.stderr,
        )
        return 1

    try:
        conn = hive.Connection(
            host=args.host,
            port=args.port,
            username=args.user,
            database=args.database,
        )
    except Exception as exc:  # noqa: BLE001
        print(
            f"ERROR: cannot connect to {args.host}:{args.port}: {exc}",
            file=sys.stderr,
        )
        return 1

    try:
        for table in TABLES:
            export_table(conn, table, out_dir, args.all_windows)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

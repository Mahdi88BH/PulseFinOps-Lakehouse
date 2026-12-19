#!/usr/bin/env python3
"""Stream CSV rows into Postgres one at a time for live CDC demos.

Run inside the loader image with the project scripts and data directories
mounted:

    docker compose run --rm \
      -v "${PWD}/scripts:/app/scripts:ro" \
      -v "${PWD}/data:/app/data:ro" \
      loader python /app/scripts/live_stream_loader.py --mode upsert --delay 0.3

Modes:
  upsert  INSERT ... ON CONFLICT DO UPDATE; safe for an already-loaded database.
  reset   TRUNCATE both tables first, then insert row-by-row.

Every row is committed separately so Debezium sees each WAL change immediately.
Use --mutate-every 20 to periodically emit op:u and op:d events as well.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from itertools import zip_longest
from pathlib import Path
from typing import Any, Sequence

from dotenv import load_dotenv

from data_loading import get_connection

NODE_TABLE = "openb_node"
NODE_PK = "sn"
NODE_COLUMNS = ("sn", "cpu_milli", "memory_mib", "gpu", "model")
NODE_INT_COLUMNS = {"cpu_milli", "memory_mib", "gpu"}
NODE_NULLABLE_STRINGS = {"model"}

POD_TABLE = "openb_pod"
POD_PK = "name"
POD_COLUMNS = (
    "name",
    "cpu_milli",
    "memory_mib",
    "num_gpu",
    "gpu_milli",
    "gpu_spec",
    "qos",
    "pod_phase",
    "creation_time",
    "scheduled_time",
    "deletion_time",
)
POD_INT_COLUMNS = {
    "cpu_milli",
    "memory_mib",
    "num_gpu",
    "gpu_milli",
    "creation_time",
    "scheduled_time",
    "deletion_time",
}
POD_NULLABLE_STRINGS = {"gpu_spec"}

NODE_CSV = "openb_node_list_all_node.csv"
POD_CSV = "openb_pod_list_gpuspec33.csv"


def _default_data_dir() -> Path:
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        return Path(env_dir)
    if Path("/app/data").is_dir():
        return Path("/app/data")
    return Path(__file__).resolve().parents[1] / "data"


def _coerce_int(value: Any) -> int:
    text = "" if value is None else str(value).strip()
    if not text:
        return 0
    try:
        return int(float(text))
    except (TypeError, ValueError):
        return 0


def _coerce_str(value: Any, nullable: bool) -> str | None:
    text = "" if value is None else str(value).strip()
    if nullable and not text:
        return None
    return text


def read_csv_rows(
    path: Path,
    columns: Sequence[str],
    pk: str,
    int_columns: set[str],
    nullable_strings: set[str],
) -> list[tuple[Any, ...]]:
    """Read CSV rows, coerce values, and de-duplicate by primary key."""
    if not path.is_file():
        raise FileNotFoundError(f"CSV not found: {path}")

    rows_by_pk: dict[str, tuple[Any, ...]] = {}
    raw_count = 0
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None:
            raise ValueError(f"{path}: missing CSV header")
        missing = [column for column in columns if column not in reader.fieldnames]
        if missing:
            raise ValueError(f"{path}: missing columns {missing}")
        for raw in reader:
            raw_count += 1
            values: list[Any] = []
            for column in columns:
                value = raw.get(column)
                if column in int_columns:
                    values.append(_coerce_int(value))
                else:
                    values.append(
                        _coerce_str(value, column in nullable_strings)
                    )
            row = tuple(values)
            rows_by_pk[str(row[columns.index(pk)])] = row

    dropped = raw_count - len(rows_by_pk)
    if dropped:
        print(
            f"{path.name}: dropped {dropped} duplicate {pk} row(s)",
            flush=True,
        )
    return list(rows_by_pk.values())


def _upsert_sql(table: str, columns: Sequence[str], pk: str) -> str:
    column_list = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    assignments = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in columns if column != pk
    )
    return (
        f"INSERT INTO {table} ({column_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({pk}) DO UPDATE SET {assignments} "
        "RETURNING (xmax = 0) AS inserted"
    )


def _apply_row(conn: Any, sql: str, row: tuple[Any, ...]) -> bool:
    """Execute one upsert, commit immediately, and return True if inserted."""
    with conn.cursor() as cur:
        cur.execute(sql, row)
        result = cur.fetchone()
    conn.commit()
    return bool(result and result[0])


def _truncate(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {NODE_TABLE}, {POD_TABLE}")
    conn.commit()


def _execute_one(conn: Any, sql: str, params: tuple[Any, ...]) -> bool:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        result = cur.fetchone()
    conn.commit()
    return bool(result)


def _mutate(
    conn: Any,
    mutation_number: int,
    node_row: tuple[Any, ...] | None,
    pod_row: tuple[Any, ...] | None,
) -> None:
    """Emit one synthetic update or delete to demonstrate op:u / op:d."""
    if mutation_number % 2 == 1:
        if node_row is not None:
            pk = node_row[0]
            sql = (
                f"UPDATE {NODE_TABLE} SET cpu_milli = COALESCE(cpu_milli, 0) + 1 "
                f"WHERE {NODE_PK} = %s RETURNING {NODE_PK}"
            )
            if _execute_one(conn, sql, (pk,)):
                print(f"  mutation: node {pk} UPDATED (op:u)", flush=True)
        elif pod_row is not None:
            pk = pod_row[0]
            sql = (
                f"UPDATE {POD_TABLE} SET cpu_milli = COALESCE(cpu_milli, 0) + 1 "
                f"WHERE {POD_PK} = %s RETURNING {POD_PK}"
            )
            if _execute_one(conn, sql, (pk,)):
                print(f"  mutation: pod {pk} UPDATED (op:u)", flush=True)
        return

    if pod_row is not None:
        pk = pod_row[0]
        sql = f"DELETE FROM {POD_TABLE} WHERE {POD_PK} = %s RETURNING {POD_PK}"
        if _execute_one(conn, sql, (pk,)):
            print(f"  mutation: pod {pk} DELETED (op:d)", flush=True)
    elif node_row is not None:
        pk = node_row[0]
        sql = f"DELETE FROM {NODE_TABLE} WHERE {NODE_PK} = %s RETURNING {NODE_PK}"
        if _execute_one(conn, sql, (pk,)):
            print(f"  mutation: node {pk} DELETED (op:d)", flush=True)


def _print_progress(
    cycle: int,
    node_row: tuple[Any, ...] | None,
    node_result: str | None,
    pod_row: tuple[Any, ...] | None,
    pod_result: str | None,
    counts: dict[str, int],
) -> None:
    node_pk = node_row[0] if node_row is not None else "-"
    pod_pk = pod_row[0] if pod_row is not None else "-"
    node_state = node_result or "skipped"
    pod_state = pod_result or "skipped"
    print(
        f"[{cycle:05d}] node {node_pk} {node_state} | "
        f"pod {pod_pk} {pod_state} | "
        f"totals: nodes {counts['node_total']} "
        f"(c={counts['node_created']}, u={counts['node_updated']}), "
        f"pods {counts['pod_total']} "
        f"(c={counts['pod_created']}, u={counts['pod_updated']})",
        flush=True,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Insert/update Alibaba node and pod CSV rows one at a time so "
            "Debezium emits a live CDC stream to Kafka."
        )
    )
    parser.add_argument(
        "--mode",
        choices=("upsert", "reset"),
        default="upsert",
        help=(
            "upsert (default): ON CONFLICT DO UPDATE, safe for an existing DB; "
            "reset: truncate both tables first"
        ),
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.3,
        help="Seconds to sleep after each row step (default: 0.3)",
    )
    parser.add_argument(
        "--mutate-every",
        type=int,
        default=0,
        help=(
            "Every N cycles also run a synthetic UPDATE/DELETE to emit "
            "op:u / op:d; 0 disables (default: 0)"
        ),
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Directory containing the two CSV files (default: DATA_DIR or ./data)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Stop after N interleaved cycles; 0 means all rows (default: 0)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.delay < 0:
        parser.error("--delay must be >= 0")
    if args.mutate_every < 0:
        parser.error("--mutate-every must be >= 0")
    if args.limit < 0:
        parser.error("--limit must be >= 0")

    load_dotenv()
    data_dir = Path(args.data_dir) if args.data_dir else _default_data_dir()
    node_path = data_dir / NODE_CSV
    pod_path = data_dir / POD_CSV

    try:
        nodes = read_csv_rows(
            node_path,
            NODE_COLUMNS,
            NODE_PK,
            NODE_INT_COLUMNS,
            NODE_NULLABLE_STRINGS,
        )
        pods = read_csv_rows(
            pod_path,
            POD_COLUMNS,
            POD_PK,
            POD_INT_COLUMNS,
            POD_NULLABLE_STRINGS,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"error reading CSVs: {exc}", file=sys.stderr)
        return 2

    if not nodes and not pods:
        print("nothing to load", flush=True)
        return 0

    try:
        conn = get_connection()
    except Exception as exc:  # noqa: BLE001
        print(f"error connecting to Postgres: {exc}", file=sys.stderr)
        return 1

    node_sql = _upsert_sql(NODE_TABLE, NODE_COLUMNS, NODE_PK)
    pod_sql = _upsert_sql(POD_TABLE, POD_COLUMNS, POD_PK)
    counts = {
        "node_total": 0,
        "node_created": 0,
        "node_updated": 0,
        "pod_total": 0,
        "pod_created": 0,
        "pod_updated": 0,
    }
    cycle = 0
    mutations = 0

    try:
        if args.mode == "reset":
            _truncate(conn)
            print(
                f"reset: truncated {NODE_TABLE} and {POD_TABLE}",
                flush=True,
            )

        pairs = zip_longest(nodes, pods, fillvalue=None)
        for cycle, (node_row, pod_row) in enumerate(pairs, start=1):
            if args.limit and cycle > args.limit:
                cycle -= 1
                break

            node_result = None
            if node_row is not None:
                inserted = _apply_row(conn, node_sql, node_row)
                node_result = "INSERTED" if inserted else "UPDATED"
                counts["node_total"] += 1
                counts["node_created" if inserted else "node_updated"] += 1
                if args.delay:
                    time.sleep(args.delay)

            pod_result = None
            if pod_row is not None:
                inserted = _apply_row(conn, pod_sql, pod_row)
                pod_result = "INSERTED" if inserted else "UPDATED"
                counts["pod_total"] += 1
                counts["pod_created" if inserted else "pod_updated"] += 1
                if args.delay:
                    time.sleep(args.delay)

            _print_progress(
                cycle,
                node_row,
                node_result,
                pod_row,
                pod_result,
                counts,
            )

            if args.mutate_every and cycle % args.mutate_every == 0:
                mutations += 1
                _mutate(conn, mutations, node_row, pod_row)
                if args.delay:
                    time.sleep(args.delay)
    except KeyboardInterrupt:
        print("\nstopped by user", flush=True)
    except Exception as exc:  # noqa: BLE001
        conn.rollback()
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    print(
        f"done: cycles={cycle}, "
        f"nodes={counts['node_total']} "
        f"(c={counts['node_created']}, u={counts['node_updated']}), "
        f"pods={counts['pod_total']} "
        f"(c={counts['pod_created']}, u={counts['pod_updated']}), "
        f"mutations={mutations}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

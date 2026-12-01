"""CSV -> Postgres loader primitives.

Batch inserts via psycopg2 ``executemany``. When ``debug_rows=True`` a
failed batch is retried row-by-row so the offending record is printed,
and the error is re-raised (never swallowed).
"""
import logging
import os

import psycopg2

log = logging.getLogger(__name__)


def get_connection():
    """Open a psycopg2 connection from environment variables."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "alibaba_db"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def _insert_sql(table, columns):
    cols = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    return f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"


def load_table(conn, table, columns, rows, debug_rows=True):
    """Insert ``rows`` (list of tuples) into ``table``.

    Returns the number of rows inserted. Raises on failure; with
    ``debug_rows=True`` it first isolates and logs each bad row.
    """
    if not rows:
        log.info("%s: nothing to insert", table)
        return 0

    sql = _insert_sql(table, columns)
    with conn.cursor() as cur:
        try:
            cur.executemany(sql, rows)
            conn.commit()
            log.info("%s: inserted %d rows", table, len(rows))
            return len(rows)
        except Exception as exc:
            conn.rollback()
            log.error("%s: batch insert failed: %s", table, exc)
            if not debug_rows:
                raise

            bad = []
            for idx, row in enumerate(rows):
                try:
                    cur.execute(sql, row)
                    conn.commit()
                except Exception as row_exc:  # noqa: BLE001
                    conn.rollback()
                    bad.append((idx, row, str(row_exc).strip()))
                    log.error(
                        "%s: row %d failed: %s | row=%r",
                        table, idx, row_exc, row,
                    )
            if bad:
                raise RuntimeError(
                    f"{table}: {len(bad)} row(s) failed; first={bad[0]}"
                ) from exc
            log.info("%s: all %d rows inserted after row isolation", table, len(rows))
            return len(rows)

#!/usr/bin/env bash
# Boot Airflow for local dev: ensure airflow_meta exists, migrate, create an
# admin user, then run the scheduler and webserver in this container.
set -euo pipefail

: "${AIRFLOW_ADMIN_USER:=admin}"
: "${AIRFLOW_ADMIN_PASSWORD:=admin}"
: "${AIRFLOW_ADMIN_EMAIL:=admin@example.com}"
: "${POSTGRES_HOST:=postgres}"
: "${POSTGRES_PORT:=5432}"
: "${POSTGRES_USER:=postgres}"
: "${POSTGRES_DB:=alibaba_db}"
: "${POSTGRES_PASSWORD:=}"

echo "Ensuring airflow_meta database exists..."
python - <<'PY'
import os
import time

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

host = os.environ.get("POSTGRES_HOST", "postgres")
port = os.environ.get("POSTGRES_PORT", "5432")
user = os.environ.get("POSTGRES_USER", "postgres")
password = os.environ.get("POSTGRES_PASSWORD", "")
target = "airflow_meta"

for attempt in range(1, 61):
    try:
        conn = psycopg2.connect(
            host=host, port=port, user=user, password=password,
            dbname="postgres",
        )
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s", (target,)
            )
            if cur.fetchone():
                print(f"{target} already exists")
            else:
                cur.execute(f'CREATE DATABASE "{target}"')
                print(f"created {target}")
        conn.close()
        break
    except Exception as exc:  # noqa: BLE001
        print(f"waiting for Postgres ({attempt}/60): {exc}")
        time.sleep(2)
else:
    raise SystemExit("Postgres did not become ready")
PY

echo "Migrating Airflow metadata DB..."
airflow db migrate

echo "Ensuring Airflow admin user exists..."
airflow users create \
  --username "${AIRFLOW_ADMIN_USER}" \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email "${AIRFLOW_ADMIN_EMAIL}" \
  --password "${AIRFLOW_ADMIN_PASSWORD}" || true

echo "Starting scheduler (background) and webserver (foreground)..."
airflow scheduler &
SCHEDULER_PID=$!
trap 'kill "${SCHEDULER_PID}" 2>/dev/null || true' EXIT
exec airflow webserver

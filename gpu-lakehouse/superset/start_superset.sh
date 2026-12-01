#!/usr/bin/env bash
# Boot Superset for local dev: ensure superset_meta exists, migrate, create an
# admin, start gunicorn, then bootstrap the Spark SQL DB / datasets /
# dashboards once the server is healthy.
set -euo pipefail

: "${SUPERSET_ADMIN_USER:=admin}"
: "${SUPERSET_ADMIN_PASSWORD:=admin}"
: "${SUPERSET_ADMIN_EMAIL:=admin@example.com}"
: "${SUPERSET_PORT:=8088}"
: "${POSTGRES_HOST:=postgres}"
: "${POSTGRES_PORT:=5432}"
: "${POSTGRES_USER:=postgres}"
: "${POSTGRES_PASSWORD:=}"

echo "Ensuring superset_meta database exists..."
python - <<'PY'
import os
import time

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

host = os.environ.get("POSTGRES_HOST", "postgres")
port = os.environ.get("POSTGRES_PORT", "5432")
user = os.environ.get("POSTGRES_USER", "postgres")
password = os.environ.get("POSTGRES_PASSWORD", "")
target = "superset_meta"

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

echo "Upgrading Superset metadata DB..."
superset db upgrade

echo "Ensuring Superset admin user exists..."
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" \
  --firstname Admin \
  --lastname User \
  --email "${SUPERSET_ADMIN_EMAIL}" \
  --password "${SUPERSET_ADMIN_PASSWORD}" || true

echo "Initializing Superset roles/permissions..."
superset init

echo "Starting Superset (gunicorn) on :${SUPERSET_PORT}..."
gunicorn \
  --bind "0.0.0.0:${SUPERSET_PORT}" \
  --workers 2 \
  --worker-class gthread \
  --threads 20 \
  --timeout 120 \
  --limit-request-line 0 \
  --limit-request-field_size 0 \
  "superset.app:create_app()" &
GUNICORN_PID=$!
trap 'kill "${GUNICORN_PID}" 2>/dev/null || true' EXIT

echo "Waiting for Superset health..."
python - <<PY
import time
import urllib.request

url = "http://localhost:${SUPERSET_PORT}/health"
for _ in range(180):
    try:
        if urllib.request.urlopen(url, timeout=3).status == 200:
            print("Superset is healthy")
            break
    except Exception:  # noqa: BLE001
        pass
    time.sleep(1)
else:
    raise SystemExit("Superset did not become healthy")
PY

echo "Bootstrapping Spark SQL database, datasets and dashboards..."
python /opt/superset/bootstrap_superset.py \
  || echo "WARN: Superset bootstrap failed; rerun with 'make superset-bootstrap'"

wait "${GUNICORN_PID}"

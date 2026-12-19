#!/usr/bin/env bash
# Start the local MLflow tracking server after idempotently creating mlflow_meta.
set -euo pipefail

: "${POSTGRES_HOST:=postgres}"
: "${POSTGRES_PORT:=5432}"
: "${POSTGRES_USER:=postgres}"
: "${POSTGRES_PASSWORD:=}"
: "${MLFLOW_BACKEND_STORE_URI:=postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@${POSTGRES_HOST}:${POSTGRES_PORT}/mlflow_meta}"
: "${MLFLOW_ARTIFACT_ROOT:=/mlflow/artifacts}"

echo "Waiting for Postgres..."
python - <<'PY'
import os
import sys
import time

import psycopg2

host = os.environ.get("POSTGRES_HOST", "postgres")
port = int(os.environ.get("POSTGRES_PORT", "5432"))
user = os.environ.get("POSTGRES_USER", "postgres")
password = os.environ.get("POSTGRES_PASSWORD", "")

for attempt in range(1, 61):
    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            dbname="postgres",
            connect_timeout=5,
        )
        conn.close()
        print("Postgres OK")
        break
    except Exception as exc:  # noqa: BLE001
        print(f"Waiting for Postgres ({attempt}/60): {exc}")
        time.sleep(2)
else:
    print("ERROR: Postgres did not become reachable", file=sys.stderr)
    raise SystemExit(1)
PY

echo "Ensuring mlflow_meta database..."
python - <<'PY'
import os
import sys

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

host = os.environ.get("POSTGRES_HOST", "postgres")
port = int(os.environ.get("POSTGRES_PORT", "5432"))
user = os.environ.get("POSTGRES_USER", "postgres")
password = os.environ.get("POSTGRES_PASSWORD", "")
target = "mlflow_meta"

try:
    conn = psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname="postgres",
        connect_timeout=5,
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
except Exception as exc:  # noqa: BLE001
    print(f"ERROR: failed ensuring {target} database: {exc}", file=sys.stderr)
    raise SystemExit(1)

print("mlflow_meta ready")
PY

echo "Preparing MLflow artifact root at ${MLFLOW_ARTIFACT_ROOT}..."
if ! mkdir -p "${MLFLOW_ARTIFACT_ROOT}"; then
  echo "ERROR: cannot create MLflow artifact root ${MLFLOW_ARTIFACT_ROOT}" >&2
  exit 1
fi
probe="${MLFLOW_ARTIFACT_ROOT}/.write-test.$$"
if ! ( : > "${probe}" ) 2>/dev/null; then
  echo "ERROR: MLflow artifact root ${MLFLOW_ARTIFACT_ROOT} is not writable" >&2
  exit 1
fi
rm -f "${probe}"

echo "Starting MLflow server on 0.0.0.0:5000..."
# Clients upload through the server via the mlflow-artifacts:/ proxy URI; the
# server stores those artifacts under MLFLOW_ARTIFACT_ROOT on the shared volume.
exec mlflow server \
  --host 0.0.0.0 \
  --port 5000 \
  --backend-store-uri "${MLFLOW_BACKEND_STORE_URI}" \
  --default-artifact-root "mlflow-artifacts:/" \
  --serve-artifacts \
  --artifacts-destination "${MLFLOW_ARTIFACT_ROOT}"

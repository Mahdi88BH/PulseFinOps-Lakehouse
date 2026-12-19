#!/usr/bin/env bash
# Wait for the MLflow server and a registered model stage, then serve the model.
#
# MLflow 2.17.2 supports stage-based Model Registry URIs, so this project uses
# the Production stage consistently (notebook, serving and Streamlit).
set -euo pipefail

# The mounted repository code must be importable when MLflow unpickles the
# registered pyfunc wrapper (pod_failure_model.py).
export PYTHONPATH="/opt/app/mlflow:/opt/app/spark${PYTHONPATH:+:${PYTHONPATH}}"

: "${MLFLOW_TRACKING_URI:=http://mlflow:5000}"
: "${MLFLOW_SERVING_PORT:=5001}"
: "${MODEL_NAME:=pod_failure_classifier}"
: "${MODEL_STAGE:=Production}"

echo "Waiting for MLflow at ${MLFLOW_TRACKING_URI}..."
python - <<'PY'
import os
import time
import urllib.request

tracking = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/")
url = f"{tracking}/health"
for attempt in range(1, 181):
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            if response.status == 200:
                print("MLflow is healthy")
                break
    except Exception as exc:  # noqa: BLE001
        print(f"waiting for MLflow ({attempt}/180): {exc}")
    time.sleep(2)
else:
    raise SystemExit(f"MLflow did not become healthy at {url}")
PY

echo "Waiting for ${MODEL_NAME} stage ${MODEL_STAGE}..."
python - <<'PY'
import os
import time

from mlflow.tracking import MlflowClient

tracking = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
name = os.environ.get("MODEL_NAME", "pod_failure_classifier")
stage = os.environ.get("MODEL_STAGE", "Production")
client = MlflowClient(tracking_uri=tracking)

for attempt in range(1, 361):
    try:
        versions = client.get_latest_versions(name, stages=[stage])
        if versions:
            version = versions[0].version
            print(f"found {name} version {version} in stage {stage}")
            break
    except Exception as exc:  # noqa: BLE001
        print(f"waiting for registered model ({attempt}/360): {exc}")
    if attempt == 1 or attempt % 6 == 0:
        print(f"still waiting for {name} in stage {stage} ({attempt}/360)")
    time.sleep(5)
else:
    raise SystemExit(
        f"{name} never reached stage {stage}; run the ML notebook first"
    )
PY

echo "Serving ${MODEL_NAME} (${MODEL_STAGE}) on :${MLFLOW_SERVING_PORT}..."
exec mlflow models serve \
  -m "models:/${MODEL_NAME}/${MODEL_STAGE}" \
  --host 0.0.0.0 \
  --port "${MLFLOW_SERVING_PORT}" \
  --env-manager=local

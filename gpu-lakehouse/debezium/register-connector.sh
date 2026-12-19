#!/usr/bin/env bash
# Register the Postgres pgoutput connector with Debezium Connect.
#
# Idempotent: if the connector already exists its config is PUT (updated),
# otherwise it is POSTed. Then waits for the connector to reach RUNNING.
#
# Usage:
#   ./register-connector.sh               # create/update + wait for RUNNING
#   ./register-connector.sh --print-config  # print the connector JSON only
#
# Env overrides: CONNECT_URL (default http://localhost:8083),
#                CONNECTOR_JSON_FILE (default debezium/connector.json),
#                CONNECTOR_NAME (default name from the JSON file)
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONNECTOR_JSON_FILE="${CONNECTOR_JSON_FILE:-${SCRIPT_DIR}/connector.json}"

if [ ! -f "$CONNECTOR_JSON_FILE" ]; then
  echo "ERROR: connector JSON not found at ${CONNECTOR_JSON_FILE}" >&2
  exit 1
fi

CONNECTOR_JSON="$(cat "$CONNECTOR_JSON_FILE")"
CONNECTOR_NAME="${CONNECTOR_NAME:-$(
  printf '%s' "$CONNECTOR_JSON" | python3 -c \
    'import sys,json; print(json.load(sys.stdin)["name"])'
)}"

if [ "${1:-}" = "--print-config" ]; then
  printf '%s\n' "$CONNECTOR_JSON"
  exit 0
fi

echo "Waiting for Debezium Connect at ${CONNECT_URL} ..."
ready=0
for _ in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" -ne 1 ]; then
  echo "ERROR: Debezium Connect not reachable at ${CONNECT_URL}" >&2
  exit 1
fi

CONFIG_ONLY=$(printf '%s' "$CONNECTOR_JSON" \
  | python3 -c 'import sys,json; print(json.dumps(json.load(sys.stdin)["config"]))')

if curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" >/dev/null; then
  echo "Connector '${CONNECTOR_NAME}' exists -> updating config (PUT)"
  curl -sf -X PUT -H 'Content-Type: application/json' \
    --data "${CONFIG_ONLY}" \
    "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" >/dev/null
else
  echo "Creating connector '${CONNECTOR_NAME}'"
  curl -sf -X POST -H 'Content-Type: application/json' \
    --data "${CONNECTOR_JSON}" \
    "${CONNECT_URL}/connectors" >/dev/null
fi

echo "Waiting for connector state RUNNING ..."
for _ in $(seq 1 60); do
  status=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)
  state=$(printf '%s' "$status" | python3 -c \
    'import sys,json; d=json.load(sys.stdin); print(d.get("connector",{}).get("state",""))' \
    2>/dev/null || true)
  echo "  state=${state:-unknown}"
  if [ "$state" = "RUNNING" ]; then
    printf '%s\n' "$status" | python3 -m json.tool
    echo "Connector '${CONNECTOR_NAME}' is RUNNING"
    exit 0
  fi
  sleep 2
done

echo "ERROR: connector did not reach RUNNING" >&2
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true
exit 1

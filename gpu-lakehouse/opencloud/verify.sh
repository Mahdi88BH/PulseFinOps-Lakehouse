#!/usr/bin/env bash
# Confirm a synced exports file is visible over Nextcloud WebDAV.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "${ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/.env"
  set +a
fi

BASE="${NEXTCLOUD_URL:-http://localhost:${NEXTCLOUD_PORT:-8085}}"
USER="${NEXTCLOUD_ADMIN_USER:-admin}"
PASS="${NEXTCLOUD_ADMIN_PASSWORD:-admin}"
REMOTE="${NEXTCLOUD_REMOTE_DIR:-exports}"
FILE="${1:-reports/gpu_pool_supply_vs_demand.csv}"
URL="${BASE%/}/remote.php/dav/files/${USER}/${REMOTE}/${FILE}"

echo "WebDAV URL: ${URL}"
code="$(curl -s -o /dev/null -w '%{http_code}' \
  -u "${USER}:${PASS}" -X PROPFIND -H 'Depth: 0' "${URL}")"
echo "PROPFIND status: ${code}"
if [[ "${code}" == "207" ]]; then
  echo "OK: ${REMOTE}/${FILE} is visible in Nextcloud."
  exit 0
fi
echo "FAIL: expected 207 Multi-Status for ${URL} (got ${code})." >&2
echo "Run 'make exports' and 'make sync-exports' first." >&2
exit 1

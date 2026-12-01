#!/usr/bin/env bash
# Upload ./exports to Nextcloud over WebDAV (idempotent).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "${ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/.env"
  set +a
fi

# Inside Compose, "nextcloud" resolves to the Nextcloud service and port 80 is
# the container port; the host maps it to NEXTCLOUD_PORT (usually 8085).
# Override NEXTCLOUD_URL when running this script outside the Compose network.
BASE="${NEXTCLOUD_URL:-http://nextcloud:80}"
USER="${NEXTCLOUD_ADMIN_USER:-admin}"
PASS="${NEXTCLOUD_ADMIN_PASSWORD:-admin}"
REMOTE="${NEXTCLOUD_REMOTE_DIR:-exports}"
DAV="${BASE%/}/remote.php/dav/files/${USER}"

if ! command -v curl >/dev/null 2>&1; then
  echo "ERROR: curl is required for WebDAV sync" >&2
  exit 1
fi

WAIT_SECONDS=300
echo "Waiting for Nextcloud at ${BASE} (up to ${WAIT_SECONDS}s) ..."
for _ in $(seq 1 $((WAIT_SECONDS / 2))); do
  if curl -sf "${BASE}/status.php" 2>/dev/null | grep -q '"installed":true'; then
    break
  fi
  sleep 2
done
if ! curl -sf "${BASE}/status.php" 2>/dev/null | grep -q '"installed":true'; then
  echo "ERROR: Nextcloud not installed/ready at ${BASE}" >&2
  exit 1
fi

mkcol() {
  curl -s --retry 3 --retry-delay 2 -u "${USER}:${PASS}" \
    -X MKCOL "${DAV}/$1" >/dev/null || true
}

for dir in "${REMOTE}" \
           "${REMOTE}/yaml" \
           "${REMOTE}/sql" \
           "${REMOTE}/reports" \
           "${REMOTE}/dashboard_snapshots" \
           "${REMOTE}/dashboard_snapshots/superset" \
           "${REMOTE}/dashboard_snapshots/streamlit"; do
  mkcol "${dir}"
done

cd "${ROOT}/exports"
count=0
while IFS= read -r file; do
  rel="${file#./}"
  curl -sf --retry 3 --retry-delay 2 -u "${USER}:${PASS}" \
    -T "${file}" "${DAV}/${REMOTE}/${rel}" >/dev/null
  echo "uploaded ${REMOTE}/${rel}"
  count=$((count + 1))
done < <(find . -type f ! -name '.gitkeep' | sort)

echo "Synced ${count} file(s) to ${DAV}/${REMOTE}/"

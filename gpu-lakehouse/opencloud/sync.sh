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

BASE="${NEXTCLOUD_URL:-http://localhost:${NEXTCLOUD_PORT:-8085}}"
USER="${NEXTCLOUD_ADMIN_USER:-admin}"
PASS="${NEXTCLOUD_ADMIN_PASSWORD:-admin}"
REMOTE="${NEXTCLOUD_REMOTE_DIR:-exports}"
DAV="${BASE%/}/remote.php/dav/files/${USER}"

echo "Waiting for Nextcloud at ${BASE} ..."
for _ in $(seq 1 90); do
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
  curl -s -u "${USER}:${PASS}" -X MKCOL "${DAV}/$1" >/dev/null || true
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
  curl -sf -u "${USER}:${PASS}" -T "${file}" "${DAV}/${REMOTE}/${rel}" \
    >/dev/null
  echo "uploaded ${REMOTE}/${rel}"
  count=$((count + 1))
done < <(find . -type f ! -name '.gitkeep' | sort)

echo "Synced ${count} file(s) to ${DAV}/${REMOTE}/"

# OpenCloud sharing layer

Preferred implementation: **Nextcloud** (OSS, WebDAV-native), running as the
`nextcloud` compose service. The plain `./exports/` folder remains usable on
its own; WebDAV sync is the sharing step.

## Access

| Item | Value |
|------|-------|
| URL from host | `http://localhost:8085` (`NEXTCLOUD_PORT`) |
| URL inside Compose | `http://nextcloud:80` |
| WebDAV inside Compose | `http://nextcloud:80/remote.php/dav/files/<user>/` |
| WebDAV from host | `http://localhost:8085/remote.php/dav/files/<user>/` |
| User | `NEXTCLOUD_ADMIN_USER` (default `admin`) |
| Password | `NEXTCLOUD_ADMIN_PASSWORD` from `.env` |
| Storage | SQLite in the `nextcloud_data` volume |

`opencloud/sync.sh` defaults to the Compose-internal URL
`http://nextcloud:80`. When running it from the host, set
`NEXTCLOUD_URL=http://localhost:8085` (the `make sync-exports` target does
this automatically).

## Folder mapping

```
./exports/yaml/                            -> /exports/yaml/
./exports/sql/                             -> /exports/sql/
./exports/reports/                         -> /exports/reports/
./exports/dashboard_snapshots/superset/    -> /exports/dashboard_snapshots/superset/
./exports/dashboard_snapshots/streamlit/   -> /exports/dashboard_snapshots/streamlit/
```

## Gold CSV export through Spark Thrift

`opencloud/export_gold.py` connects to the Spark Thrift Server with PyHive and
writes the latest snapshot of each Gold table into `exports/reports/`:

```
exports/reports/finops_gpu_cost_attribution.csv
exports/reports/pod_scheduling_eligibility.csv
exports/reports/gpu_pool_supply_vs_demand.csv
```

It defaults to `MAX(window_ts)` per table; pass `--all-windows` to dump every
accumulated snapshot. Run it on the host if PyHive is installed, or inside the
Compose network using the Streamlit image:

```bash
docker compose run --rm --no-deps --entrypoint python \
  -v "${PWD}/opencloud:/opt/opencloud:ro" \
  -v "${PWD}/exports:/opt/exports" \
  streamlit /opt/opencloud/export_gold.py \
  --host spark-thrift --exports-dir /opt/exports
```

## Publish and verify

```bash
docker compose up -d nextcloud

# Inside the Compose network (sync.sh default: http://nextcloud:80)
bash opencloud/sync.sh

# From the host (Make target sets NEXTCLOUD_URL=http://localhost:8085)
make sync-exports

# Verify from the host
make verify-opencloud             # PROPFIND reports/gpu_pool_supply_vs_demand.csv
```

`opencloud/sync.sh` waits for `status.php` to report `"installed":true`,
creates the folder tree, then uploads every file under `./exports`
(idempotent overwrite). `opencloud/verify.sh` expects HTTP **207
Multi-Status** from a WebDAV PROPFIND on a synced report.

## Notes

- Credentials come from `.env`; nothing is hardcoded in committed files.
- The Nextcloud admin is auto-created on first boot from the env vars.
- To use a different remote root, set `NEXTCLOUD_REMOTE_DIR`.
- For HTTPS/proxied deployments set `OVERWRITEPROTOCOL` and add the public
  host to `NEXTCLOUD_TRUSTED_DOMAINS`.

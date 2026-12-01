# OpenCloud sharing layer

Preferred implementation: **Nextcloud** (OSS, WebDAV-native), running as the
`nextcloud` compose service. The plain `./exports/` folder remains usable on
its own; WebDAV sync is the sharing step.

## Access

| Item | Value |
|------|-------|
| URL | `http://localhost:8085` (`NEXTCLOUD_PORT`) |
| WebDAV | `http://localhost:8085/remote.php/dav/files/<user>/` |
| User | `NEXTCLOUD_ADMIN_USER` (default `admin`) |
| Password | `NEXTCLOUD_ADMIN_PASSWORD` from `.env` |
| Storage | SQLite in the `nextcloud_data` volume |

## Folder mapping

```
./exports/yaml/                            -> /exports/yaml/
./exports/sql/                             -> /exports/sql/
./exports/reports/                         -> /exports/reports/
./exports/dashboard_snapshots/superset/    -> /exports/dashboard_snapshots/superset/
./exports/dashboard_snapshots/streamlit/   -> /exports/dashboard_snapshots/streamlit/
```

## Publish and verify

```bash
docker compose up -d nextcloud
make exports          # regenerate CSVs + YAML + SQL into ./exports
make sync-exports     # WebDAV MKCOL + PUT of every file in ./exports
make verify-opencloud # PROPFIND reports/gpu_pool_supply_vs_demand.csv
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

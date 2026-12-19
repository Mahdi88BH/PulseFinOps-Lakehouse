# Exports (OpenCloud sharing layer)

This folder is the source of truth for artifacts shared through the
OpenCloud/Nextcloud layer. Everything here is generated locally and then
pushed over WebDAV by `opencloud/sync.sh`.

```
exports/
  yaml/                              node inventory YAML
  sql/                               init.sql + analytic SQL
  reports/                           Gold CSV extracts + ml_input_schema.json
  dashboard_snapshots/superset/      manual Superset PNGs
  dashboard_snapshots/streamlit/     page PNGs (including ml_predict.png)
```

## Regenerate

```bash
make exports           # Gold CSVs + node YAML + SQL copies
make streamlit-screenshots   # Phase 9 PNGs (Playwright on host)
# save Superset PNGs manually into dashboard_snapshots/superset/
```

`make exports` runs `spark/export_assets.py` (writes `reports/*.csv` and
`yaml/node_inventory.yaml`) and copies `init.sql` plus `sql/analytics.sql`
into `sql/`. The ML notebook separately writes
`reports/ml_input_schema.json`; `make exports` does not overwrite it.

To refresh only the three Gold CSVs through the Spark Thrift Server, use
`opencloud/export_gold.py`. It writes the latest `MAX(window_ts)` snapshot by
default; add `--all-windows` to dump every snapshot:

```bash
docker compose run --rm --no-deps --entrypoint python \
  -v "${PWD}/opencloud:/opt/opencloud:ro" \
  -v "${PWD}/exports:/opt/exports" \
  streamlit /opt/opencloud/export_gold.py \
  --host spark-thrift --exports-dir /opt/exports
```

## Publish to Nextcloud

```bash
docker compose up -d nextcloud
make sync-exports      # WebDAV upload to /exports
make verify-opencloud  # PROPFIND a report to confirm it is visible
```

WebDAV endpoint and credentials are documented in `opencloud/README.md`.
The plain folder is usable on its own if Nextcloud is not running; the
WebDAV sync is the optional sharing step.

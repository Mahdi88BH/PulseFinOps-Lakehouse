"""Idempotently provision Superset for the GPU lakehouse.

Creates (or reuses):
  * database "Spark SQL" -> hive://spark-thrift:10000/lakehouse
  * datasets over the three Gold tables (schema "gold")
  * dashboards gpu-finops, cluster-health, pool-supply-demand (published)
  * a simple table chart per dashboard (best effort)

Uses the Superset ORM directly (no REST API) so CSRF and owner/audit
handling are not a problem.

Run inside the Superset container after it is healthy:
    python /opt/superset/bootstrap_superset.py
"""
import json
import os
import sys

from superset.app import create_app

PUBLIC_BASE = os.getenv("SUPERSET_PUBLIC_URL", "http://localhost:8088").rstrip("/")
USER = os.getenv("SUPERSET_ADMIN_USER", "admin")
THRIFT_HOST = os.getenv("SPARK_THRIFT_HOST", "spark-thrift")
THRIFT_PORT = int(os.getenv("SPARK_THRIFT_PORT", "10000"))

DB_NAME = "Spark SQL"
DB_URI = f"hive://{THRIFT_HOST}:{THRIFT_PORT}/lakehouse"
SCHEMA = "gold"

DATASETS = [
    (
        "finops_gpu_cost_attribution",
        ["pod_name", "gpu_model", "qos", "demand_class", "gpu_hours",
         "cost_usd", "share_factor"],
    ),
    (
        "pod_scheduling_eligibility",
        ["pod_name", "gpu_constraint_type", "demand_class",
         "candidate_node_count", "is_eligible"],
    ),
    (
        "gpu_pool_supply_vs_demand",
        ["gpu_model", "total_nodes", "total_gpu_capacity",
         "pinned_demand_gpus", "flexible_demand_gpus", "utilization_ratio"],
    ),
]

DASHBOARDS = [
    ("GPU FinOps Spend", "gpu-finops", "finops_gpu_cost_attribution"),
    ("Cluster Scheduling Health", "cluster-health",
     "pod_scheduling_eligibility"),
    ("Pool Supply vs Demand", "pool-supply-demand",
     "gpu_pool_supply_vs_demand"),
]


def ensure_database(db, Database):
    db_obj = db.session.query(Database).filter_by(
        database_name=DB_NAME
    ).first()
    if not db_obj:
        db_obj = Database(
            database_name=DB_NAME,
            sqlalchemy_uri=DB_URI,
            expose_in_sqllab=True,
        )
        db.session.add(db_obj)
        db.session.commit()
        print(f"created database: {DB_NAME} (id={db_obj.id})")
    else:
        print(f"database exists: {DB_NAME} (id={db_obj.id})")
    return db_obj.id


def ensure_dataset(db_id, table, columns, admin, db, SqlaTable):
    ds = db.session.query(SqlaTable).filter_by(
        table_name=table, schema=SCHEMA
    ).first()
    if not ds:
        ds = SqlaTable(
            table_name=table,
            schema=SCHEMA,
            database_id=db_id,
            owners=[admin],
        )
        db.session.add(ds)
        db.session.commit()
        print(f"created dataset: {SCHEMA}.{table} (id={ds.id})")
    else:
        print(f"dataset exists: {SCHEMA}.{table} (id={ds.id})")
    return ds.id


def ensure_chart(ds_id, name, columns, admin, db, Slice):
    existing = db.session.query(Slice).filter_by(slice_name=name).first()
    if existing:
        print(f"chart exists: {name} (id={existing.id})")
        return existing.id
    params = {
        "datasource": f"{ds_id}__table",
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": columns,
        "row_limit": 50,
        "include_time": False,
        "show_cell_bars": True,
        "order_desc": True,
    }
    chart = Slice(
        slice_name=name,
        viz_type="table",
        datasource_id=ds_id,
        datasource_type="table",
        params=json.dumps(params),
        created_by=admin,
    )
    chart.owners = [admin]
    db.session.add(chart)
    db.session.commit()
    print(f"created chart: {name} (id={chart.id})")
    return chart.id


def ensure_dashboard(title, slug, chart_id, admin, db, Dashboard, Slice):
    existing = db.session.query(Dashboard).filter_by(slug=slug).first()
    if existing:
        if chart_id:
            chart_obj = db.session.query(Slice).get(chart_id)
            if chart_obj and chart_obj not in existing.slices:
                existing.slices.append(chart_obj)
                db.session.commit()
        print(f"dashboard exists: {slug} (id={existing.id})")
        return existing.id
    dash = Dashboard(
        dashboard_title=title,
        slug=slug,
        published=True,
        created_by=admin,
    )
    dash.owners = [admin]
    if chart_id:
        chart_obj = db.session.query(Slice).get(chart_id)
        if chart_obj:
            dash.slices.append(chart_obj)
    db.session.add(dash)
    db.session.commit()
    print(f"created dashboard: {slug} (id={dash.id})")
    return dash.id


def main():
    app = create_app()
    from superset import db
    from flask_appbuilder.security.sqla.models import User
    from superset.models.core import Database
    from superset.models.slice import Slice
    from superset.models.dashboard import Dashboard
    from superset.connectors.sqla.models import SqlaTable

    with app.app_context():
        admin = db.session.query(User).filter_by(username=USER).first()
        if not admin:
            print(f"admin user {USER} not found")
            return 1

        db_id = ensure_database(db, Database)
        if not db_id:
            print("cannot continue without the Spark SQL database")
            return 1

        ds_ids = {}
        for table, columns in DATASETS:
            ds_ids[table] = (
                ensure_dataset(db_id, table, columns, admin, db, SqlaTable),
                columns,
            )

        for title, slug, table in DASHBOARDS:
            ds_id, columns = ds_ids[table]
            chart_id = (
                ensure_chart(
                    ds_id, f"{title} overview", columns, admin, db, Slice
                )
                if ds_id else None
            )
            ensure_dashboard(
                title, slug, chart_id, admin, db, Dashboard, Slice
            )

    print("\nDashboard URLs:")
    for _, slug, _ in DASHBOARDS:
        print(f"  {PUBLIC_BASE}/superset/dashboard/{slug}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())

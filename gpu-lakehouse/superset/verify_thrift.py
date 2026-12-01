"""Smoke-test the Spark Thrift Server through PyHive.

    python /opt/superset/verify_thrift.py
"""
import os
import sys

from pyhive import hive

HOST = os.getenv("SPARK_THRIFT_HOST", "spark-thrift")
PORT = int(os.getenv("SPARK_THRIFT_PORT", "10000"))
USER = os.getenv("SUPERSET_ADMIN_USER", "admin")

QUERIES = [
    (
        "gold finops rows",
        "SELECT count(*) AS n FROM lakehouse.gold.finops_gpu_cost_attribution",
    ),
    (
        "gold eligibility rows",
        "SELECT count(*) AS n FROM lakehouse.gold.pod_scheduling_eligibility",
    ),
    (
        "gold supply rows",
        "SELECT count(*) AS n FROM lakehouse.gold.gpu_pool_supply_vs_demand",
    ),
    (
        "finops total cost",
        "SELECT round(sum(cost_usd), 2) AS total_cost_usd "
        "FROM lakehouse.gold.finops_gpu_cost_attribution",
    ),
    (
        "top spenders",
        "SELECT pod_name, gpu_model, round(sum(cost_usd), 2) AS cost_usd "
        "FROM lakehouse.gold.finops_gpu_cost_attribution "
        "GROUP BY pod_name, gpu_model ORDER BY cost_usd DESC LIMIT 5",
    ),
]


def main():
    try:
        conn = hive.Connection(
            host=HOST, port=PORT, username=USER, database="lakehouse"
        )
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: cannot connect to {HOST}:{PORT}: {exc}")
        return 1

    failed = False
    with conn:
        cur = conn.cursor()
        for label, sql in QUERIES:
            try:
                cur.execute(sql)
                rows = cur.fetchall()
                print(f"OK  {label}: {rows}")
            except Exception as exc:  # noqa: BLE001
                failed = True
                print(f"FAIL {label}: {exc}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

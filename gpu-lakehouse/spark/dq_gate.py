"""Data-quality gate for the silver_to_gold pipeline.

Checks Silver always, and Gold/finops when a Gold snapshot exists. The DAG
runs it after Silver (gold optional) and again after Gold with
``--require-gold`` so the finops no-double-count invariant is enforced on
the snapshot that was just written.

Exits non-zero if any check fails.
"""
import argparse
import sys

from common import build_spark_session
from gold_build import COST_RATES

FCT_PODS = "lakehouse.silver.fct_pods"
DIM_NODES = "lakehouse.silver.dim_nodes"
DIM_GPU_MODELS = "lakehouse.silver.dim_gpu_models"
BRIDGE = "lakehouse.silver.bridge_pod_allowed_gpu_models"
ELIG = "lakehouse.gold.pod_scheduling_eligibility"
SUPPLY = "lakehouse.gold.gpu_pool_supply_vs_demand"
FIN = "lakehouse.gold.finops_gpu_cost_attribution"

ALLOWED_PHASES = ["Pending", "Running", "Succeeded", "Failed", "Unknown"]


def _rows(spark, table):
    try:
        return spark.table(table).count(), None
    except Exception as exc:  # noqa: BLE001
        return None, str(exc).splitlines()[0]


def _rates_view(spark):
    try:
        present = [
            r["gpu_model"] for r in spark.table(DIM_GPU_MODELS).collect()
            if r["gpu_model"]
        ]
    except Exception:  # noqa: BLE001
        present = list(COST_RATES)
    rows = [(m, float(r)) for m, r in COST_RATES.items()]
    known = [COST_RATES[m] for m in present if m in COST_RATES]
    any_rate = (
        sum(known) / len(known)
        if known
        else sum(COST_RATES.values()) / len(COST_RATES)
    )
    rows.append(("ANY_GPU_POOL", float(any_rate)))
    spark.createDataFrame(
        rows, ["gpu_model", "rate"]
    ).createOrReplaceTempView("dq_rates")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Silver/Gold DQ gate")
    parser.add_argument(
        "--require-gold",
        action="store_true",
        help="fail if Gold has no rows (use after the Gold build)",
    )
    args = parser.parse_args(argv)

    spark = build_spark_session("dq-gate")
    spark.sparkContext.setLogLevel("WARN")
    results = []

    def check(name, ok, detail=""):
        ok = bool(ok)
        results.append(ok)
        suffix = f": {detail}" if detail else ""
        print(f"[{'PASS' if ok else 'FAIL'}] {name}{suffix}")

    def scalar(sql):
        return spark.sql(sql).collect()[0][0]

    print("=== Silver DQ ===")
    silver_counts = {}
    for table in (FCT_PODS, DIM_NODES, DIM_GPU_MODELS, BRIDGE):
        n, err = _rows(spark, table)
        silver_counts[table] = n
        check(f"count>0 {table}", n is not None and n > 0,
              err or f"{n} rows")

    if silver_counts.get(FCT_PODS):
        allowed = "', '".join(ALLOWED_PHASES)
        bad_phase = scalar(
            f"""
            SELECT count(*) FROM {FCT_PODS}
            WHERE pod_phase IS NULL OR pod_phase NOT IN ('{allowed}')
            """
        )
        check("pod_phase in allowed set", bad_phase == 0,
              f"{bad_phase} invalid phases")

        bad_dur = scalar(
            f"""
            SELECT count(*) FROM {FCT_PODS}
            WHERE (run_duration_sec IS NOT NULL AND run_duration_sec < 0)
               OR (queue_wait_sec IS NOT NULL AND queue_wait_sec < 0)
            """
        )
        check("queue_wait/run_duration >= 0", bad_dur == 0,
              f"{bad_dur} negative durations")

        dup_pods = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT pod_name FROM {FCT_PODS}
              GROUP BY pod_name HAVING count(*) > 1
            )
            """
        )
        check("fct_pods unique on pod_name", dup_pods == 0,
              f"{dup_pods} duplicate pods")

        orphan = scalar(
            f"""
            SELECT count(*) FROM {BRIDGE} b
            LEFT JOIN {FCT_PODS} f ON f.pod_name = b.pod_name
            WHERE f.pod_name IS NULL
            """
        )
        check("bridge has no orphan pod_name", orphan == 0,
              f"{orphan} orphan rows")

        bad_bridge = scalar(
            f"""
            SELECT count(*) FROM {BRIDGE} b
            JOIN {FCT_PODS} f ON f.pod_name = b.pod_name
            WHERE f.gpu_constraint_type NOT IN ('PINNED_SINGLE','MULTI_SPEC')
               OR f.num_gpu = 0
            """
        )
        check("bridge only PINNED/MULTI with num_gpu>0", bad_bridge == 0,
              f"{bad_bridge} invalid bridge rows")

        dup_bridge = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT pod_name, gpu_model FROM {BRIDGE}
              GROUP BY pod_name, gpu_model HAVING count(*) > 1
            )
            """
        )
        check("bridge unique on (pod_name, gpu_model)", dup_bridge == 0,
              f"{dup_bridge} duplicate bridge rows")

        bad_sum = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT f.pod_name, f.allowed_model_count,
                     COUNT(b.gpu_model) AS actual_bridge_rows
              FROM {FCT_PODS} f
              JOIN {BRIDGE} b ON b.pod_name = f.pod_name
              GROUP BY f.pod_name, f.allowed_model_count
              HAVING actual_bridge_rows <> f.allowed_model_count
            )
            """
        )
        check("bridge row count per pod == fct.allowed_model_count",
              bad_sum == 0, f"{bad_sum} pods mismatch")

    print("\n=== Gold DQ ===")
    fin_rows, fin_err = _rows(spark, FIN)
    if not fin_rows:
        if args.require_gold:
            check("Gold snapshot present", False,
                  fin_err or "finops table is empty")
        else:
            print("[SKIP] Gold not built yet; finops checks deferred")
    else:
        for table in (ELIG, SUPPLY, FIN):
            n, err = _rows(spark, table)
            check(f"count>0 {table}", n is not None and n > 0,
                  err or f"{n} rows")

        bad_cost = scalar(
            f"""
            SELECT count(*) FROM {FIN}
            WHERE cost_usd IS NULL OR gpu_hours IS NULL
               OR cost_usd < 0 OR gpu_hours < 0
            """
        )
        check("finops cost/gpu_hours non-null and >= 0", bad_cost == 0,
              f"{bad_cost} bad rows")

        bad_share = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT pod_name, window_ts FROM {FIN}
              GROUP BY pod_name, window_ts
              HAVING ABS(SUM(share_factor) - 1.0) > 1e-9
            )
            """
        )
        check("finops SUM(share_factor) == 1 per pod/window", bad_share == 0,
              f"{bad_share} pods")

        _rates_view(spark)
        bad_rate = scalar(
            f"""
            SELECT count(*) FROM {FIN} f
            LEFT JOIN dq_rates r ON r.gpu_model = f.gpu_model
            WHERE r.gpu_model IS NULL
            """
        )
        check("finops gpu_model has a cost rate", bad_rate == 0,
              f"{bad_rate} rows without a rate")

        bad_real = scalar(
            f"""
            WITH per_pod AS (
              SELECT f.pod_name, f.window_ts, MAX(f.gpu_hours) AS gh,
                     SUM(r.rate * f.share_factor) AS blended,
                     SUM(f.cost_usd) AS total
              FROM {FIN} f JOIN dq_rates r ON r.gpu_model = f.gpu_model
              GROUP BY f.pod_name, f.window_ts
            )
            SELECT count(*) FROM per_pod
            WHERE ABS(total - gh * blended) > 1e-6
            """
        )
        check("finops attributed cost == real cost per pod/window",
              bad_real == 0, f"{bad_real} mismatches")

        cpu_leak = scalar(
            f"""
            SELECT count(*) FROM {FIN} f
            JOIN {FCT_PODS} p ON p.pod_name = f.pod_name
            WHERE p.gpu_constraint_type = 'CPU_ONLY'
            """
        )
        check("finops excludes CPU_ONLY pods", cpu_leak == 0,
              f"{cpu_leak} leaked rows")

        dup_elig = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT pod_name, window_ts FROM {ELIG}
              GROUP BY pod_name, window_ts HAVING count(*) > 1
            )
            """
        )
        check("eligibility unique on (pod_name, window_ts)", dup_elig == 0,
              f"{dup_elig} duplicates")

        dup_supply = scalar(
            f"""
            SELECT count(*) FROM (
              SELECT gpu_model, window_ts FROM {SUPPLY}
              GROUP BY gpu_model, window_ts HAVING count(*) > 1
            )
            """
        )
        check("supply unique on (gpu_model, window_ts)", dup_supply == 0,
              f"{dup_supply} duplicates")

    failed = [i for i, ok in enumerate(results) if not ok]
    if failed:
        print(f"\nDQ GATE FAILED ({len(failed)}/{len(results)} checks)")
        spark.stop()
        return 1
    print(f"\nDQ GATE PASSED ({len(results)} checks)")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

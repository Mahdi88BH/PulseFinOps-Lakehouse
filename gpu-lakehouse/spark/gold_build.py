"""Gold build: Silver normalized model -> serving/analytics tables.

Tables:
  gold.pod_scheduling_eligibility
  gold.gpu_pool_supply_vs_demand
  gold.finops_gpu_cost_attribution

window_ts is the pipeline run timestamp: every run writes one snapshot, so
the Streamlit home page can show MAX(window_ts) as "last pipeline run" and
the utilization / cost charts accumulate history over runs. Writes are
MERGEs keyed on (natural key + window_ts), so a re-run inside the same
minute updates rather than duplicates.

Definitions (documented because the trace has no pod->node placement):
  * demand_class comes from gpu_constraint_type:
      PINNED_SINGLE -> PINNED
      MULTI_SPEC    -> FLEXIBLE
      ANY_GPU       -> ANY_GPU
      CPU_ONLY      -> CPU_ONLY
  * candidate_node_count = nodes that could host the pod given its GPU
    model constraint *and* cpu/memory capacity (node.gpu_count >=
    pod.num_gpu for GPU pods). CPU_ONLY pods may land on any node with
    enough cpu/memory. is_eligible = candidate_node_count > 0.
  * supply_vs_demand: pinned demand is PINNED pods on their model; flexible
    demand is MULTI_SPEC pods (per allowed model) plus ANY_GPU pods, whose
    demand is split across models in proportion to total_gpu_capacity so it
    is counted once and does not inflate every model's ratio. Demand is the
    cumulative set of pods, so a ratio > 1 flags oversubscription across
    the trace rather than instantaneous utilization.
  * finops: PINNED -> one row (share 1.0); MULTI_SPEC -> one row per
    allowed model with share_factor = 1/N so SUM(cost_usd) per pod equals
    its blended real cost; ANY_GPU -> one synthetic ANY_GPU_POOL row
    (share 1.0). CPU_ONLY pods are excluded (no GPU spend).
"""
import argparse
import sys

from pyspark.sql import functions as F

from common import build_spark_session

DIM_NODES = "lakehouse.silver.dim_nodes"
DIM_GPU_MODELS = "lakehouse.silver.dim_gpu_models"
FCT_PODS = "lakehouse.silver.fct_pods"
BRIDGE = "lakehouse.silver.bridge_pod_allowed_gpu_models"

ELIG = "lakehouse.gold.pod_scheduling_eligibility"
SUPPLY = "lakehouse.gold.gpu_pool_supply_vs_demand"
FIN = "lakehouse.gold.finops_gpu_cost_attribution"

# USD per GPU-hour.
COST_RATES = {
    "A100": 2.50, "V100M32": 1.50, "V100M16": 1.50, "T4": 0.50,
    "P100": 1.00, "G2": 1.00, "G3": 1.00, "A10": 1.20,
}

DDL = {
    ELIG: f"""
        CREATE TABLE IF NOT EXISTS {ELIG} (
          pod_name            string,
          gpu_constraint_type string,
          allowed_model_count int,
          demand_class        string,
          candidate_node_count int,
          is_eligible         boolean,
          window_ts           timestamp
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
    SUPPLY: f"""
        CREATE TABLE IF NOT EXISTS {SUPPLY} (
          gpu_model            string,
          window_ts            timestamp,
          total_nodes          int,
          total_gpu_capacity   int,
          pinned_demand_pods   int,
          pinned_demand_gpus   int,
          flexible_demand_pods int,
          flexible_demand_gpus int,
          utilization_ratio    double
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
    FIN: f"""
        CREATE TABLE IF NOT EXISTS {FIN} (
          window_ts    timestamp,
          pod_name     string,
          gpu_model    string,
          qos          string,
          demand_class string,
          gpu_hours    double,
          cost_usd     double,
          share_factor double
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
}

ELIG_COLS = [
    "pod_name", "gpu_constraint_type", "allowed_model_count", "demand_class",
    "candidate_node_count", "is_eligible", "window_ts",
]
SUPPLY_COLS = [
    "gpu_model", "window_ts", "total_nodes", "total_gpu_capacity",
    "pinned_demand_pods", "pinned_demand_gpus", "flexible_demand_pods",
    "flexible_demand_gpus", "utilization_ratio",
]
FIN_COLS = [
    "window_ts", "pod_name", "gpu_model", "qos", "demand_class", "gpu_hours",
    "cost_usd", "share_factor",
]


def ensure_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    for ddl in DDL.values():
        spark.sql(ddl)


def merge(spark, target, view, key_cols, columns):
    on = " AND ".join(f"t.{c} = s.{c}" for c in key_cols)
    updates = ", ".join(f"{c} = s.{c}" for c in columns if c not in key_cols)
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join(f"s.{c}" for c in columns)
    spark.sql(
        f"""
        MERGE INTO {target} t
        USING {view} s
        ON {on}
        WHEN MATCHED THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
    )


def add_demand_class(df):
    c = F.col("gpu_constraint_type")
    return df.withColumn(
        "demand_class",
        F.when(c == "PINNED_SINGLE", "PINNED")
        .when(c == "MULTI_SPEC", "FLEXIBLE")
        .when(c == "ANY_GPU", "ANY_GPU")
        .otherwise("CPU_ONLY"),
    )


def _capacity_ok(node_alias="n", pod_alias="p"):
    return (
        (F.col(f"{node_alias}.cpu_milli") >= F.col(f"{pod_alias}.cpu_milli"))
        & (F.col(f"{node_alias}.memory_mib") >= F.col(f"{pod_alias}.memory_mib"))
    )


def build_eligibility(spark, fct, window_ts):
    nodes = spark.table(DIM_NODES).alias("n")
    bridge = spark.table(BRIDGE).alias("b")
    pods = fct.alias("p")

    explicit = (
        pods.filter(
            F.col("p.gpu_constraint_type").isin("PINNED_SINGLE", "MULTI_SPEC")
        )
        .join(bridge, F.col("p.pod_name") == F.col("b.pod_name"))
        .join(
            nodes,
            (F.col("b.gpu_model") == F.col("n.gpu_model"))
            & (F.col("n.gpu_count") >= F.col("p.num_gpu"))
            & _capacity_ok(),
        )
        .groupBy(F.col("p.pod_name").alias("pod_name"))
        .agg(F.countDistinct("n.node_sn").alias("candidate_node_count"))
    )
    any_gpu = (
        pods.filter(F.col("p.gpu_constraint_type") == "ANY_GPU")
        .join(
            nodes,
            F.col("n.is_gpu_node")
            & (F.col("n.gpu_count") >= F.col("p.num_gpu"))
            & _capacity_ok(),
        )
        .groupBy(F.col("p.pod_name").alias("pod_name"))
        .agg(F.countDistinct("n.node_sn").alias("candidate_node_count"))
    )
    cpu_only = (
        pods.filter(F.col("p.gpu_constraint_type") == "CPU_ONLY")
        .join(nodes, _capacity_ok())
        .groupBy(F.col("p.pod_name").alias("pod_name"))
        .agg(F.countDistinct("n.node_sn").alias("candidate_node_count"))
    )

    counts = explicit.unionByName(any_gpu).unionByName(cpu_only)
    return (
        fct.select(
            "pod_name", "gpu_constraint_type", "allowed_model_count",
            "demand_class",
        )
        .join(counts, "pod_name", "left")
        .withColumn(
            "candidate_node_count",
            F.coalesce(F.col("candidate_node_count"), F.lit(0)).cast("int"),
        )
        .withColumn("is_eligible", F.col("candidate_node_count") > 0)
        .withColumn("window_ts", F.lit(window_ts))
        .select(*ELIG_COLS)
    )


def build_supply_vs_demand(spark, fct, window_ts):
    nodes = spark.table(DIM_NODES)
    bridge = spark.table(BRIDGE)

    caps = (
        nodes.filter(F.col("is_gpu_node") & F.col("gpu_model").isNotNull())
        .groupBy("gpu_model")
        .agg(
            F.countDistinct("node_sn").alias("total_nodes"),
            F.sum("gpu_count").cast("int").alias("total_gpu_capacity"),
        )
    )
    cap_total = caps.agg(
        F.sum("total_gpu_capacity").alias("t")
    ).collect()[0]["t"] or 0

    pinned = (
        fct.filter(F.col("demand_class") == "PINNED").alias("p")
        .join(bridge.alias("b"), F.col("p.pod_name") == F.col("b.pod_name"))
        .groupBy(F.col("b.gpu_model").alias("gpu_model"))
        .agg(
            F.countDistinct("p.pod_name").alias("pinned_demand_pods"),
            F.sum("p.num_gpu").cast("int").alias("pinned_demand_gpus"),
        )
    )
    flex_multi = (
        fct.filter(F.col("gpu_constraint_type") == "MULTI_SPEC").alias("p")
        .join(bridge.alias("b"), F.col("p.pod_name") == F.col("b.pod_name"))
        .groupBy(F.col("b.gpu_model").alias("gpu_model"))
        .agg(
            F.countDistinct("p.pod_name").alias("flexible_demand_pods"),
            F.sum("p.num_gpu").cast("int").alias("flexible_demand_gpus"),
        )
    )

    any_row = (
        fct.filter(F.col("gpu_constraint_type") == "ANY_GPU")
        .agg(
            F.countDistinct("pod_name").alias("pods"),
            F.sum("num_gpu").alias("gpus"),
        )
        .collect()[0]
    )
    any_pods = float(any_row["pods"] or 0)
    any_gpus = float(any_row["gpus"] or 0)

    if cap_total > 0:
        any_pods_alloc = (
            F.lit(any_pods) * F.col("total_gpu_capacity") / F.lit(float(cap_total))
        )
        any_gpus_alloc = (
            F.lit(any_gpus) * F.col("total_gpu_capacity") / F.lit(float(cap_total))
        )
    else:
        any_pods_alloc = F.lit(0.0)
        any_gpus_alloc = F.lit(0.0)

    return (
        caps.join(pinned, "gpu_model", "left")
        .join(flex_multi, "gpu_model", "left")
        .fillna(
            {
                "pinned_demand_pods": 0,
                "pinned_demand_gpus": 0,
                "flexible_demand_pods": 0,
                "flexible_demand_gpus": 0,
            }
        )
        .withColumn(
            "flexible_demand_pods",
            F.round(F.col("flexible_demand_pods") + any_pods_alloc).cast("int"),
        )
        .withColumn(
            "flexible_demand_gpus",
            F.round(F.col("flexible_demand_gpus") + any_gpus_alloc).cast("int"),
        )
        .withColumn(
            "utilization_ratio",
            F.when(
                F.col("total_gpu_capacity") > 0,
                (
                    F.col("pinned_demand_gpus")
                    + F.col("flexible_demand_gpus")
                )
                / F.col("total_gpu_capacity"),
            ).cast("double"),
        )
        .withColumn("window_ts", F.lit(window_ts))
        .select(*SUPPLY_COLS)
    )


def build_rates(spark, present_models):
    rows = [(m, float(r)) for m, r in COST_RATES.items()]
    present = [COST_RATES[m] for m in present_models if m in COST_RATES]
    any_rate = (
        sum(present) / len(present)
        if present
        else sum(COST_RATES.values()) / len(COST_RATES)
    )
    rows.append(("ANY_GPU_POOL", float(any_rate)))
    return spark.createDataFrame(
        rows, ["gpu_model", "rate_usd_per_gpu_hour"]
    )


def build_finops(spark, fct, present_models, window_ts):
    bridge = spark.table(BRIDGE)
    gp = fct.filter(F.col("gpu_constraint_type") != "CPU_ONLY").withColumn(
        "gpu_hours",
        F.when(
            F.col("run_duration_sec").isNotNull()
            & (F.col("run_duration_sec") >= 0),
            F.col("num_gpu").cast("double")
            * (F.col("run_duration_sec").cast("double") / F.lit(3600.0)),
        )
        .otherwise(F.lit(0.0))
        .cast("double"),
    )

    explicit = (
        gp.filter(
            F.col("gpu_constraint_type").isin("PINNED_SINGLE", "MULTI_SPEC")
        ).alias("p")
        .join(bridge.alias("b"), F.col("p.pod_name") == F.col("b.pod_name"))
    )
    any_gpu = (
        gp.filter(F.col("gpu_constraint_type") == "ANY_GPU")
        .withColumn("gpu_model", F.lit("ANY_GPU_POOL"))
        .withColumn("share_factor", F.lit(1.0))
    )

    explicit = explicit.select(
        F.col("p.pod_name").alias("pod_name"),
        F.col("b.gpu_model").alias("gpu_model"),
        F.col("p.qos").alias("qos"),
        F.col("p.demand_class").alias("demand_class"),
        F.col("p.gpu_hours").alias("gpu_hours"),
        (
            F.lit(1.0) / F.col("p.allowed_model_count").cast("double")
        ).alias("share_factor"),
    )
    any_gpu = any_gpu.select(
        F.col("pod_name").alias("pod_name"),
        F.col("gpu_model").alias("gpu_model"),
        F.col("qos").alias("qos"),
        F.col("demand_class").alias("demand_class"),
        F.col("gpu_hours").alias("gpu_hours"),
        F.col("share_factor").alias("share_factor"),
    )
    rows = explicit.unionByName(any_gpu)

    rates = build_rates(spark, present_models).withColumnRenamed(
        "rate_usd_per_gpu_hour", "rate"
    )
    rates.createOrReplaceTempView("src_rates")
    return (
        rows.join(rates, "gpu_model", "left")
        .withColumn(
            "cost_usd",
            (
                F.col("gpu_hours")
                * F.col("rate")
                * F.col("share_factor")
            ).cast("double"),
        )
        .withColumn("window_ts", F.lit(window_ts))
        .select(*FIN_COLS)
    )


def _check(results, name, value, expected=0):
    ok = value == expected
    results.append(ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {value} (expected {expected})")


def run_assertions(spark, window_ts, fct_count, non_cpu_pods, model_count,
                   expected_fin_rows):
    print("\n=== gold invariants ===")
    results = []

    for table, view in ((ELIG, "elig_cur"), (SUPPLY, "supply_cur"),
                        (FIN, "fin_cur")):
        spark.table(table).filter(
            F.col("window_ts") == F.lit(window_ts)
        ).createOrReplaceTempView(view)

    _check(results, "eligibility rows == fct_pods rows",
           spark.table("elig_cur").count(), fct_count)
    _check(results, "supply_vs_demand rows == gpu models",
           spark.table("supply_cur").count(), model_count)
    _check(results, "finops rows == bridge rows + ANY_GPU pods",
           spark.table("fin_cur").count(), expected_fin_rows)

    # No double count: every pod's shares sum to exactly 1.
    bad_share = spark.sql(
        """
        SELECT count(*) AS c FROM (
          SELECT pod_name FROM fin_cur
          GROUP BY pod_name
          HAVING ABS(SUM(share_factor) - 1.0) > 1e-9
        )
        """
    ).collect()[0]["c"]
    _check(results, "pods whose share_factor does not sum to 1", bad_share, 0)

    # No double count: stored cost == gpu_hours * rate * share, per pod.
    bad_cost = spark.sql(
        """
        WITH per_pod AS (
          SELECT f.pod_name, MAX(f.gpu_hours) AS gh,
                 SUM(r.rate * f.share_factor) AS blended,
                 SUM(f.cost_usd) AS total
          FROM fin_cur f JOIN src_rates r ON r.gpu_model = f.gpu_model
          GROUP BY f.pod_name
        )
        SELECT count(*) AS c FROM per_pod
        WHERE ABS(total - gh * blended) > 1e-6
        """
    ).collect()[0]["c"]
    _check(results, "pods whose attributed cost != real cost", bad_cost, 0)

    neg = spark.sql(
        "SELECT count(*) AS c FROM fin_cur WHERE cost_usd < 0 OR gpu_hours < 0"
    ).collect()[0]["c"]
    _check(results, "finops rows with negative cost/gpu_hours", neg, 0)

    cpu_leak = spark.sql(
        f"""
        SELECT count(*) AS c FROM fin_cur f
        JOIN {FCT_PODS} p ON p.pod_name = f.pod_name
        WHERE p.gpu_constraint_type = 'CPU_ONLY'
        """
    ).collect()[0]["c"]
    _check(results, "CPU_ONLY pods leaked into finops", cpu_leak, 0)

    covered = spark.sql(
        "SELECT count(DISTINCT pod_name) AS c FROM fin_cur"
    ).collect()[0]["c"]
    _check(results, "non-CPU pods covered by finops", covered, non_cpu_pods)

    print("\n=== gold row counts (this window) ===")
    for t, v in ((ELIG, "elig_cur"), (SUPPLY, "supply_cur"), (FIN, "fin_cur")):
        print(f"  {t}: {spark.table(v).count()}")
    print(f"  total rows across all windows: "
          f"elig={spark.table(ELIG).count()} "
          f"supply={spark.table(SUPPLY).count()} fin={spark.table(FIN).count()}")

    print("\n=== eligibility by demand_class ===")
    spark.sql(
        """
        SELECT demand_class, count(*) AS pods,
               round(avg(candidate_node_count), 2) AS avg_candidates,
               round(sum(CASE WHEN is_eligible THEN 1 ELSE 0 END) / count(*), 4)
                 AS eligible_rate
        FROM elig_cur GROUP BY demand_class ORDER BY demand_class
        """
    ).show(truncate=False)

    print("\n=== supply vs demand ===")
    spark.sql(
        """
        SELECT gpu_model, total_nodes, total_gpu_capacity,
               pinned_demand_gpus, flexible_demand_gpus,
               round(utilization_ratio, 4) AS utilization_ratio
        FROM supply_cur ORDER BY gpu_model
        """
    ).show(truncate=False)

    print("\n=== finops sample ===")
    spark.sql(
        """
        SELECT pod_name, gpu_model, qos, demand_class, gpu_hours,
               share_factor, round(cost_usd, 4) AS cost_usd
        FROM fin_cur ORDER BY cost_usd DESC LIMIT 5
        """
    ).show(truncate=False)
    total = spark.sql(
        "SELECT round(sum(cost_usd), 2) AS c FROM fin_cur"
    ).collect()[0]["c"]
    print(f"  total attributed cost_usd: {total}")

    if not all(results):
        raise AssertionError("gold invariants FAILED")
    print("\nAll gold invariants PASSED")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Gold build")
    parser.parse_args(argv)

    spark = build_spark_session("gold-build")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    # One snapshot per pipeline run, truncated to the minute so a retry
    # inside the same minute MERGEs the same window instead of duplicating.
    window_ts = spark.sql("SELECT current_timestamp() AS ts").collect()[0]["ts"]
    window_ts = window_ts.replace(second=0, microsecond=0)
    print(f"window_ts (pipeline run): {window_ts}")

    fct = add_demand_class(spark.table(FCT_PODS))
    present_models = [
        r["gpu_model"] for r in spark.table(DIM_GPU_MODELS).collect()
        if r["gpu_model"]
    ]
    print(f"gpu models: {present_models}")

    elig = build_eligibility(spark, fct, window_ts)
    supply = build_supply_vs_demand(spark, fct, window_ts)
    fin = build_finops(spark, fct, present_models, window_ts)

    for df, table, view, keys in (
        (elig, ELIG, "src_elig", ["pod_name", "window_ts"]),
        (supply, SUPPLY, "src_supply", ["gpu_model", "window_ts"]),
        (fin, FIN, "src_fin", ["window_ts", "pod_name", "gpu_model"]),
    ):
        df.createOrReplaceTempView(view)
        cols = {
            ELIG: ELIG_COLS, SUPPLY: SUPPLY_COLS, FIN: FIN_COLS,
        }[table]
        merge(spark, table, view, keys, cols)

    fct_count = fct.count()
    non_cpu = fct.filter(F.col("gpu_constraint_type") != "CPU_ONLY") \
        .select("pod_name").distinct().count()
    expected_fin_rows = spark.table(BRIDGE).count() + fct.filter(
        F.col("gpu_constraint_type") == "ANY_GPU"
    ).count()
    run_assertions(spark, window_ts, fct_count, non_cpu, len(present_models),
                   expected_fin_rows)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

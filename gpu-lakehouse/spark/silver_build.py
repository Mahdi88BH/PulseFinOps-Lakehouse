"""Silver build: Bronze (Debezium envelopes) -> normalized + bridge model.

Tables:
  silver.dim_nodes
  silver.dim_gpu_models
  silver.fct_pods                         (exactly one row per pod_name)
  silver.bridge_pod_allowed_gpu_models    (PINNED_SINGLE / MULTI_SPEC only)

Dedup: exact retries are collapsed by (PK, event_ts_ms); the latest event
per PK is chosen with a deterministic ordering (event_ts_ms, lsn, tx_id,
offset, ingest_ts). fct_pods is then MERGE'd 1:1 on pod_name, so it can
never fan out. Deletes (op='d') use the `before` image and are retained as
one row with event_op='d'.
"""
import argparse
import sys

from pyspark.sql import Window as W
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from common import build_spark_session
from gpu_spec import parse as parse_gpu_spec

BRONZE_NODES = "lakehouse.bronze.raw_gpu_nodes"
BRONZE_PODS = "lakehouse.bronze.raw_gpu_pods"
BRONZE_TABLES = (BRONZE_NODES, BRONZE_PODS)
DIM_NODES = "lakehouse.silver.dim_nodes"
DIM_GPU_MODELS = "lakehouse.silver.dim_gpu_models"
FCT_PODS = "lakehouse.silver.fct_pods"
BRIDGE = "lakehouse.silver.bridge_pod_allowed_gpu_models"

# ---------------------------------------------------------------- schemas
NODE = StructType([
    StructField("sn", StringType()),
    StructField("cpu_milli", IntegerType()),
    StructField("memory_mib", IntegerType()),
    StructField("gpu", IntegerType()),
    StructField("model", StringType()),
])

POD = StructType([
    StructField("name", StringType()),
    StructField("cpu_milli", IntegerType()),
    StructField("memory_mib", IntegerType()),
    StructField("num_gpu", IntegerType()),
    StructField("gpu_milli", IntegerType()),
    StructField("gpu_spec", StringType()),
    StructField("qos", StringType()),
    StructField("pod_phase", StringType()),
    StructField("creation_time", LongType()),
    StructField("scheduled_time", LongType()),
    StructField("deletion_time", LongType()),
])

SOURCE = StructType([
    StructField("ts_ms", LongType()),
    StructField("lsn", LongType()),
    StructField("txId", LongType()),
])

PARSE = StructType([
    StructField("constraint_type", StringType()),
    StructField("allowed_models", ArrayType(StringType())),
    StructField("effective_gpu_units", IntegerType()),
    StructField("allowed_model_count", IntegerType()),
])

# ---------------------------------------------------------------- DDL
DDL = {
    DIM_NODES: f"""
        CREATE TABLE IF NOT EXISTS {DIM_NODES} (
          node_sn     string,
          cpu_milli   int,
          memory_mib  int,
          gpu_count   int,
          gpu_model   string,
          is_gpu_node boolean
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
    DIM_GPU_MODELS: f"""
        CREATE TABLE IF NOT EXISTS {DIM_GPU_MODELS} (
          gpu_model string
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
    FCT_PODS: f"""
        CREATE TABLE IF NOT EXISTS {FCT_PODS} (
          pod_name            string,
          cpu_milli           int,
          memory_mib          int,
          num_gpu             int,
          gpu_spec_raw        string,
          gpu_constraint_type string,
          effective_gpu_units int,
          allowed_model_count int,
          qos                 string,
          pod_phase           string,
          creation_time       bigint,
          scheduled_time      bigint,
          deletion_time       bigint,
          queue_wait_sec      bigint,
          run_duration_sec    bigint,
          event_ts_ms         bigint,
          event_op            string
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
    BRIDGE: f"""
        CREATE TABLE IF NOT EXISTS {BRIDGE} (
          pod_name            string,
          gpu_model           string,
          allowed_model_count int
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """,
}

FCT_COLS = [
    "pod_name", "cpu_milli", "memory_mib", "num_gpu", "gpu_spec_raw",
    "gpu_constraint_type", "effective_gpu_units", "allowed_model_count",
    "qos", "pod_phase", "creation_time", "scheduled_time", "deletion_time",
    "queue_wait_sec", "run_duration_sec", "event_ts_ms", "event_op",
]
NODE_COLS = [
    "node_sn", "cpu_milli", "memory_mib", "gpu_count", "gpu_model",
    "is_gpu_node",
]


def ensure_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    missing = [t for t in BRONZE_TABLES if not spark.catalog.tableExists(t)]
    if missing:
        raise RuntimeError(
            "Missing Bronze table(s): "
            + ", ".join(missing)
            + ". Run spark/streaming_bronze.py or the Airflow 'bronze' task "
            "first to create/populate Bronze, then re-run silver_build.py."
        )
    for ddl in DDL.values():
        spark.sql(ddl)


def parse_events(df, rec_schema):
    """Explode the bare Debezium envelope (schemas.enable=false)."""
    envelope = StructType([
        StructField("before", rec_schema),
        StructField("after", rec_schema),
        StructField("source", SOURCE),
        StructField("op", StringType()),
        StructField("ts_ms", LongType()),
    ])
    return (
        df.filter(F.col("kafka_value").isNotNull())
        .withColumn("e", F.from_json("kafka_value", envelope))
        .filter(F.col("e.op").isNotNull())
        .select(
            F.col("e.op").alias("event_op"),
            F.coalesce(F.col("e.source.ts_ms"), F.col("e.ts_ms"))
            .cast("long").alias("event_ts_ms"),
            F.col("e.source.lsn").cast("long").alias("lsn"),
            F.col("e.source.txId").cast("long").alias("tx_id"),
            F.when(F.col("e.op") == "d", F.col("e.before"))
            .otherwise(F.col("e.after")).alias("rec"),
            F.col("offset"),
            F.col("partition"),
            F.col("ingest_ts"),
        )
    )


def dedupe_latest(df, key):
    """Stage 1: collapse (PK, ts_ms) retries. Stage 2: latest row per PK."""
    order = [
        F.col("event_ts_ms").desc_nulls_last(),
        F.col("lsn").desc_nulls_last(),
        F.col("tx_id").desc_nulls_last(),
        F.col("offset").desc_nulls_last(),
        F.col("ingest_ts").desc_nulls_last(),
    ]
    w_evt = W.partitionBy(key, "event_ts_ms").orderBy(*order)
    d = df.withColumn("rn", F.row_number().over(w_evt)).filter("rn = 1").drop("rn")
    w_pk = W.partitionBy(key).orderBy(*order)
    return d.withColumn("rn", F.row_number().over(w_pk)).filter("rn = 1").drop("rn")


def merge(spark, target, view, key_cols, columns):
    on = " AND ".join(f"t.{c} = s.{c}" for c in key_cols)
    updates = ", ".join(f"{c} = s.{c}" for c in columns if c not in key_cols)
    matched = f"WHEN MATCHED THEN UPDATE SET {updates}" if updates else ""
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join(f"s.{c}" for c in columns)
    spark.sql(
        f"""
        MERGE INTO {target} t
        USING {view} s
        ON {on}
        {matched}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
    )


def build_dim_nodes(spark):
    nodes = parse_events(spark.table(BRONZE_NODES), NODE)
    flat = nodes.filter(F.col("rec.sn").isNotNull()).select(
        F.col("rec.sn").alias("node_sn"),
        F.col("rec.cpu_milli").cast("int").alias("cpu_milli"),
        F.col("rec.memory_mib").cast("int").alias("memory_mib"),
        F.col("rec.gpu").cast("int").alias("gpu_count"),
        F.upper(F.trim(F.col("rec.model"))).alias("gpu_model"),
        "event_op", "event_ts_ms", "lsn", "tx_id", "offset", "partition",
        "ingest_ts",
    )
    latest = dedupe_latest(flat, "node_sn")
    dim = latest.select(
        "node_sn", "cpu_milli", "memory_mib", "gpu_count", "gpu_model",
        (F.col("gpu_count") > 0).alias("is_gpu_node"),
    )
    dim.createOrReplaceTempView("src_dim_nodes")
    merge(spark, DIM_NODES, "src_dim_nodes", ["node_sn"], NODE_COLS)
    return dim


def build_dim_gpu_models(spark, dim_nodes):
    models = (
        dim_nodes.filter(
            F.col("is_gpu_node") & F.col("gpu_model").isNotNull()
            & (F.trim(F.col("gpu_model")) != "")
        )
        .select("gpu_model")
        .distinct()
    )
    models.createOrReplaceTempView("src_dim_gpu_models")
    merge(spark, DIM_GPU_MODELS, "src_dim_gpu_models", ["gpu_model"],
          ["gpu_model"])
    return models


def build_fct_pods(spark, all_models):
    parse_udf = F.udf(
        lambda n, s: parse_gpu_spec(n, s, all_models), PARSE
    )
    pods = parse_events(spark.table(BRONZE_PODS), POD)
    flat = pods.filter(F.col("rec.name").isNotNull()).select(
        F.col("rec.name").alias("pod_name"),
        F.col("rec.cpu_milli").cast("int").alias("cpu_milli"),
        F.col("rec.memory_mib").cast("int").alias("memory_mib"),
        F.col("rec.num_gpu").cast("int").alias("num_gpu"),
        F.col("rec.gpu_spec").alias("gpu_spec_raw"),
        F.col("rec.qos").alias("qos"),
        F.col("rec.pod_phase").alias("pod_phase"),
        F.col("rec.creation_time").cast("long").alias("creation_time"),
        F.col("rec.scheduled_time").cast("long").alias("scheduled_time"),
        F.col("rec.deletion_time").cast("long").alias("deletion_time"),
        "event_op", "event_ts_ms", "lsn", "tx_id", "offset", "partition",
        "ingest_ts",
    )
    latest = dedupe_latest(flat, "pod_name")
    parsed = latest.withColumn(
        "p", parse_udf(F.col("num_gpu"), F.col("gpu_spec_raw"))
    )

    fct = parsed.select(
        "pod_name", "cpu_milli", "memory_mib", "num_gpu", "gpu_spec_raw",
        F.col("p.constraint_type").alias("gpu_constraint_type"),
        F.col("p.effective_gpu_units").alias("effective_gpu_units"),
        F.col("p.allowed_model_count").alias("allowed_model_count"),
        "qos", "pod_phase", "creation_time", "scheduled_time", "deletion_time",
        # times are in SECONDS
        F.when(
            (F.col("scheduled_time") > 0) & F.col("creation_time").isNotNull(),
            F.col("scheduled_time") - F.col("creation_time"),
        ).cast("long").alias("queue_wait_sec"),
        F.when(
            (F.col("deletion_time") > 0) & (F.col("scheduled_time") > 0),
            F.col("deletion_time") - F.col("scheduled_time"),
        ).cast("long").alias("run_duration_sec"),
        "event_ts_ms", "event_op",
    )

    # Guard: exactly one row per pod before the 1:1 MERGE.
    dupes = fct.groupBy("pod_name").count().filter("count > 1").count()
    if dupes:
        raise AssertionError(f"{dupes} duplicate pod_name rows before MERGE")

    fct.createOrReplaceTempView("src_fct_pods")
    merge(spark, FCT_PODS, "src_fct_pods", ["pod_name"], FCT_COLS)

    # Bridge is fully derived; rebuild it so shrinking allowed-model sets
    # never leave stale (pod_name, gpu_model) pairs behind.
    bridge = (
        parsed.filter(
            (F.col("num_gpu") > 0)
            & F.col("p.constraint_type").isin("PINNED_SINGLE", "MULTI_SPEC")
        )
        .select(
            "pod_name",
            F.explode("p.allowed_models").alias("gpu_model"),
            F.col("p.allowed_model_count").cast("int").alias("allowed_model_count"),
        )
        .filter(F.col("gpu_model").isNotNull())
    )
    bridge.createOrReplaceTempView("src_bridge")
    spark.sql(
        f"""
        INSERT OVERWRITE {BRIDGE}
        SELECT pod_name, gpu_model, allowed_model_count FROM src_bridge
        """
    )

    return fct, bridge, flat.select("pod_name").distinct().count()


def _check(results, name, value, expected=0):
    ok = value == expected
    results.append(ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {value} (expected {expected})")


def run_assertions(spark, bronze_pod_names):
    print("\n=== silver invariants ===")
    results = []

    fct_count = spark.table(FCT_PODS).count()
    _check(results, "fct_pods rows == distinct pod_name in bronze",
           fct_count, bronze_pod_names)

    dup = spark.sql(
        f"""
        SELECT count(*) AS c FROM (
          SELECT pod_name FROM {FCT_PODS} GROUP BY pod_name HAVING count(*) > 1
        )
        """
    ).collect()[0]["c"]
    _check(results, "fct_pods duplicate pod_name rows", dup, 0)

    bad_bridge = spark.sql(
        f"""
        SELECT count(*) AS c
        FROM {BRIDGE} b
        JOIN {FCT_PODS} f ON f.pod_name = b.pod_name
        WHERE f.gpu_constraint_type NOT IN ('PINNED_SINGLE','MULTI_SPEC')
           OR f.num_gpu = 0
        """
    ).collect()[0]["c"]
    _check(results, "bridge rows for ANY_GPU/CPU_ONLY/num_gpu=0", bad_bridge, 0)

    bad_sum = spark.sql(
        f"""
        SELECT count(*) AS c FROM (
          SELECT f.pod_name, f.allowed_model_count, COUNT(b.gpu_model) AS actual_bridge_rows
          FROM {FCT_PODS} f
          JOIN {BRIDGE} b ON b.pod_name = f.pod_name
          GROUP BY f.pod_name, f.allowed_model_count
          HAVING actual_bridge_rows <> f.allowed_model_count
        )
        """
    ).collect()[0]["c"]
    _check(results, "bridge row count per pod mismatch",
           bad_sum, 0)

    print("\n=== silver row counts ===")
    for t in (DIM_NODES, DIM_GPU_MODELS, FCT_PODS, BRIDGE):
        print(f"  {t}: {spark.table(t).count()}")

    print("\n=== samples ===")
    spark.sql(f"SELECT * FROM {FCT_PODS} ORDER BY pod_name LIMIT 3").show(
        truncate=False)
    spark.sql(f"SELECT * FROM {BRIDGE} ORDER BY pod_name LIMIT 5").show(
        truncate=False)

    if not all(results):
        raise AssertionError("silver invariants FAILED")
    print("\nAll silver invariants PASSED")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Silver build")
    parser.parse_args(argv)

    spark = build_spark_session("silver-build")
    spark.sparkContext.addPyFile("/opt/app/spark/gpu_spec.py")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    dim_nodes = build_dim_nodes(spark)
    dim_models = build_dim_gpu_models(spark, dim_nodes)
    all_models = [r["gpu_model"] for r in dim_models.collect()
                  if r["gpu_model"]]
    print(f"gpu models for ANY_GPU: {all_models}")

    _, _, bronze_pod_names = build_fct_pods(spark, all_models)
    run_assertions(spark, bronze_pod_names)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

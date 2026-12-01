"""Bronze streaming: Kafka (Debezium) -> Iceberg raw tables.

Subscribes to the two Debezium topics and appends the raw Kafka envelopes
into ``lakehouse.bronze.raw_gpu_nodes`` / ``raw_gpu_pods`` using the
``availableNow`` trigger (batch-like micro-batch). Checkpoints live on
``s3a://lakehouse-checkpoints/`` so re-runs resume without duplication.
"""
import argparse
import os
import sys

from pyspark.sql import functions as F

from common import build_spark_session

_TABLE_DDL = """
    CREATE TABLE IF NOT EXISTS {table} (
      kafka_key   string,
      kafka_value string,
      topic       string,
      `partition` int,
      `offset`    bigint,
      kafka_ts    timestamp,
      ingest_ts   timestamp
    ) USING iceberg
"""

TABLES = {
    "raw_gpu_nodes": "lakehouse.bronze.raw_gpu_nodes",
    "raw_gpu_pods": "lakehouse.bronze.raw_gpu_pods",
}


def ensure_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    for fq in TABLES.values():
        spark.sql(_TABLE_DDL.format(table=fq))


def stream_topic(spark, bootstrap, topic, table, checkpoint):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("kafka_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
    )

    return (
        bronze.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", checkpoint)
        .toTable(table)
    )


def report(spark):
    print("\n=== bronze verification ===")
    for name, fq in TABLES.items():
        print(f"\n{fq}")
        spark.sql(
            f"""
            SELECT count(*) AS rows,
                   count(DISTINCT topic) AS topics,
                   min(`offset`) AS min_offset,
                   max(`offset`) AS max_offset
            FROM {fq}
            """
        ).show(truncate=False)
        spark.sql(
            f"""
            SELECT get_json_object(kafka_value, '$.op') AS op, count(*) AS n
            FROM {fq}
            GROUP BY op
            ORDER BY op
            """
        ).show(truncate=False)
        spark.sql(f"SELECT * FROM {fq} LIMIT 1").show(truncate=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Bronze Kafka -> Iceberg streaming")
    parser.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
    )
    parser.add_argument("--prefix", default=os.getenv("TOPIC_PREFIX", "pgserver"))
    parser.add_argument(
        "--checkpoint-base",
        default=os.getenv("CHECKPOINT_BASE", "s3a://lakehouse-checkpoints"),
    )
    args = parser.parse_args(argv)

    spark = build_spark_session("streaming-bronze")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    nodes_topic = f"{args.prefix}.public.openb_node"
    pods_topic = f"{args.prefix}.public.openb_pod"

    print(f"streaming {nodes_topic} -> {TABLES['raw_gpu_nodes']}")
    q_nodes = stream_topic(
        spark,
        args.bootstrap,
        nodes_topic,
        TABLES["raw_gpu_nodes"],
        f"{args.checkpoint_base}/bronze_nodes",
    )

    print(f"streaming {pods_topic} -> {TABLES['raw_gpu_pods']}")
    q_pods = stream_topic(
        spark,
        args.bootstrap,
        pods_topic,
        TABLES["raw_gpu_pods"],
        f"{args.checkpoint_base}/bronze_pods",
    )

    q_nodes.awaitTermination()
    q_pods.awaitTermination()

    report(spark)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

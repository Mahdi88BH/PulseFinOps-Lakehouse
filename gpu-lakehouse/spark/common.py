"""Shared SparkSession factory for every batch/streaming job.

Configures the Iceberg hadoop catalog ``lakehouse`` on
``s3a://lakehouse-warehouse/iceberg/`` with path-style S3 access to SeaweedFS.
The non-empty ``iceberg`` path component is required: Iceberg's HadoopCatalog
strips a trailing slash, and Hadoop Path cannot resolve a child against a
bucket-root URI like ``s3a://lakehouse-warehouse``.
All credentials come from the environment (see .env / docker-compose).
"""
import os

from pyspark.sql import SparkSession


def build_spark_session(app_name: str = "gpu-lakehouse") -> SparkSession:
    access_key = os.getenv("S3_ACCESS_KEY") or os.getenv("AWS_ACCESS_KEY_ID", "")
    secret_key = os.getenv("S3_SECRET_KEY") or os.getenv("AWS_SECRET_ACCESS_KEY", "")
    endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    region = os.getenv("S3_REGION") or os.getenv("AWS_REGION", "us-east-1")

    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config(
            "spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse-warehouse/iceberg/"
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.impl.disable.cache", "true")
        .getOrCreate()
    )

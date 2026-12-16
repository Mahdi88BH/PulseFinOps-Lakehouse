
#!/usr/bin/env bash

# Start the Spark Thrift Server on port 10000
# Uses the same Iceberg catalog configuration as batch jobs.

set -Eeuo pipefail

APP_DIR="${SPARK_APP_DIR:-/opt/app/spark}"
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
SPARK_SUBMIT="${SPARK_HOME}/bin/spark-submit"

MASTER="${SPARK_MASTER_URL:-local[*]}"
THRIFT_PORT="${SPARK_THRIFT_PORT:-10000}"

S3_ENDPOINT="${S3_ENDPOINT:-http://seaweedfs:8333}"
S3_REGION="${S3_REGION:-us-east-1}"
S3_ACCESS_KEY="${S3_ACCESS_KEY:-}"
S3_SECRET_KEY="${S3_SECRET_KEY:-}"

echo "=========================================="
echo " Initializing Spark Thrift Server"
echo "=========================================="

# Verify required files and binaries
if [[ ! -x "${SPARK_SUBMIT}" ]]; then
    echo "ERROR: spark-submit not found or not executable: ${SPARK_SUBMIT}"
    exit 1
fi

if [[ ! -f "${APP_DIR}/init_thrift_catalog.py" ]]; then
    echo "ERROR: Catalog initialization script not found:"
    echo "${APP_DIR}/init_thrift_catalog.py"
    exit 1
fi

echo "Spark master: ${MASTER}"
echo "Thrift port: ${THRIFT_PORT}"
echo "S3 endpoint: ${S3_ENDPOINT}"

echo "Initializing Iceberg catalog..."

"${SPARK_SUBMIT}" \
    --master "${MASTER}" \
    "${APP_DIR}/init_thrift_catalog.py"

echo "Starting Spark Thrift Server on port ${THRIFT_PORT}..."

exec "${SPARK_SUBMIT}" \
    --master "${MASTER}" \
    --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
    --name gpu-thrift \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.lakehouse.type=hadoop \
    --conf spark.sql.catalog.lakehouse.warehouse=s3a://lakehouse-warehouse/iceberg/ \
    --conf spark.sql.defaultCatalog=lakehouse \
    --conf spark.sql.catalogImplementation=in-memory \
    --conf spark.sql.hive.thriftServer.singleSession=true \
    --conf spark.hadoop.hive.server2.thrift.bind.host=0.0.0.0 \
    --conf spark.hadoop.hive.server2.thrift.port="${THRIFT_PORT}" \
    --conf spark.hadoop.fs.s3a.endpoint="${S3_ENDPOINT}" \
    --conf spark.hadoop.fs.s3a.path.style.access=true \
    --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
    --conf spark.hadoop.fs.s3a.access.key="${S3_ACCESS_KEY}" \
    --conf spark.hadoop.fs.s3a.secret.key="${S3_SECRET_KEY}" \
    --conf spark.hadoop.fs.s3a.endpoint.region="${S3_REGION}" \
    --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
    --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
    --conf spark.hadoop.fs.s3a.impl.disable.cache=true

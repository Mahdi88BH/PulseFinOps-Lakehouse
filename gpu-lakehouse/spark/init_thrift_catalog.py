"""One-shot init before the Thrift server starts.

Creates an empty ``lakehouse.lakehouse`` namespace so that the Hive URI
``hive://spark-thrift:10000/lakehouse`` (PyHive issues ``USE `lakehouse```)
resolves, while Iceberg tables stay at ``lakehouse.gold.*`` etc. The Thrift
server runs with ``spark.sql.defaultCatalog=lakehouse``, so two-part names
(``gold.<table>``) also resolve for Superset datasets.
"""
from common import build_spark_session


def main():
    spark = build_spark_session("thrift-catalog-init")
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.lakehouse")
    spark.sql("SHOW NAMESPACES IN lakehouse").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

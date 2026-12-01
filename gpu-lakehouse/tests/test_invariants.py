"""Silver invariants. Requires Iceberg tables from Phase 5.

Skips cleanly until a Spark session + Silver tables are available.
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

pytest.importorskip("pyspark")

from spark.common import build_spark_session  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    try:
        session = build_spark_session("test-invariants")
    except NotImplementedError:
        pytest.skip("build_spark_session implemented in Phase 3")
    try:
        session.sql("SELECT 1 FROM lakehouse.silver.fct_pods LIMIT 1").collect()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Silver tables not built yet: {exc}")
    return session


def test_no_pod_fanout(spark):
    rows = spark.sql(
        """
        SELECT COUNT(*) AS total,
               COUNT(DISTINCT pod_name) AS distinct_pods
        FROM lakehouse.silver.fct_pods
        """
    ).collect()[0]
    assert rows["total"] == rows["distinct_pods"]


def test_bridge_excludes_non_explicit(spark):
    bad = spark.sql(
        """
        SELECT COUNT(*) AS n
        FROM lakehouse.silver.bridge_pod_allowed_gpu_models b
        JOIN lakehouse.silver.fct_pods f ON f.pod_name = b.pod_name
        WHERE f.gpu_constraint_type NOT IN ('PINNED_SINGLE', 'MULTI_SPEC')
           OR f.num_gpu = 0
        """
    ).collect()[0]["n"]
    assert bad == 0


def test_bridge_allowed_model_count_sums(spark):
    bad = spark.sql(
        """
        SELECT COUNT(*) AS n
        FROM (
          SELECT f.pod_name, f.allowed_model_count,
                 SUM(b.allowed_model_count) AS bridge_sum
          FROM lakehouse.silver.fct_pods f
          JOIN lakehouse.silver.bridge_pod_allowed_gpu_models b
            ON f.pod_name = b.pod_name
          GROUP BY f.pod_name, f.allowed_model_count
        )
        WHERE bridge_sum <> allowed_model_count
        """
    ).collect()[0]["n"]
    assert bad == 0

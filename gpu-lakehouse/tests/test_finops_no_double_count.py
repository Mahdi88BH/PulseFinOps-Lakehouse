"""FinOps no-double-count invariant. Requires Gold tables from Phase 6.

MULTI_SPEC splits a pod's cost across N bridge rows with share_factor=1/N,
so per (pod, window) SUM(share_factor) must be 1.0 and SUM(cost_usd) must
equal the pod's real cost. ANY_GPU_POOL rows use share_factor=1.0. Gold
keeps one snapshot per pipeline run, hence the per-window grouping.
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

pytest.importorskip("pyspark")

from spark.common import build_spark_session  # noqa: E402

GOLD = "lakehouse.gold.finops_gpu_cost_attribution"


@pytest.fixture(scope="module")
def spark():
    try:
        session = build_spark_session("test-finops")
    except NotImplementedError:
        pytest.skip("build_spark_session implemented in Phase 3")
    try:
        session.sql(f"SELECT 1 FROM {GOLD} LIMIT 1").collect()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Gold tables not built yet: {exc}")
    return session


def test_share_factor_sums_to_one_per_pod(spark):
    bad = spark.sql(
        f"""
        SELECT COUNT(*) AS n
        FROM (
          SELECT pod_name, window_ts, SUM(share_factor) AS s
          FROM {GOLD}
          GROUP BY pod_name, window_ts
        )
        WHERE ABS(s - 1.0) > 1e-9
        """
    ).collect()[0]["n"]
    assert bad == 0


def test_any_gpu_pool_share_factor_is_one(spark):
    bad = spark.sql(
        f"""
        SELECT COUNT(*) AS n
        FROM {GOLD}
        WHERE gpu_model = 'ANY_GPU_POOL' AND ABS(share_factor - 1.0) > 1e-9
        """
    ).collect()[0]["n"]
    assert bad == 0


def test_no_negative_cost_or_hours(spark):
    bad = spark.sql(
        f"""
        SELECT COUNT(*) AS n
        FROM {GOLD}
        WHERE cost_usd < 0 OR gpu_hours < 0
        """
    ).collect()[0]["n"]
    assert bad == 0

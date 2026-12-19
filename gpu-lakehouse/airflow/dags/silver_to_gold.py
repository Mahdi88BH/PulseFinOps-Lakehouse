"""DAG silver_to_gold: ingest Bronze, rebuild Silver, run DQ, rebuild Gold.

Flow (every 15 minutes):
  bronze  -> spark-submit streaming_bronze.py --prefix pgserver --bootstrap kafka:29092
  silver  -> spark-submit silver_build.py
  dq_gate -> spark-submit dq_gate.py           (Silver checks; Gold if present)
  gold    -> spark-submit gold_build.py
             && spark-submit dq_gate.py --require-gold
             (Gold's own assertions + a post-Gold finops no-double-count gate)

Each task shells out to a self-contained spark-submit in local[*] mode; the
spark/ code is mounted at /opt/app/spark and S3 credentials come from the
Airflow container environment.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = os.getenv("SPARK_SUBMIT_BIN", "spark-submit")
SPARK_APP_DIR = os.getenv("SPARK_APP_DIR", "/opt/app/spark")
SPARK_MASTER = os.getenv("SPARK_MASTER_URL", "local[*]")


def _submit(script: str, extra: str = "") -> str:
    cmd = f"{SPARK_SUBMIT} --master '{SPARK_MASTER}' {SPARK_APP_DIR}/{script}"
    return f"{cmd} {extra}".strip()


default_args = {
    "owner": "gpu-lakehouse",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="silver_to_gold",
    description=(
        "Bronze ingest -> Silver rebuild -> DQ gate -> Gold rebuild "
        "(+ post-Gold DQ)"
    ),
    start_date=datetime(2024, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["gpu-lakehouse", "bronze", "silver", "gold"],
) as dag:
    bronze = BashOperator(
        task_id="bronze",
        bash_command=_submit(
            "streaming_bronze.py",
            "--prefix pgserver --bootstrap kafka:29092",
        ),
        append_env=True,
    )

    silver = BashOperator(
        task_id="silver",
        bash_command=_submit("silver_build.py"),
        append_env=True,
    )

    dq_gate = BashOperator(
        task_id="dq_gate",
        bash_command=_submit("dq_gate.py"),
        append_env=True,
    )

    gold = BashOperator(
        task_id="gold",
        bash_command=(
            _submit("gold_build.py")
            + " && "
            + _submit("dq_gate.py", "--require-gold")
        ),
        append_env=True,
    )

    bronze >> silver >> dq_gate >> gold

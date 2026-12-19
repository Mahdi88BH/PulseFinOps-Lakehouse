"""Structural test for the silver_to_gold DAG (no Airflow install needed)."""
import importlib.util
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG_PATH = ROOT / "airflow" / "dags" / "silver_to_gold.py"


def _load_dag():
    tasks = []

    class DAG:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class BashOperator:
        def __init__(self, task_id, bash_command, **kwargs):
            self.task_id = task_id
            self.bash_command = bash_command
            self.downstream = []
            tasks.append(self)

        def __rshift__(self, other):
            self.downstream.append(other.task_id)
            return other

    airflow = types.ModuleType("airflow")
    airflow.DAG = DAG
    operators = types.ModuleType("airflow.operators")
    bash = types.ModuleType("airflow.operators.bash")
    bash.BashOperator = BashOperator
    saved = {
        k: sys.modules.get(k)
        for k in ("airflow", "airflow.operators", "airflow.operators.bash")
    }
    sys.modules.update({
        "airflow": airflow,
        "airflow.operators": operators,
        "airflow.operators.bash": bash,
    })
    try:
        spec = importlib.util.spec_from_file_location("silver_to_gold", DAG_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        for name, value in saved.items():
            if value is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value
    return tasks, module.dag


def test_task_order_and_edges():
    tasks, _ = _load_dag()
    assert [t.task_id for t in tasks] == ["bronze", "silver", "dq_gate", "gold"]
    assert tasks[0].downstream == ["silver"]
    assert tasks[1].downstream == ["dq_gate"]
    assert tasks[2].downstream == ["gold"]
    assert tasks[3].downstream == []


def test_schedule_and_commands():
    tasks, dag = _load_dag()
    assert dag.kwargs["schedule"] == "*/15 * * * *"
    assert dag.kwargs["max_active_runs"] == 1
    commands = {t.task_id: t.bash_command for t in tasks}
    assert "streaming_bronze.py" in commands["bronze"]
    assert "--prefix pgserver" in commands["bronze"]
    assert "--bootstrap kafka:29092" in commands["bronze"]
    assert "silver_build.py" in commands["silver"]
    assert "dq_gate.py" in commands["dq_gate"]
    assert commands["dq_gate"].find("--require-gold") == -1
    assert "gold_build.py" in commands["gold"]
    assert commands["gold"].count("spark-submit") == 2
    assert "--require-gold" in commands["gold"]

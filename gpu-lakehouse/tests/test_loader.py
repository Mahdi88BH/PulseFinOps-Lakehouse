"""Loader tests that run without a database (CSV header + key checks)."""
import csv
from pathlib import Path

import pytest

DATA = Path(__file__).resolve().parents[1] / "data"

NODE_HEADERS = ["sn", "cpu_milli", "memory_mib", "gpu", "model"]
POD_HEADERS = [
    "name", "cpu_milli", "memory_mib", "num_gpu", "gpu_milli", "gpu_spec",
    "qos", "pod_phase", "creation_time", "deletion_time", "scheduled_time",
]


def _read(name):
    path = DATA / name
    if not path.exists():
        pytest.skip(f"missing {path}")
    with path.open(newline="") as fh:
        reader = csv.DictReader(fh)
        return reader.fieldnames, list(reader)


def test_node_headers():
    headers, _ = _read("openb_node_list_all_node.csv")
    assert headers == NODE_HEADERS


def test_pod_headers():
    headers, _ = _read("openb_pod_list_gpuspec33.csv")
    assert headers == POD_HEADERS


def test_node_sn_unique():
    _, rows = _read("openb_node_list_all_node.csv")
    sns = [r["sn"] for r in rows]
    assert len(sns) == len(set(sns))


def test_pod_name_unique():
    _, rows = _read("openb_pod_list_gpuspec33.csv")
    names = [r["name"] for r in rows]
    assert len(names) == len(set(names))

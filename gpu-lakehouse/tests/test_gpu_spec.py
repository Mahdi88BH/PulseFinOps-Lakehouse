"""Unit tests for spark/gpu_spec.py (the 6 canonical edge cases)."""
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load():
    spec = importlib.util.spec_from_file_location(
        "gpu_spec", ROOT / "spark" / "gpu_spec.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


gpu_spec = _load()

# (num_gpu, gpu_spec, all_models, expected_type, expected_models)
CASES = [
    (0, None, None, "CPU_ONLY", []),
    (1, None, ["A100", "T4"], "ANY_GPU", ["A100", "T4"]),
    (1, "A100", None, "PINNED_SINGLE", ["A100"]),
    (1, " a100 | A100 ", None, "PINNED_SINGLE", ["A100"]),
    (2, "A100|V100M32", None, "MULTI_SPEC", ["A100", "V100M32"]),
    (1, "T4|P100|T4", None, "MULTI_SPEC", ["P100", "T4"]),
]


@pytest.mark.parametrize("num_gpu,raw,models,ctype,allowed", CASES)
def test_parse(num_gpu, raw, models, ctype, allowed):
    result = gpu_spec.parse(num_gpu, raw, models)
    assert result["constraint_type"] == ctype
    assert result["effective_gpu_units"] == int(num_gpu or 0)
    assert sorted(result["allowed_models"]) == sorted(allowed)
    assert result["allowed_model_count"] == len(allowed)

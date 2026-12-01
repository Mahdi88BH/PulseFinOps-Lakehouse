"""GPU-spec parsing (see PROMPT.md GPU_SPEC PARSING RULES).

parse(num_gpu, gpu_spec, all_models=None) -> dict:
    constraint_type     : CPU_ONLY | ANY_GPU | PINNED_SINGLE | MULTI_SPEC
    allowed_models      : list[str]
    effective_gpu_units : int
    allowed_model_count : int

Rules:
  - trim / uppercase / strip whitespace
  - null or '' -> CPU_ONLY if num_gpu == 0 else ANY_GPU (all models)
  - split on '|', trim, uppercase, drop empties, dedupe (set)
  - 1 unique token -> PINNED_SINGLE ; >1 -> MULTI_SPEC (sorted)
"""


def parse(num_gpu, gpu_spec, all_models=None):
    units = int(num_gpu or 0)
    raw = (gpu_spec or "").strip()

    if raw == "":
        if units == 0:
            return {
                "constraint_type": "CPU_ONLY",
                "allowed_models": [],
                "effective_gpu_units": 0,
                "allowed_model_count": 0,
            }
        models = sorted(
            {str(m).strip().upper() for m in (all_models or []) if str(m).strip()}
        )
        return {
            "constraint_type": "ANY_GPU",
            "allowed_models": models,
            "effective_gpu_units": units,
            "allowed_model_count": len(models),
        }

    tokens = sorted({t.strip().upper() for t in raw.split("|") if t.strip()})
    return {
        "constraint_type": "PINNED_SINGLE" if len(tokens) == 1 else "MULTI_SPEC",
        "allowed_models": tokens,
        "effective_gpu_units": units,
        "allowed_model_count": len(tokens),
    }


# --- 6-case unit test (also reused by the Airflow DQ gate) ------------------
_CASES = [
    # (num_gpu, gpu_spec, all_models, expected_type, expected_models)
    (0, None, None, "CPU_ONLY", []),
    (1, None, ["A100", "T4"], "ANY_GPU", ["A100", "T4"]),
    (1, "A100", None, "PINNED_SINGLE", ["A100"]),
    (1, " a100 | A100 ", None, "PINNED_SINGLE", ["A100"]),
    (2, "A100|V100M32", None, "MULTI_SPEC", ["A100", "V100M32"]),
    (1, "T4|P100|T4", None, "MULTI_SPEC", ["P100", "T4"]),
]


def _run_tests():
    passed = 0
    for i, (num_gpu, raw, models, ctype, allowed) in enumerate(_CASES, 1):
        got = parse(num_gpu, raw, models)
        ok = (
            got["constraint_type"] == ctype
            and sorted(got["allowed_models"]) == sorted(allowed)
            and got["effective_gpu_units"] == int(num_gpu or 0)
            and got["allowed_model_count"] == len(allowed)
        )
        print(
            f"case {i}: {'PASS' if ok else 'FAIL'}  "
            f"num_gpu={num_gpu!r} spec={raw!r} -> {got}"
        )
        passed += int(ok)
    print(f"\n{passed}/{len(_CASES)} gpu_spec cases passed")
    return passed == len(_CASES)


if __name__ == "__main__":
    import sys

    sys.exit(0 if _run_tests() else 1)

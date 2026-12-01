"""R11: the C15 benchmark still measures what it claims to."""

import importlib.util
from pathlib import Path
from types import ModuleType

import agentic_analytics.services.validation as validation_module

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "bench_validation_stats.py"


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("bench_validation_stats", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_benchmark_compares_one_call_against_two() -> None:
    original = validation_module.ValidationContext
    results = _load_script().measure(rows=1000, files=1, repeats=1)

    # combined: one table_stats call serves duplicates and missingness; split: one each.
    assert {mode: calls for mode, (_, calls) in results.items()} == {"combined": 1, "split": 2}
    assert all(len(timings) == 1 for timings, _ in results.values())
    assert validation_module.ValidationContext is original

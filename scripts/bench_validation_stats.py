"""Measure C15: wall-clock of one validation run, combined vs per-check table_stats calls.

"combined" is the shipped behaviour: the first table_stats call for a source asks for what
every selected check needs, so one data-plane worker serves the duplicates and missingness
checks. "split" turns that prefetch off, which reproduces the pre-C15 cost of one worker per
check. Linux only (the data plane needs Landlock).

    uv run --frozen python scripts/bench_validation_stats.py --rows 2000000 --repeats 7
"""

from __future__ import annotations

import argparse
import statistics
import tempfile
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

import agentic_analytics.services.validation as validation_module
from agentic_analytics.dataplane.requests import TableStatsRequest
from agentic_analytics.models import AnalysisSession, SessionMode
from agentic_analytics.runtime import Runtime
from agentic_analytics.settings import Settings
from agentic_analytics.validators.core import ValidationContext

_COMBINED = ValidationContext
# The name services.validation builds each run's context from; "split" rebinds it.
_SWAPPED_NAME = "ValidationContext"


def _split_context(**kwargs: Any) -> Any:
    kwargs["prefetch_null_counts"] = False
    kwargs["prefetch_distinct"] = False
    return _COMBINED(**kwargs)


def _write_sources(workspace: Path, rows: int, files: int) -> list[str]:
    names = []
    for index in range(files):
        ids = list(range(rows))
        table = pa.table(
            {
                "id": [value // 2 for value in ids],  # every key repeats once
                "segment": [f"segment-{value % 100}" for value in ids],
                "measure": [None if value % 3 == 0 else value / 7 for value in ids],
            }
        )
        name = f"source_{index}.parquet"
        pq.write_table(table, workspace / name, compression="zstd")
        names.append(name)
    return names


def _one_run(runtime: Runtime, session: AnalysisSession, keys: dict[str, list[str]]) -> float:
    start = time.perf_counter()
    runtime.validation.validate(session, duplicate_keys=keys)
    return time.perf_counter() - start


def measure(rows: int, files: int, repeats: int) -> dict[str, tuple[list[float], int]]:
    """Per mode: the timings of ``repeats`` runs, and the table_stats calls in one run.

    tests/scenarios/test_bench_validation_stats.py runs this small, so a refactor that stops
    the "split" swap from taking effect fails a test instead of skewing the numbers (R11).
    """

    with tempfile.TemporaryDirectory(prefix="bench-c15-") as tmp:
        root = Path(tmp)
        workspace = root / "workspace"
        workspace.mkdir()
        names = _write_sources(workspace, rows, files)
        runtime = Runtime.create(
            Settings(
                state_dir=root / "state",
                allowed_workspace_roots=[workspace],
                execution_backend="subprocess_dev",
                unsafe_dev=True,
            )
        )
        session = runtime.sessions.add(
            AnalysisSession(workspace_root=str(workspace), mode=SessionMode.PERMISSIVE)
        )
        for name in names:
            runtime.inspector.inspect(session, name)
        keys = {name: ["id"] for name in names}

        client = runtime.validation.data_plane
        assert client is not None
        real_call = client.call
        calls = {"n": 0}

        def counting_call(request: Any, *, deadline_seconds: float) -> dict[str, Any]:
            if isinstance(request, TableStatsRequest):
                calls["n"] += 1
            return real_call(request, deadline_seconds=deadline_seconds)

        client.call = counting_call  # type: ignore[method-assign]

        modes = {"combined": _COMBINED, "split": _split_context}
        timings: dict[str, list[float]] = {mode: [] for mode in modes}
        call_counts: dict[str, int] = {}
        # Fail loudly if a refactor moved the lookup: rebinding a dead name would time
        # "combined" twice and report it as a comparison.
        assert getattr(validation_module, _SWAPPED_NAME) is _COMBINED
        _one_run(runtime, session, keys)  # warm the page cache and imports
        try:
            for _ in range(repeats):
                for mode, factory in modes.items():  # interleaved, so drift hits both modes
                    setattr(validation_module, _SWAPPED_NAME, factory)
                    calls["n"] = 0
                    timings[mode].append(_one_run(runtime, session, keys))
                    call_counts[mode] = calls["n"]
        finally:
            setattr(validation_module, _SWAPPED_NAME, _COMBINED)
    return {mode: (timings[mode], call_counts[mode]) for mode in modes}


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--rows", type=int, default=1_000_000, help="rows per source")
    parser.add_argument("--files", type=int, default=1, help="number of sources")
    parser.add_argument("--repeats", type=int, default=5, help="timed runs per mode")
    args = parser.parse_args()

    results = measure(args.rows, args.files, args.repeats)
    timings = {mode: values for mode, (values, _) in results.items()}
    print(f"rows/source={args.rows} sources={args.files} repeats={args.repeats}")
    for mode, (values, call_count) in results.items():
        print(
            f"{mode:>8}: median {statistics.median(values):.3f}s "
            f"min {min(values):.3f}s max {max(values):.3f}s "
            f"table_stats calls/run {call_count}"
        )
    combined = statistics.median(timings["combined"])
    split = statistics.median(timings["split"])
    print(f"  saving: {split - combined:.3f}s per run ({(split - combined) / split:.0%})")


if __name__ == "__main__":
    main()

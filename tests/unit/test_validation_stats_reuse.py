"""C15: one table_stats worker call per source per validation run."""

from typing import Any

import pytest

from _runtime_factory import MakeRuntime
from agentic_analytics.dataplane import DataPlaneError
from agentic_analytics.dataplane.requests import TableStatsRequest
from agentic_analytics.models import AnalysisSession, SessionMode
from agentic_analytics.runtime import Runtime
from agentic_analytics.validators.core import (
    DEFAULT_VALIDATORS,
    DuplicateObservationValidator,
    MissingnessValidator,
    stats_prefetch,
)

# id 1 repeats (one duplicate key row) and value is missing in 2 of 3 rows; no whole-row repeat.
_DATA = "id,value\n1,\n1,2\n2,\n"


def _setup(make_runtime: MakeRuntime) -> tuple[Runtime, AnalysisSession, list[TableStatsRequest]]:
    runtime = make_runtime()
    workspace = runtime.settings.allowed_workspace_roots[0]
    (workspace / "data.csv").write_text(_DATA, encoding="utf-8")
    session = runtime.sessions.add(
        AnalysisSession(workspace_root=str(workspace), mode=SessionMode.PERMISSIVE)
    )
    runtime.inspector.inspect(session, "data.csv")
    return runtime, session, []


def _record(
    runtime: Runtime,
    monkeypatch: pytest.MonkeyPatch,
    calls: list[TableStatsRequest],
    *,
    fail_combined: bool = False,
) -> None:
    client = runtime.validation.data_plane
    assert client is not None
    real_call = client.call

    def call(request: Any, *, deadline_seconds: float) -> dict[str, Any]:
        if isinstance(request, TableStatsRequest):
            calls.append(request)
            if fail_combined and request.null_counts and request.distinct:
                raise DataPlaneError("timeout", "Timeout", "data-plane worker timed out")
        return real_call(request, deadline_seconds=deadline_seconds)

    monkeypatch.setattr(client, "call", call)


def _codes(findings: list[Any]) -> set[str]:
    return {finding.code for finding in findings}


def test_duplicates_and_missingness_share_one_worker_call(
    make_runtime: MakeRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, session, calls = _setup(make_runtime)
    _record(runtime, monkeypatch, calls)

    run, findings = runtime.validation.validate(session, duplicate_keys={"data.csv": ["id"]})

    assert len(calls) == 1
    assert (calls[0].null_counts, calls[0].distinct, calls[0].duplicate_keys) == (
        True,
        True,
        ("id",),
    )
    assert {"duplicates", "missingness"} <= set(run.checks_run)
    assert {"DUPLICATE_KEYS", "HIGH_MISSINGNESS"} <= _codes(findings)
    assert "DUPLICATE_ROWS" not in _codes(findings)


def test_a_single_check_asks_only_for_what_it_needs(
    make_runtime: MakeRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, session, calls = _setup(make_runtime)
    _record(runtime, monkeypatch, calls)

    run, findings = runtime.validation.validate(
        session, checks=["missingness"], duplicate_keys={"data.csv": ["id"]}
    )

    assert [(call.null_counts, call.distinct, call.duplicate_keys) for call in calls] == [
        (True, False, ())
    ]
    assert run.checks_run == ["missingness"]
    assert "HIGH_MISSINGNESS" in _codes(findings)


def test_a_failed_combined_call_falls_back_to_each_checks_own_call(
    make_runtime: MakeRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, session, calls = _setup(make_runtime)
    _record(runtime, monkeypatch, calls, fail_combined=True)

    run, findings = runtime.validation.validate(session, duplicate_keys={"data.csv": ["id"]})

    # The combined call fails; duplicates and missingness each retry with only their own needs,
    # and neither is reported inconclusive because of the other's prefetch.
    assert [(call.null_counts, call.distinct) for call in calls] == [
        (True, True),
        (False, True),
        (True, False),
    ]
    assert {"duplicates", "missingness"} <= set(run.checks_run)
    inconclusive = {entry["check"] for entry in run.checks_inconclusive}
    assert not {"duplicates", "missingness"} & inconclusive
    assert {"DUPLICATE_KEYS", "HIGH_MISSINGNESS"} <= _codes(findings)


def test_prefetch_follows_the_validators_not_their_names() -> None:
    # R14: renaming a check must not silently turn the combined call off.
    class RenamedDuplicates(DuplicateObservationValidator):
        name = "duplicate-rows"

    class RenamedMissingness(MissingnessValidator):
        name = "null-share"

    assert stats_prefetch([RenamedDuplicates()]) == (False, True)
    assert stats_prefetch([RenamedMissingness()]) == (True, False)
    assert stats_prefetch([RenamedDuplicates(), RenamedMissingness()]) == (True, True)
    assert stats_prefetch(
        v for v in DEFAULT_VALIDATORS if v.name not in {"duplicates", "missingness"}
    ) == (False, False)

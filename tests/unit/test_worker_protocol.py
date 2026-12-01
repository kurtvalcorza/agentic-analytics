"""R5/R6: the worker envelope and the results coming back are decoded strictly."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from _runtime_factory import build_runtime
from agentic_analytics.dataplane import DataPlaneClient, DataPlaneError
from agentic_analytics.dataplane.requests import (
    EngineLimits,
    Envelope,
    OsLimits,
    ParentBinding,
    ProfileResult,
    QueryResult,
    RequestError,
    TableStats,
    TableStatsRequest,
)
from agentic_analytics.dataplane.sandbox import SandboxPolicy
from agentic_analytics.models import AnalysisSession, ExecutionStatus, SessionMode
from agentic_analytics.services.query import QueryExecutionError
from agentic_analytics.settings import Settings

LIMITS = EngineLimits(timeout_seconds=5, memory_limit="256MB", preview_bytes=4096, cell_chars=64)
OS_LIMITS = OsLimits(
    address_space_bytes=2 * 1024**3, cpu_seconds=60, max_file_bytes=1024**2, max_open_files=256
)
POLICY = SandboxPolicy(mode="auto", write_dirs=("/tmp/x",))
ENVELOPE = Envelope(
    op="profile",
    payload={"anything": "decoded later"},
    os_limits=OS_LIMITS,
    sandbox=POLICY.to_json(),
    parent=ParentBinding(pid=1234, pdeathsig=True),
)
QUERY_RESULT = {
    "columns": ["a"],
    "rows": [[1]],
    "materialized": 1,
    "truncated": False,
    "spill_capped": False,
    "spilled": False,
}


# --- envelope (R6) ------------------------------------------------------------------------


def test_envelope_and_policy_round_trip() -> None:
    assert Envelope.from_json(json.loads(json.dumps(ENVELOPE.to_json()))) == ENVELOPE
    assert SandboxPolicy.from_json(POLICY.to_json()) == POLICY


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda e: e.pop("os_limits"), "missing"),
        (lambda e: e.update(extra=1), "unknown fields"),
        (lambda e: e["os_limits"].pop("max_open_files"), "missing"),
        (lambda e: e["os_limits"].update(max_open_file=256), "unknown fields"),
        (lambda e: e["os_limits"].update(cpu_seconds=0), "positive"),
        (lambda e: e["os_limits"].update(cpu_seconds=None), "integer"),
        (lambda e: e["parent"].update(pid=0), "positive"),
        (lambda e: e["parent"].update(pdeathsig="yes"), "boolean"),
        (lambda e: e.update(payload=[]), "object"),
    ],
)
def test_envelope_refuses_missing_renamed_or_mistyped_fields(change: Any, message: str) -> None:
    # Before R6 a missing limit was read as "no limit" and a missing parent as "unbound".
    envelope = json.loads(json.dumps(ENVELOPE.to_json()))
    change(envelope)
    with pytest.raises(RequestError, match=message):
        Envelope.from_json(envelope)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p.pop("protected_roots"),
        lambda p: p.update(write_dir=["/x"]),
        lambda p: p.update(mode="permissive"),
        lambda p: p.update(read_files="/etc/passwd"),
    ],
)
def test_sandbox_policy_refuses_missing_renamed_or_mistyped_fields(change: Any) -> None:
    # Before R6 a missing field fell back to its default (mode "auto", no protected roots).
    policy = POLICY.to_json()
    change(policy)
    with pytest.raises(ValueError):
        SandboxPolicy.from_json(policy)


@pytest.mark.parametrize("stdin", [b"{not json", json.dumps({"op": "profile"}).encode()])
def test_the_worker_refuses_a_malformed_envelope_before_applying_it(
    tmp_path: Path, stdin: bytes
) -> None:
    completed = subprocess.run(
        [sys.executable, "-I", "-m", "agentic_analytics.dataplane.worker"],
        input=stdin,
        capture_output=True,
        timeout=60,
        cwd=tmp_path,
    )

    response = json.loads(completed.stdout)
    assert completed.returncode == 2, completed.stderr
    assert response["error"]["category"] == "invalid_request"
    assert response["error"]["message"] == "data-plane worker rejected a malformed request"


# --- results (R5) ---------------------------------------------------------------------------


def test_query_result_decodes_and_enforces_the_completeness_invariant() -> None:
    assert QueryResult.from_json(QUERY_RESULT).materialized == 1
    with pytest.raises(RequestError, match="truncated preview"):
        QueryResult.from_json({**QUERY_RESULT, "spill_capped": True, "truncated": False})
    with pytest.raises(RequestError, match="missing"):
        QueryResult.from_json({k: v for k, v in QUERY_RESULT.items() if k != "spilled"})
    with pytest.raises(RequestError, match="must not be negative"):
        QueryResult.from_json({**QUERY_RESULT, "materialized": -1})


def test_table_stats_must_carry_what_the_request_asked_for() -> None:
    asked = TableStatsRequest(
        limits=LIMITS, path="/d/a.csv", kind="csv", null_counts=True, distinct=True
    )
    full = {"columns": ["a"], "total": 3, "null_counts": {"a": 1}, "distinct": 2}

    stats = TableStats.from_json(full, asked)

    assert (stats.total, stats.distinct, stats.null_counts) == (3, 2, {"a": 1})
    with pytest.raises(RequestError, match="missing"):
        TableStats.from_json({"columns": ["a"], "total": 3, "null_counts": {"a": 1}}, asked)
    with pytest.raises(RequestError, match="cover exactly"):
        TableStats.from_json({**full, "null_counts": {}}, asked)
    keyed = TableStatsRequest(limits=LIMITS, path="/d/a.csv", kind="csv", duplicate_keys=("a",))
    with pytest.raises(RequestError, match="duplicate_key_rows"):
        TableStats.from_json({"columns": ["a"], "total": 3}, keyed)
    assert TableStats.from_json(
        {"columns": ["a"], "total": 3, "unknown_keys": ["b"]}, keyed
    ).unknown_keys == ("b",)


def test_profile_result_checks_the_profile_fields() -> None:
    profile = {
        "schema": [],
        "row_count": 0,
        "null_counts": {},
        "duplicate_row_count": 0,
        "sample": [],
        "sample_truncated": False,
        "profile_truncated": False,
    }
    assert ProfileResult.from_json({"schema": [], "profile": profile}).profile == profile
    with pytest.raises(RequestError, match="missing"):
        ProfileResult.from_json(
            {"schema": [], "profile": {k: v for k, v in profile.items() if k != "row_count"}}
        )


def test_client_turns_a_malformed_result_or_error_into_a_data_plane_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = DataPlaneClient(Settings(state_dir=tmp_path / "state"))
    request = TableStatsRequest(limits=LIMITS, path="/d/a.csv", kind="csv", distinct=True)

    monkeypatch.setattr(client, "call", lambda *_, **__: {"columns": [], "total": 1})
    with pytest.raises(DataPlaneError) as caught:
        client.table_stats(request, deadline_seconds=5)
    assert (caught.value.category, caught.value.error_type) == ("internal", "MalformedResponse")

    # A non-object "error" used to raise AttributeError outside the DataPlaneError contract.
    monkeypatch.undo()
    monkeypatch.setattr(client, "_run_worker", lambda *_: (1, b'{"error": "boom"}', False, False))
    with pytest.raises(DataPlaneError) as caught:
        client.call(request, deadline_seconds=5)
    assert (caught.value.category, caught.value.error_type) == ("internal", "MalformedResponse")


def test_a_malformed_query_result_is_audited_and_leaves_no_spill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Before R5 this escaped QueryService's failure path as a KeyError (or passed an assert
    # that python -O strips): no failure record and an orphaned spill file.
    runtime = build_runtime(tmp_path)
    workspace = runtime.settings.allowed_workspace_roots[0]
    (workspace / "data.csv").write_text("value\n1\n2\n", encoding="utf-8")
    session = runtime.sessions.add(
        AnalysisSession(workspace_root=str(workspace), mode=SessionMode.PERMISSIVE)
    )
    source, _ = runtime.inspector.inspect(session, "data.csv")
    client = runtime.query.data_plane
    real_call = client.call
    spills: list[Path] = []

    def call(request: Any, *, deadline_seconds: float) -> dict[str, Any]:
        result = real_call(request, deadline_seconds=deadline_seconds)
        spills.append(Path(request.spill_path))
        Path(request.spill_path).write_bytes(b"partial")
        return {**result, "spill_capped": True, "truncated": False}

    monkeypatch.setattr(client, "call", call)

    with pytest.raises(QueryExecutionError, match="malformed worker response"):
        runtime.query.execute(session, f"SELECT * FROM source('{source.id}')")

    assert spills and not spills[0].exists()
    statuses = [record.status for record in runtime.executions.list(session.id)]
    assert ExecutionStatus.FAILED in statuses

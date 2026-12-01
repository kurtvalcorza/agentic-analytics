"""validate_analysis warns when evidence rests on a non-conformant execution (R-C).

The guard is always on, independent of the selected checks, so a run whose provenance includes
a host-native (subprocess_dev) execution can never read as a clean "validated". Strict sessions
refuse that backend at execution time, so this only fires in permissive sessions.
"""

from pathlib import Path

from _runtime_factory import add_session, build_runtime
from agentic_analytics.models import (
    EvidenceClassification,
    EvidenceItem,
    ExecutionRecord,
    ExecutionStatus,
    ExecutionType,
    SessionMode,
    ValidationSeverity,
)
from agentic_analytics.models.common import utc_now


def _nonconformant_execution(session_id: str) -> ExecutionRecord:
    return ExecutionRecord(
        session_id=session_id,
        execution_type=ExecutionType.MANAGED_PYTHON,
        status=ExecutionStatus.SUCCEEDED,
        request={"code": "print(1)"},
        completed_at=utc_now(),
        runtime={"backend": "subprocess_dev", "backend_conformant": False},
    )


def test_evidence_from_nonconformant_execution_is_flagged(tmp_path: Path) -> None:
    runtime = build_runtime(tmp_path)  # subprocess_dev + unsafe_dev
    session = add_session(
        runtime, {"d.csv": "v\n1\n2\n"}, mode=SessionMode.PERMISSIVE, inspect=["d.csv"]
    )
    source = runtime.sources.list(session.id)[0]
    record = _nonconformant_execution(session.id)
    runtime.executions.add(record)
    evidence = EvidenceItem(
        session_id=session.id,
        classification=EvidenceClassification.DERIVED_FACT,
        claim="derived from a host-native run",
        material=True,
        source_ids=[source.id],
        execution_ids=[record.id],
    )

    findings = runtime.validation._provenance_conformance_findings(session, [evidence])

    assert [finding.code for finding in findings] == ["NON_CONFORMANT_EXECUTION_BACKEND"]
    assert findings[0].severity == ValidationSeverity.WARNING
    assert findings[0].details["executions"] == [record.id]


def test_conformant_execution_is_not_flagged(tmp_path: Path) -> None:
    runtime = build_runtime(tmp_path)
    session = add_session(
        runtime, {"d.csv": "v\n1\n"}, mode=SessionMode.PERMISSIVE, inspect=["d.csv"]
    )
    source = runtime.sources.list(session.id)[0]
    record = ExecutionRecord(
        session_id=session.id,
        execution_type=ExecutionType.MANAGED_PYTHON,
        status=ExecutionStatus.SUCCEEDED,
        request={"code": "print(1)"},
        completed_at=utc_now(),
        runtime={"backend": "docker", "backend_conformant": True},
    )
    runtime.executions.add(record)
    evidence = EvidenceItem(
        session_id=session.id,
        classification=EvidenceClassification.DERIVED_FACT,
        claim="derived from a sandboxed run",
        material=True,
        source_ids=[source.id],
        execution_ids=[record.id],
    )

    assert runtime.validation._provenance_conformance_findings(session, [evidence]) == []


def test_evidence_without_executions_is_not_flagged(tmp_path: Path) -> None:
    runtime = build_runtime(tmp_path)
    session = add_session(
        runtime, {"d.csv": "v\n1\n"}, mode=SessionMode.PERMISSIVE, inspect=["d.csv"]
    )
    source = runtime.sources.list(session.id)[0]
    evidence = EvidenceItem(
        session_id=session.id,
        classification=EvidenceClassification.SOURCE_FACT,
        claim="straight from the source",
        material=True,
        source_ids=[source.id],
    )

    assert runtime.validation._provenance_conformance_findings(session, [evidence]) == []

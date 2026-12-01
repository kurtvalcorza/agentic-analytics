from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol, TypeGuard

from agentic_analytics.dataplane import DataPlaneClient, DataPlaneError
from agentic_analytics.dataplane.requests import TableStats, TableStatsRequest
from agentic_analytics.integrity import fingerprint_file
from agentic_analytics.models import (
    READABLE_SOURCE_KINDS,
    AnalysisSession,
    DataSource,
    EvidenceItem,
    ValidationFinding,
    ValidationSeverity,
)
from agentic_analytics.services.workspace import WorkspaceAuthorizationError, WorkspaceService

_SUPPORTED_TABULAR = READABLE_SOURCE_KINDS
# Source-format, filesystem, resource, timeout, and worker-crash failures make a data check
# incomplete (inconclusive). SQL programming errors are raised as caller errors instead.


@dataclass(frozen=True, slots=True)
class _StatsShape:
    """Which optional counts a table_stats request computes."""

    null_counts: bool
    distinct: bool
    duplicate_keys: tuple[str, ...]

    def covers(self, other: _StatsShape) -> bool:
        # A request for duplicate counts needs the exact keys: a result for other keys reports
        # a different duplicate_key_rows (or unknown_keys). A request for neither ignores them.
        keys_match = self.duplicate_keys == other.duplicate_keys or not (
            other.distinct or other.duplicate_keys
        )
        return (
            (self.null_counts or not other.null_counts)
            and (self.distinct or not other.distinct)
            and keys_match
        )

    def widen(
        self, *, null_counts: bool, distinct: bool, duplicate_keys: tuple[str, ...]
    ) -> _StatsShape:
        return _StatsShape(
            self.null_counts or null_counts,
            self.distinct or distinct,
            self.duplicate_keys or duplicate_keys,
        )


@dataclass(slots=True)
class ValidationContext:
    session: AnalysisSession
    evidence: list[EvidenceItem]
    sources: list[DataSource]
    workspace_root: Path
    # The one path-authorization implementation (allowlist, containment, protected roots).
    workspace: WorkspaceService
    claim_texts: list[str] = field(default_factory=list)
    # Per-source duplicate keys supplied through the public validate_analysis call, keyed by
    # source relative_path or source id. Makes the key-based duplicate check reachable via MCP.
    duplicate_keys: dict[str, list[str]] = field(default_factory=dict)
    # Isolated DuckDB worker (SEC-02); required by the checks that read source data.
    data_plane: DataPlaneClient | None = None
    # What this run's data checks will ask of each source (C15). The first table_stats call
    # for a source asks for all of it, so one worker serves every check that reads the source.
    # The validation service sets these from the selected checks; both default off.
    prefetch_null_counts: bool = False
    prefetch_distinct: bool = False
    _stats: dict[tuple[str, str], tuple[_StatsShape, TableStats]] = field(
        default_factory=dict, init=False, repr=False
    )
    # Sources whose combined call failed this run; later checks ask only for their own needs.
    _no_prefetch: set[tuple[str, str]] = field(default_factory=set, init=False, repr=False)

    def table_stats(
        self,
        source: DataSource,
        path: Path,
        *,
        null_counts: bool = False,
        distinct: bool = False,
        duplicate_keys: Sequence[str] = (),
    ) -> TableStats:
        asked = _StatsShape(null_counts, distinct, tuple(duplicate_keys))
        key = (source.id, str(path))
        cached = self._stats.get(key)
        if cached is not None and cached[0].covers(asked):
            return cached[1]
        wide = asked.widen(
            null_counts=self.prefetch_null_counts,
            distinct=self.prefetch_distinct,
            duplicate_keys=(
                tuple(self.source_duplicate_keys(source)) if self.prefetch_distinct else ()
            ),
        )
        if wide != asked and key not in self._no_prefetch:
            try:
                stats = self._call_table_stats(source, path, wide)
            except (DataPlaneError, ValueError):
                # The combined scan does more work under the same deadline and limits. Retry
                # with only what this check asked for, so prefetching for a later check can
                # never make this one inconclusive.
                self._no_prefetch.add(key)
            else:
                self._stats[key] = (wide, stats)
                return stats
        stats = self._call_table_stats(source, path, asked)
        self._stats[key] = (asked, stats)
        return stats

    def _call_table_stats(self, source: DataSource, path: Path, shape: _StatsShape) -> TableStats:
        if self.data_plane is None:
            raise RuntimeError("data-reading validation checks require a data-plane client")
        timeout = self.data_plane.settings.data_plane_timeout_seconds
        try:
            return self.data_plane.table_stats(
                TableStatsRequest(
                    path=str(path),
                    kind=source.kind.value,
                    limits=self.data_plane.limits(timeout),
                    null_counts=shape.null_counts,
                    distinct=shape.distinct,
                    duplicate_keys=shape.duplicate_keys,
                ),
                deadline_seconds=timeout,
            )
        except DataPlaneError as exc:
            if exc.category == "sql":
                # Never embed the worker message: DuckDB errors quote the SQL, which contains
                # the absolute source path.
                raise ValueError(
                    f"validation query failed for source {source.id} ({exc.error_type})"
                ) from exc
            raise

    def resolve_source_file(self, source: DataSource) -> Path | None:
        # None (never an exception) so one unreadable source does not abort the whole run.
        if source.relative_path is None:
            return None
        try:
            return self.workspace.resolve_file(self.workspace_root, source.relative_path)
        except WorkspaceAuthorizationError:
            return None

    def source_duplicate_keys(self, source: DataSource) -> list[str]:
        if source.relative_path and source.relative_path in self.duplicate_keys:
            return list(self.duplicate_keys[source.relative_path])
        if source.id in self.duplicate_keys:
            return list(self.duplicate_keys[source.id])
        meta = source.profile.get("validation", {})
        keys_raw = meta.get("duplicate_keys", []) if isinstance(meta, dict) else []
        return [str(key) for key in keys_raw] if isinstance(keys_raw, list) else []


@dataclass(slots=True)
class CheckResult:
    check: str
    findings: list[ValidationFinding] = field(default_factory=list)
    outcome: str = "run"
    reason: str | None = None


class Validator(Protocol):
    name: str

    def check(self, context: ValidationContext) -> CheckResult: ...


def stats_prefetch(validators: Iterable[Validator]) -> tuple[bool, bool]:
    """``(null_counts, distinct)``: what these validators will ask ``table_stats`` for (C15).

    A validator that reads table statistics declares it with ``table_stats_null_counts`` or
    ``table_stats_distinct``, so the prefetch follows the validator, not its name.
    """

    selected = list(validators)
    return (
        any(getattr(validator, "table_stats_null_counts", False) for validator in selected),
        any(getattr(validator, "table_stats_distinct", False) for validator in selected),
    )


def _finding(
    context: ValidationContext,
    check: str,
    code: str,
    severity: ValidationSeverity,
    message: str,
    *,
    entity_refs: list[dict[str, str]] | None = None,
    details: dict[str, object] | None = None,
    remediation: str | None = None,
) -> ValidationFinding:
    return ValidationFinding(
        session_id=context.session.id,
        code=code,
        severity=severity,
        message=message,
        entity_refs=entity_refs or [],
        check=check,
        details=details or {},
        remediation=remediation,
    )


def _normalize_claim(value: str) -> str:
    return " ".join(value.casefold().split())


def _is_number(value: object) -> TypeGuard[int | float]:
    # bool is a subclass of int; a boolean is never a meaningful analytical quantity.
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _required[T](value: T | None, name: str) -> T:
    # The context's cache only returns stats whose shape covers what was asked, and
    # TableStats refuses a result that lacks an asked-for field, so this never fires.
    if value is None:
        raise DataPlaneError("internal", "MalformedResponse", f"table_stats lacks {name}")
    return value


def _inconclusive(check: str, reason: str) -> CheckResult:
    return CheckResult(check, outcome="inconclusive", reason=reason)


def _source_read_failure(result: CheckResult, source: DataSource, error: Exception) -> None:
    result.outcome = "inconclusive"
    # Keep diagnostics bounded and avoid returning DuckDB's full source contents/host path.
    name = error.error_type if isinstance(error, DataPlaneError) else type(error).__name__
    reason = f"could not read source {source.id}: {name}"
    result.reason = f"{result.reason}; {reason}" if result.reason else reason


class EvidenceCoverageValidator:
    name = "evidence_coverage"

    def check(self, context: ValidationContext) -> CheckResult:
        if not context.claim_texts:
            return _inconclusive(self.name, "no final claim_texts supplied")
        material_claims = {
            _normalize_claim(item.claim) for item in context.evidence if item.material
        }
        findings: list[ValidationFinding] = []
        for claim in context.claim_texts:
            if _normalize_claim(claim) in material_claims:
                continue
            findings.append(
                _finding(
                    context,
                    self.name,
                    "MISSING_MATERIAL_EVIDENCE",
                    ValidationSeverity.BLOCKING,
                    f"Material claim has no registered evidence linkage: {claim}",
                    details={"claim": claim},
                    remediation=(
                        "Register a material evidence item for this claim or remove it "
                        "from the final claims."
                    ),
                )
            )
        return CheckResult(self.name, findings)


class StaleSourceValidator:
    name = "stale_sources"

    def check(self, context: ValidationContext) -> CheckResult:
        findings: list[ValidationFinding] = []
        result = CheckResult(self.name, findings)
        checked = 0
        for source in context.sources:
            if source.relative_path is None:
                continue
            checked += 1
            path = context.resolve_source_file(source)
            if path is None:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "SOURCE_MISSING",
                        ValidationSeverity.BLOCKING,
                        f"Registered source is no longer present: {source.relative_path}",
                        entity_refs=[{"type": "source", "id": source.id}],
                        remediation=("Restore and re-inspect the source before final validation."),
                    )
                )
                continue
            try:
                current = fingerprint_file(path)
            except OSError as exc:
                _source_read_failure(result, source, exc)
                continue
            if current != source.fingerprint:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "STALE_SOURCE",
                        ValidationSeverity.BLOCKING,
                        (f"Source fingerprint changed after registration: {source.display_name}"),
                        entity_refs=[{"type": "source", "id": source.id}],
                        details={
                            "registered": source.fingerprint,
                            "current": current,
                        },
                        remediation=("Re-inspect the changed source and rerun dependent analyses."),
                    )
                )
        if checked == 0:
            return _inconclusive(self.name, "no local file sources")
        return result


class DuplicateObservationValidator:
    name = "duplicates"
    table_stats_distinct = True

    def check(self, context: ValidationContext) -> CheckResult:
        findings: list[ValidationFinding] = []
        result = CheckResult(self.name, findings)
        supported = 0
        for source in context.sources:
            if source.relative_path is None or source.kind not in _SUPPORTED_TABULAR:
                continue
            path = context.resolve_source_file(source)
            if path is None:
                # Missing/escaped sources are reported by stale_sources; do not abort here.
                continue
            supported += 1
            keys = context.source_duplicate_keys(source)
            try:
                stats = context.table_stats(
                    source, path, distinct=self.table_stats_distinct, duplicate_keys=keys
                )
            except DataPlaneError as exc:
                _source_read_failure(result, source, exc)
                continue
            if stats.unknown_keys:
                raise ValueError(
                    f"unknown duplicate key column(s) for source {source.id}: "
                    f"{', '.join(stats.unknown_keys)}"
                )
            duplicate_rows = stats.total - _required(stats.distinct, "distinct")
            if duplicate_rows > 0:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "DUPLICATE_ROWS",
                        ValidationSeverity.WARNING,
                        f"Source contains {duplicate_rows} duplicate whole-row observations.",
                        entity_refs=[{"type": "source", "id": source.id}],
                        details={"duplicate_rows": duplicate_rows, "mode": "whole_row"},
                        remediation=(
                            "Confirm whether duplicate rows are legitimate repeated observations."
                        ),
                    )
                )
            duplicate_keys = stats.duplicate_key_rows or 0
            if keys and duplicate_keys > 0:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "DUPLICATE_KEYS",
                        ValidationSeverity.ERROR,
                        f"Configured observation key is duplicated {duplicate_keys} times.",
                        entity_refs=[{"type": "source", "id": source.id}],
                        details={
                            "duplicate_rows": duplicate_keys,
                            "mode": "configured_key",
                            "keys": keys,
                        },
                        remediation=(
                            "Resolve duplicate primary observations or register the correct "
                            "analytical grain."
                        ),
                    )
                )
        if supported == 0:
            return _inconclusive(self.name, "no supported tabular sources")
        return result


class MissingnessValidator:
    name = "missingness"
    table_stats_null_counts = True

    def check(self, context: ValidationContext) -> CheckResult:
        findings: list[ValidationFinding] = []
        result = CheckResult(self.name, findings)
        supported = 0
        for source in context.sources:
            if source.relative_path is None or source.kind not in _SUPPORTED_TABULAR:
                continue
            path = context.resolve_source_file(source)
            if path is None:
                continue
            supported += 1
            try:
                stats = context.table_stats(source, path, null_counts=self.table_stats_null_counts)
            except DataPlaneError as exc:
                _source_read_failure(result, source, exc)
                continue
            total = stats.total
            if total == 0:
                continue
            meta = source.profile.get("validation", {})
            if isinstance(meta, dict):
                warning_threshold = float(meta.get("missingness_warning_threshold", 0.10))
                error_threshold = float(meta.get("missingness_error_threshold", 0.30))
            else:
                warning_threshold = 0.10
                error_threshold = 0.30
            null_counts = _required(stats.null_counts, "null_counts")
            for column in stats.columns:
                missing = null_counts[column]
                rate = missing / total
                if rate < warning_threshold:
                    continue
                severity = (
                    ValidationSeverity.ERROR
                    if rate >= error_threshold
                    else ValidationSeverity.WARNING
                )
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "HIGH_MISSINGNESS",
                        severity,
                        f"Column {column!r} has {rate:.1%} missing values.",
                        entity_refs=[{"type": "source", "id": source.id}],
                        details={
                            "column": column,
                            "missing": missing,
                            "total": total,
                            "rate": rate,
                        },
                        remediation=(
                            "Assess the missing-data mechanism and document or revise the "
                            "handling strategy."
                        ),
                    )
                )
        if supported == 0:
            return _inconclusive(self.name, "no supported tabular sources")
        return result


class DenominatorConsistencyValidator:
    name = "denominator_consistency"

    def check(self, context: ValidationContext) -> CheckResult:
        findings: list[ValidationFinding] = []
        checked = 0
        for item in context.evidence:
            if not isinstance(item.value, dict) or "denominator" not in item.value:
                continue
            checked += 1
            denominator = item.value.get("denominator")
            numerator = item.value.get("numerator")
            expected = item.value.get("expected_denominator")
            if not _is_number(denominator) or denominator <= 0:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "INVALID_DENOMINATOR",
                        ValidationSeverity.BLOCKING,
                        "Registered denominator must be a positive number.",
                        entity_refs=[{"type": "evidence", "id": item.id}],
                        remediation=(
                            "Register the denominator used for the reported statistic explicitly."
                        ),
                    )
                )
                continue
            if _is_number(numerator) and numerator > denominator:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "NUMERATOR_EXCEEDS_DENOMINATOR",
                        ValidationSeverity.BLOCKING,
                        "Registered numerator exceeds its denominator.",
                        entity_refs=[{"type": "evidence", "id": item.id}],
                        details={
                            "numerator": numerator,
                            "denominator": denominator,
                        },
                        remediation=(
                            "Correct the numerator/denominator metadata and recompute the claim."
                        ),
                    )
                )
            if _is_number(expected) and expected != denominator:
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "DENOMINATOR_MISMATCH",
                        ValidationSeverity.ERROR,
                        ("Reported denominator differs from the registered expected denominator."),
                        entity_refs=[{"type": "evidence", "id": item.id}],
                        details={
                            "denominator": denominator,
                            "expected_denominator": expected,
                        },
                        remediation=(
                            "Reconcile the analysis denominator with the registered "
                            "eligible population."
                        ),
                    )
                )
        if checked == 0:
            return _inconclusive(self.name, "no denominator metadata registered")
        return CheckResult(self.name, findings)


_CAUSAL = re.compile(
    r"\b(caus(?:e|ed|es|ing|al|ally|ation)|led to|resulted in|responsible for|"
    r"treatment effect|causal effect)\b",
    re.IGNORECASE,
)
_SUPPORTED_CAUSAL_DESIGNS = {
    "randomized_experiment",
    "randomized_controlled_trial",
    "quasi_experimental",
}


class UnsupportedCausalLanguageValidator:
    name = "causal_language"

    def check(self, context: ValidationContext) -> CheckResult:
        design = str(context.session.metadata.get("analysis_design", "")).casefold()
        explicitly_supported = context.session.metadata.get("causal_design") is True
        declared_design = explicitly_supported or design in _SUPPORTED_CAUSAL_DESIGNS
        findings: list[ValidationFinding] = []
        # Track the originating evidence id so an evidence-derived finding can link back to it.
        if context.claim_texts:
            candidates: list[tuple[str, str | None]] = [
                (claim, None) for claim in context.claim_texts
            ]
        else:
            candidates = [(item.claim, item.id) for item in context.evidence if item.material]
        for claim, evidence_id in candidates:
            if not _CAUSAL.search(claim):
                continue
            entity_refs = (
                [{"type": "evidence", "id": evidence_id}] if evidence_id is not None else []
            )
            if declared_design:
                # The design is session metadata supplied by the caller, not evidence the
                # runtime checked. Accept the wording but disclose that it rests on an assertion.
                findings.append(
                    _finding(
                        context,
                        self.name,
                        "CAUSAL_DESIGN_ASSERTED",
                        ValidationSeverity.INFO,
                        (
                            "Causal language accepted on the caller's declared design, which "
                            f"the runtime has not verified: {claim}"
                        ),
                        entity_refs=entity_refs,
                        details={
                            "analysis_design": design or None,
                            "causal_design_declared": explicitly_supported,
                            "claim": claim,
                        },
                        remediation=(
                            "Document the identification strategy and supporting design "
                            "evidence alongside the claim."
                        ),
                    )
                )
                continue
            findings.append(
                _finding(
                    context,
                    self.name,
                    "UNSUPPORTED_CAUSAL_CLAIM",
                    ValidationSeverity.BLOCKING,
                    (f"Causal language is unsupported by the registered design: {claim}"),
                    entity_refs=entity_refs,
                    details={"analysis_design": design or None, "claim": claim},
                    remediation=(
                        "Use associational wording or register a supported causal design."
                    ),
                )
            )
        return CheckResult(self.name, findings)


DEFAULT_VALIDATORS: tuple[Validator, ...] = (
    EvidenceCoverageValidator(),
    StaleSourceValidator(),
    DuplicateObservationValidator(),
    MissingnessValidator(),
    DenominatorConsistencyValidator(),
    UnsupportedCausalLanguageValidator(),
)

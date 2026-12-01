"""The typed protocol between the server and the data-plane worker (C10, R5, R6).

One dataclass per operation is shared by both ends: the server builds it, the client turns it
into the JSON sent on the worker's stdin, and the worker decodes and validates it before
dispatch. The envelope around it (OS limits, sandbox policy, parent binding) and the result
coming back are decoded just as strictly: a missing, unknown or mistyped field is an error,
never a silent default.

Each request names the files it reads (:meth:`read_paths`) and the directories it writes
(:meth:`write_dirs`), and the sandbox grants are built from those methods alone, so a new
payload key can never widen or narrow what the worker may touch by accident.

Standard library only: the worker imports this before DuckDB, and it must stay importable in
the confined process.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from typing import Any, ClassVar, Self


class RequestError(ValueError):
    """A worker message is malformed: missing, unknown or mistyped fields.

    Raised for requests and envelopes (the worker answers ``invalid_request``) and for
    results (the client raises ``DataPlaneError("internal", "MalformedResponse")``).
    """


# --- strict field readers -------------------------------------------------------------------


def _object(value: Any, what: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise RequestError(f"{what} must be an object")
    return value


def _keys(
    data: dict[str, Any],
    what: str,
    required: set[str],
    optional: frozenset[str] | set[str] = frozenset(),
) -> None:
    missing = required - data.keys()
    unknown = data.keys() - required - optional
    if missing:
        raise RequestError(f"{what} is missing {sorted(missing)}")
    if unknown:
        raise RequestError(f"{what} has unknown fields {sorted(unknown)}")


# Source kinds the engine can read. Standard library only, so this cannot import
# models.SourceKind; tests/unit/test_dataplane_requests.py keeps it equal to
# models.READABLE_SOURCE_KINDS.
READABLE_KINDS: frozenset[str] = frozenset({"csv", "parquet"})


def _kind(data: dict[str, Any]) -> str:
    kind = _str(data, "kind")
    if kind not in READABLE_KINDS:
        raise RequestError(f"kind must be one of {sorted(READABLE_KINDS)}")
    return kind


def _str(data: dict[str, Any], key: str) -> str:
    value = data[key]
    if not isinstance(value, str):
        raise RequestError(f"{key} must be a string")
    return value


def _int(data: dict[str, Any], key: str) -> int:
    value = data[key]
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise RequestError(f"{key} must be an integer")


def _float(data: dict[str, Any], key: str) -> float:
    value = data[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise RequestError(f"{key} must be a number")
    return float(value)


def _bool(data: dict[str, Any], key: str, default: bool = False) -> bool:
    value = data.get(key, default)
    if not isinstance(value, bool):
        raise RequestError(f"{key} must be a boolean")
    return value


def _optional_int(data: dict[str, Any], key: str) -> int | None:
    return None if data.get(key) is None else _int(data, key)


def _optional_str(data: dict[str, Any], key: str) -> str | None:
    return None if data.get(key) is None else _str(data, key)


def _count(data: dict[str, Any], key: str) -> int:
    value = _int(data, key)
    if value < 0:
        raise RequestError(f"{key} must not be negative")
    return value


def _list(data: dict[str, Any], key: str) -> list[Any]:
    value = data[key]
    if not isinstance(value, list):
        raise RequestError(f"{key} must be a list")
    return value


def _str_list(data: dict[str, Any], key: str) -> list[str]:
    value = _list(data, key)
    if not all(isinstance(item, str) for item in value):
        raise RequestError(f"{key} must be a list of strings")
    return value


def _absolute(data: dict[str, Any], key: str) -> str:
    value = _str(data, key)
    if not os.path.isabs(value):
        raise RequestError(f"{key} must be an absolute path")
    return value


# --- shared parts ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class EngineLimits:
    """DuckDB limits shared by every operation."""

    timeout_seconds: float
    memory_limit: str
    preview_bytes: int
    cell_chars: int
    threads: int | None = None
    temp_directory: str | None = None
    max_temp_bytes: int | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "timeout_seconds": self.timeout_seconds,
            "memory_limit": self.memory_limit,
            "preview_bytes": self.preview_bytes,
            "cell_chars": self.cell_chars,
            "threads": self.threads,
            "temp_directory": self.temp_directory,
            "max_temp_bytes": self.max_temp_bytes,
        }

    @classmethod
    def from_json(cls, value: Any) -> EngineLimits:
        data = _object(value, "limits")
        _keys(
            data,
            "limits",
            {"timeout_seconds", "memory_limit", "preview_bytes", "cell_chars"},
            {"threads", "temp_directory", "max_temp_bytes"},
        )
        return cls(
            timeout_seconds=_float(data, "timeout_seconds"),
            memory_limit=_str(data, "memory_limit"),
            preview_bytes=_int(data, "preview_bytes"),
            cell_chars=_int(data, "cell_chars"),
            threads=_optional_int(data, "threads"),
            temp_directory=_optional_str(data, "temp_directory"),
            max_temp_bytes=_optional_int(data, "max_temp_bytes"),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceView:
    """One registered source exposed to a query as a temporary view."""

    view: str
    kind: str
    path: str

    def to_json(self) -> dict[str, Any]:
        return {"view": self.view, "kind": self.kind, "path": self.path}

    @classmethod
    def from_json(cls, value: Any) -> SourceView:
        data = _object(value, "source")
        _keys(data, "source", {"view", "kind", "path"})
        return cls(view=_str(data, "view"), kind=_kind(data), path=_absolute(data, "path"))


# --- operations -----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class QueryRequest:
    """Materialize, preview, and optionally spill one validated, rewritten query."""

    op: ClassVar[str] = "query"
    limits: EngineLimits
    sources: tuple[SourceView, ...]
    sql: str
    result_table: str
    limit: int
    spill_cap: int
    spill_path: str
    spill_byte_ceiling: int
    require_complete: bool = False

    def read_paths(self) -> tuple[str, ...]:
        return tuple(source.path for source in self.sources)

    def write_dirs(self) -> tuple[str, ...]:
        # The per-execution archive directory that receives the spill.
        return (os.path.dirname(self.spill_path),)

    def with_limits(self, limits: EngineLimits) -> Self:
        return replace(self, limits=limits)

    def to_json(self) -> dict[str, Any]:
        return {
            "limits": self.limits.to_json(),
            "sources": [source.to_json() for source in self.sources],
            "sql": self.sql,
            "result_table": self.result_table,
            "limit": self.limit,
            "spill_cap": self.spill_cap,
            "spill_path": self.spill_path,
            "spill_byte_ceiling": self.spill_byte_ceiling,
            "require_complete": self.require_complete,
        }

    @classmethod
    def from_json(cls, value: Any) -> QueryRequest:
        data = _object(value, "query request")
        _keys(
            data,
            "query request",
            {
                "limits",
                "sources",
                "sql",
                "result_table",
                "limit",
                "spill_cap",
                "spill_path",
                "spill_byte_ceiling",
            },
            {"require_complete"},
        )
        sources = data["sources"]
        if not isinstance(sources, list):
            raise RequestError("sources must be a list")
        return cls(
            limits=EngineLimits.from_json(data["limits"]),
            sources=tuple(SourceView.from_json(item) for item in sources),
            sql=_str(data, "sql"),
            result_table=_str(data, "result_table"),
            limit=_int(data, "limit"),
            spill_cap=_int(data, "spill_cap"),
            spill_path=_absolute(data, "spill_path"),
            spill_byte_ceiling=_int(data, "spill_byte_ceiling"),
            require_complete=_bool(data, "require_complete"),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ProfileRequest:
    """Schema, row/null/duplicate counts, and a bounded sample of one source."""

    op: ClassVar[str] = "profile"
    limits: EngineLimits
    path: str
    kind: str
    sample_limit: int
    max_profile_columns: int

    def read_paths(self) -> tuple[str, ...]:
        return (self.path,)

    def write_dirs(self) -> tuple[str, ...]:
        return ()

    def with_limits(self, limits: EngineLimits) -> Self:
        return replace(self, limits=limits)

    def to_json(self) -> dict[str, Any]:
        return {
            "limits": self.limits.to_json(),
            "path": self.path,
            "kind": self.kind,
            "sample_limit": self.sample_limit,
            "max_profile_columns": self.max_profile_columns,
        }

    @classmethod
    def from_json(cls, value: Any) -> ProfileRequest:
        data = _object(value, "profile request")
        _keys(
            data,
            "profile request",
            {"limits", "path", "kind", "sample_limit", "max_profile_columns"},
        )
        return cls(
            limits=EngineLimits.from_json(data["limits"]),
            path=_absolute(data, "path"),
            kind=_kind(data),
            sample_limit=_int(data, "sample_limit"),
            max_profile_columns=_int(data, "max_profile_columns"),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class TableStatsRequest:
    """Counts used by the duplicate and missingness validators."""

    op: ClassVar[str] = "table_stats"
    limits: EngineLimits
    path: str
    kind: str
    null_counts: bool = False
    distinct: bool = False
    duplicate_keys: tuple[str, ...] = field(default=())

    def read_paths(self) -> tuple[str, ...]:
        return (self.path,)

    def write_dirs(self) -> tuple[str, ...]:
        return ()

    def with_limits(self, limits: EngineLimits) -> Self:
        return replace(self, limits=limits)

    def to_json(self) -> dict[str, Any]:
        return {
            "limits": self.limits.to_json(),
            "path": self.path,
            "kind": self.kind,
            "null_counts": self.null_counts,
            "distinct": self.distinct,
            "duplicate_keys": list(self.duplicate_keys),
        }

    @classmethod
    def from_json(cls, value: Any) -> TableStatsRequest:
        data = _object(value, "table_stats request")
        _keys(
            data,
            "table_stats request",
            {"limits", "path", "kind"},
            {"null_counts", "distinct", "duplicate_keys"},
        )
        keys = data.get("duplicate_keys", [])
        if not isinstance(keys, list) or not all(isinstance(key, str) for key in keys):
            raise RequestError("duplicate_keys must be a list of strings")
        return cls(
            limits=EngineLimits.from_json(data["limits"]),
            path=_absolute(data, "path"),
            kind=_kind(data),
            null_counts=_bool(data, "null_counts"),
            distinct=_bool(data, "distinct"),
            duplicate_keys=tuple(keys),
        )


# --- envelope (R6) ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class OsLimits:
    """POSIX resource limits the worker applies to itself before DuckDB is imported."""

    address_space_bytes: int
    cpu_seconds: int
    max_file_bytes: int
    max_open_files: int

    def to_json(self) -> dict[str, Any]:
        return {
            "address_space_bytes": self.address_space_bytes,
            "cpu_seconds": self.cpu_seconds,
            "max_file_bytes": self.max_file_bytes,
            "max_open_files": self.max_open_files,
        }

    @classmethod
    def from_json(cls, value: Any) -> OsLimits:
        data = _object(value, "os_limits")
        _keys(
            data,
            "os_limits",
            {"address_space_bytes", "cpu_seconds", "max_file_bytes", "max_open_files"},
        )
        limits = {key: _count(data, key) for key in data}
        if 0 in limits.values():
            raise RequestError("os_limits must all be positive")
        return cls(**limits)


@dataclass(frozen=True, slots=True, kw_only=True)
class ParentBinding:
    """The server process the worker must not outlive."""

    pid: int
    pdeathsig: bool

    def to_json(self) -> dict[str, Any]:
        return {"pid": self.pid, "pdeathsig": self.pdeathsig}

    @classmethod
    def from_json(cls, value: Any) -> ParentBinding:
        data = _object(value, "parent")
        _keys(data, "parent", {"pid", "pdeathsig"})
        pid = _int(data, "pid")
        if pid <= 0:
            raise RequestError("parent pid must be positive")
        if not isinstance(data["pdeathsig"], bool):
            raise RequestError("pdeathsig must be a boolean")
        return cls(pid=pid, pdeathsig=data["pdeathsig"])


@dataclass(frozen=True, slots=True, kw_only=True)
class Envelope:
    """Everything on the worker's stdin.

    The payload and the sandbox policy stay JSON here: the worker decodes the policy
    (``sandbox.SandboxPolicy.from_json``) before confining itself, and the payload
    (:func:`decode_request`) after.
    """

    op: str
    payload: dict[str, Any]
    os_limits: OsLimits
    sandbox: dict[str, Any]
    parent: ParentBinding

    def to_json(self) -> dict[str, Any]:
        return {
            "op": self.op,
            "payload": self.payload,
            "os_limits": self.os_limits.to_json(),
            "sandbox": self.sandbox,
            "parent": self.parent.to_json(),
        }

    @classmethod
    def from_json(cls, value: Any) -> Envelope:
        data = _object(value, "request")
        _keys(data, "request", {"op", "payload", "os_limits", "sandbox", "parent"})
        return cls(
            op=_str(data, "op"),
            payload=_object(data["payload"], "payload"),
            os_limits=OsLimits.from_json(data["os_limits"]),
            sandbox=_object(data["sandbox"], "sandbox"),
            parent=ParentBinding.from_json(data["parent"]),
        )


# --- results (R5) ----------------------------------------------------------------------------
# Decoded by the client against the request that produced them, so every field the request
# asked for must be present. A malformed result becomes a DataPlaneError inside the caller's
# failure path instead of a KeyError outside it.


@dataclass(frozen=True, slots=True, kw_only=True)
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]
    materialized: int
    truncated: bool
    spill_capped: bool
    spilled: bool

    @classmethod
    def from_json(cls, value: Any) -> QueryResult:
        data = _object(value, "query result")
        _keys(
            data,
            "query result",
            {"columns", "rows", "materialized", "truncated", "spill_capped", "spilled"},
        )
        rows = _list(data, "rows")
        if not all(isinstance(row, list) for row in rows):
            raise RequestError("rows must be a list of lists")
        result = cls(
            columns=_str_list(data, "columns"),
            rows=rows,
            materialized=_count(data, "materialized"),
            truncated=_bool(data, "truncated"),
            spill_capped=_bool(data, "spill_capped"),
            spilled=_bool(data, "spilled"),
        )
        # Relied on by clients: an incomplete result always has a truncated preview.
        if result.spill_capped and not result.truncated:
            raise RequestError("a spill-capped result must have a truncated preview")
        return result


_PROFILE_FIELDS = {
    "schema",
    "row_count",
    "null_counts",
    "duplicate_row_count",
    "sample",
    "sample_truncated",
    "profile_truncated",
}


@dataclass(frozen=True, slots=True, kw_only=True)
class ProfileResult:
    schema: list[dict[str, Any]]
    # Stored on the source as is, so it stays JSON; its fields are checked here.
    profile: dict[str, Any]

    @classmethod
    def from_json(cls, value: Any) -> ProfileResult:
        data = _object(value, "profile result")
        _keys(data, "profile result", {"schema", "profile"})
        schema = _list(data, "schema")
        if not all(isinstance(column, dict) for column in schema):
            raise RequestError("schema must be a list of objects")
        profile = _object(data["profile"], "profile")
        _keys(profile, "profile", _PROFILE_FIELDS)
        _list(profile, "schema")
        _list(profile, "sample")
        _object(profile["null_counts"], "null_counts")
        for key in ("row_count", "duplicate_row_count"):
            _count(profile, key)
        for key in ("sample_truncated", "profile_truncated"):
            _bool(profile, key)
        return cls(schema=schema, profile=profile)


@dataclass(frozen=True, slots=True, kw_only=True)
class TableStats:
    columns: list[str]
    total: int
    null_counts: dict[str, int] | None = None
    distinct: int | None = None
    duplicate_key_rows: int | None = None
    unknown_keys: tuple[str, ...] = ()

    @classmethod
    def from_json(cls, value: Any, request: TableStatsRequest) -> TableStats:
        data = _object(value, "table_stats result")
        required = {"columns", "total"}
        if request.null_counts:
            required.add("null_counts")
        if request.distinct:
            required.add("distinct")
        _keys(
            data,
            "table_stats result",
            required,
            {"null_counts", "distinct", "duplicate_key_rows", "unknown_keys"},
        )
        columns = _str_list(data, "columns")
        null_counts = None
        if "null_counts" in data:
            counts = _object(data["null_counts"], "null_counts")
            if set(counts) != set(columns):
                raise RequestError("null_counts must cover exactly the columns")
            null_counts = {column: _count(counts, column) for column in columns}
        unknown = tuple(_str_list(data, "unknown_keys")) if "unknown_keys" in data else ()
        if request.duplicate_keys and not unknown and "duplicate_key_rows" not in data:
            raise RequestError("table_stats result is missing duplicate_key_rows")
        return cls(
            columns=columns,
            total=_count(data, "total"),
            null_counts=null_counts,
            distinct=_count(data, "distinct") if "distinct" in data else None,
            duplicate_key_rows=(
                _count(data, "duplicate_key_rows") if "duplicate_key_rows" in data else None
            ),
            unknown_keys=unknown,
        )


WorkerRequest = QueryRequest | ProfileRequest | TableStatsRequest

REQUEST_TYPES: dict[str, type[QueryRequest] | type[ProfileRequest] | type[TableStatsRequest]] = {
    QueryRequest.op: QueryRequest,
    ProfileRequest.op: ProfileRequest,
    TableStatsRequest.op: TableStatsRequest,
}


def decode_request(op: Any, payload: Any) -> WorkerRequest:
    """Validate a decoded JSON payload into the typed request for ``op``."""

    if not isinstance(op, str) or op not in REQUEST_TYPES:
        raise RequestError(f"unknown operation: {op!r}")
    return REQUEST_TYPES[op].from_json(payload)

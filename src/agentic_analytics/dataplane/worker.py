"""Isolated data-plane worker: ``python -I -m agentic_analytics.dataplane.worker``.

Reads one JSON request from stdin, applies OS resource limits, runs a single DuckDB operation,
writes one JSON response to stdout, and exits. Any crash, OOM kill, or hang is contained to
this process; the MCP server observes it as a failed operation and keeps running.

Limits applied on POSIX before any data is read:

* ``RLIMIT_AS``: address space, so DuckDB fails allocation with ``OutOfMemoryException``
  rather than exhausting host memory.
* ``RLIMIT_CPU``: CPU seconds across all threads.
* ``RLIMIT_FSIZE``: largest file the worker may write (spill and DuckDB temp files).
  ``SIGXFSZ`` is ignored so an oversized write fails with ``EFBIG`` instead of killing the
  process silently.
* ``RLIMIT_NOFILE``: open file descriptors.
* ``RLIMIT_CORE``: no core dumps of potentially sensitive data.

After the limits, and still before DuckDB is imported, the worker binds its lifetime to the
server and confines itself (Landlock on Linux); see :mod:`agentic_analytics.dataplane.sandbox`.
"""

from __future__ import annotations

import errno
import json
import signal
import sys
from typing import Any

from . import requests as wire
from . import sandbox

_MAX_REQUEST_BYTES = 16 * 1024 * 1024
_MAX_MESSAGE_CHARS = 2000


def _apply_limits(limits: wire.OsLimits) -> None:
    try:
        import resource
    except ImportError:  # pragma: no cover - non-POSIX hosts
        return

    def setlimit(kind: int, value: int) -> None:
        _, hard = resource.getrlimit(kind)
        target = value if hard == resource.RLIM_INFINITY else min(value, hard)
        resource.setrlimit(kind, (target, target))

    setlimit(resource.RLIMIT_AS, limits.address_space_bytes)
    setlimit(resource.RLIMIT_CPU, limits.cpu_seconds)
    setlimit(resource.RLIMIT_FSIZE, limits.max_file_bytes)
    setlimit(resource.RLIMIT_NOFILE, limits.max_open_files)
    setlimit(resource.RLIMIT_CORE, 0)
    if hasattr(signal, "SIGXFSZ"):
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)


def _classify(exc: BaseException) -> str:
    try:
        return _classify_duckdb(exc)
    except Exception:  # e.g. the failure was DuckDB failing to import under the memory limit
        return "out_of_memory" if isinstance(exc, MemoryError) else "internal"


def _classify_duckdb(exc: BaseException) -> str:
    import duckdb

    from .engine import OutputWriteError, SpillLimitError

    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, SpillLimitError):
        return "spill_limit"
    # Output and temp-space failures are checked before the generic IO and memory mappings:
    # they are resource limits on what the worker writes, never an unreadable source.
    if isinstance(exc, OutputWriteError) or _write_side_failure(exc):
        return "disk_limit"
    if isinstance(exc, (MemoryError, duckdb.OutOfMemoryException)) or _thread_exhaustion(exc):
        return "out_of_memory"
    if isinstance(
        exc, (duckdb.InvalidInputException, duckdb.IOException, duckdb.ConversionException)
    ):
        return "source_read"
    if isinstance(exc, duckdb.Error):
        return "sql"
    return "internal"


_WRITE_FAILURE_MARKERS = (
    "file too large",  # EFBIG: RLIMIT_FSIZE or a filesystem file-size cap
    "no space left on device",  # ENOSPC
    "disk quota exceeded",  # EDQUOT
    "max_temp_directory_size",  # DuckDB's aggregate temp-spill budget
    "could not write file",  # any other DuckDB temp/output write failure
)


def _write_side_failure(exc: BaseException) -> bool:
    if isinstance(exc, OSError) and exc.errno in {errno.EFBIG, errno.ENOSPC, errno.EDQUOT}:
        return True
    message = str(exc).lower()
    return any(marker in message for marker in _WRITE_FAILURE_MARKERS)


def _thread_exhaustion(exc: BaseException) -> bool:
    return isinstance(exc, RuntimeError) and "can't start new thread" in str(exc)


# Categories whose underlying message may name server-internal paths (scratch, state, or
# archive directories). The client receives a fixed description instead.
_FIXED_MESSAGES = {
    "disk_limit": (
        "data-plane worker ran out of allowed disk space (data_plane_max_temp_bytes for "
        "temporary spill, data_plane_max_file_bytes per file, or a full disk); the operation "
        "needed more temporary or output space than allowed"
    ),
    "invalid_request": "data-plane worker rejected a malformed request",
    "sandbox_unavailable": (
        "data-plane worker could not confine itself (it needs Linux Landlock and seccomp, a "
        "supported CPU architecture, authorized sources that are still regular files, and no "
        "runtime read location that covers a workspace or the server state directory). Set "
        "AGENTIC_ANALYTICS_DATA_PLANE_SANDBOX=off to run without confinement"
    ),
}


def _respond(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, default=str))
    sys.stdout.flush()


def _reject(exc: Exception) -> int:
    """Answer a malformed request with fixed text; the detail goes to stderr only."""

    sys.stderr.write(f"invalid_request: {exc}\n"[:_MAX_MESSAGE_CHARS])
    sys.stderr.flush()
    _respond(
        {
            "error": {
                "category": "invalid_request",
                "type": type(exc).__name__,
                "message": _FIXED_MESSAGES["invalid_request"],
            }
        }
    )
    return 2


def main() -> int:
    raw = sys.stdin.buffer.read(_MAX_REQUEST_BYTES + 1)
    if len(raw) > _MAX_REQUEST_BYTES:
        _respond({"error": {"category": "internal", "type": "RequestTooLarge", "message": ""}})
        return 2
    try:
        # The whole envelope is decoded strictly before anything is applied (R6): a missing or
        # renamed field is refused, never read as "no limit" or "default sandbox".
        envelope = wire.Envelope.from_json(json.loads(raw))
        policy = sandbox.SandboxPolicy.from_json(envelope.sandbox)
    except ValueError as exc:  # also json.JSONDecodeError and wire.RequestError
        return _reject(exc)
    # Limits first, before DuckDB is imported or any source byte is read.
    _apply_limits(envelope.os_limits)
    parent_pid = envelope.parent.pid
    death_signal_armed = sandbox.bind_to_parent(parent_pid, pdeathsig=envelope.parent.pdeathsig)
    try:
        # Privilege isolation next, still single-threaded and before DuckDB is imported.
        sandbox.enter(policy)
    except (sandbox.SandboxUnavailable, OSError) as exc:
        # The detail can name server paths, so the response carries fixed text; the detail goes
        # to stderr (drained, not returned) for anyone running the worker by hand.
        sys.stderr.write(f"sandbox_unavailable: {exc}\n"[:_MAX_MESSAGE_CHARS])
        sys.stderr.flush()
        _respond(
            {
                "error": {
                    "category": "sandbox_unavailable",
                    "type": type(exc).__name__,
                    "message": _FIXED_MESSAGES["sandbox_unavailable"],
                }
            }
        )
        return 1
    if not death_signal_armed:
        sandbox.start_parent_watchdog(parent_pid)
    try:
        # Validated before dispatch (C10): a malformed request never reaches DuckDB.
        decoded = wire.decode_request(envelope.op, envelope.payload)
    except wire.RequestError as exc:
        return _reject(exc)
    try:
        from .engine import OPERATIONS

        result = OPERATIONS[decoded.op](decoded)
    except BaseException as exc:
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        category = _classify(exc)
        _respond(
            {
                "error": {
                    "category": category,
                    "type": type(exc).__name__,
                    "message": _FIXED_MESSAGES.get(category, str(exc)[:_MAX_MESSAGE_CHARS]),
                }
            }
        )
        return 1
    _respond({"result": result})
    return 0


if __name__ == "__main__":
    sys.exit(main())

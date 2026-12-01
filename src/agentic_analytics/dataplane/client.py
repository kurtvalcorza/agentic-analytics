"""Server-side client for the isolated DuckDB data-plane worker (SEC-02).

Every DuckDB operation runs in a fresh, short-lived worker process. The server only sends
already-authorized absolute paths and validated, rewritten SQL, and only reads back a bounded
JSON response. A worker that crashes, exhausts its memory, hangs, or floods its output is killed
and reported as a failed operation; the MCP server process is never affected.

The worker runs as the server's OS user, but on Linux it confines itself with Landlock and a
seccomp filter before DuckDB is loaded: it can read only the runtime and the operation's
authorized source files, write only its private scratch directory and the operation's own
output directory, and open no socket, run no program, and start no child process. Code running
inside a compromised worker therefore cannot reach the workspace, server state, other sessions'
archives, the Docker socket, or the network. The worker also exits when the server does. See
``sandbox.py``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import IO, Any

from agentic_analytics import limits as default_limits
from agentic_analytics.layout import archive_dir, dataplane_scratch_dir
from agentic_analytics.procutil import drain_bounded, kill_group, kill_tree
from agentic_analytics.settings import Settings

from .requests import (
    EngineLimits,
    Envelope,
    OsLimits,
    ParentBinding,
    ProfileRequest,
    ProfileResult,
    QueryRequest,
    QueryResult,
    RequestError,
    TableStats,
    TableStatsRequest,
    WorkerRequest,
)
from .sandbox import SandboxPolicy

_log = logging.getLogger(__name__)

# Seconds allowed beyond an operation's own deadline before the worker is killed. Covers
# interpreter start-up and the worker's graceful in-process interrupt.
_KILL_GRACE_SECONDS = 10.0
_MAX_STDERR_BYTES = 64 * 1024
# Scratch directories older than this belong to workers whose server died mid-operation.
_STALE_SCRATCH_SECONDS = 24 * 3600


class DataPlaneError(RuntimeError):
    """A data-plane operation failed. ``category`` is stable; ``error_type`` is diagnostic.

    ``str(error)`` is the public message: safe to return to MCP clients and to store in
    execution records, because server paths are already redacted from it. ``detail`` holds the
    worker's raw text for server-side logs only; never return it to a client.

    Categories: ``timeout``, ``out_of_memory``, ``disk_limit``, ``spill_limit``,
    ``source_read``, ``sql``, ``crashed``, ``response_too_large``, ``sandbox_unavailable``,
    ``internal``.
    """

    def __init__(
        self, category: str, error_type: str, message: str, *, detail: str | None = None
    ) -> None:
        super().__init__(message or f"data-plane worker failed ({category})")
        self.category = category
        self.error_type = error_type
        self.detail = detail


_REDACTED_ROOT = "<path>"

# DuckDB's "LINE 1:" context quotes the rewritten SQL in a fixed-width window and marks a cut
# with "...", so a long path can appear only in part: a head ending in "..." or a tail after
# it. A path segment may hold a SQL-doubled quote ('') but not a lone quote or whitespace.
_SEGMENT = r"(?:[^\s'\"]|'')*"
_TRUNCATED_HEAD = re.compile(rf"(?<![\w>])(/{_SEGMENT})\.\.\.")
_TRUNCATED_TAIL = re.compile(rf"\.\.\.({_SEGMENT}/{_SEGMENT})")


def _absolute_strings(value: Any) -> list[str]:
    """Every absolute-path string anywhere in a request payload."""

    if isinstance(value, str):
        return [value] if os.path.isabs(value) else []
    if isinstance(value, dict):
        return [found for item in value.values() for found in _absolute_strings(item)]
    if isinstance(value, (list, tuple)):
        return [found for item in value for found in _absolute_strings(item)]
    return []


def redact_paths(message: str, files: list[str], roots: list[str]) -> str:
    """Replace server paths in ``message``: a file by its name, a root by ``<path>``.

    DuckDB quotes SQL literals with doubled single quotes, so each path is also matched in that
    form. Longer paths are replaced first, so a file is named before its directory is redacted.
    A path DuckDB cut short with "..." is redacted too, but only when the visible part is a
    head or tail of one of these paths, so ordinary text with an ellipsis is left alone.
    """

    replacements: dict[str, str] = {}
    for root in roots:
        replacements[root] = _REDACTED_ROOT
    for path in files:
        replacements[path] = Path(path).name or _REDACTED_ROOT
    for original, public in list(replacements.items()):
        replacements.setdefault(original.replace("'", "''"), public)
    originals = [
        o for o in sorted(replacements, key=len, reverse=True) if o not in {"", "/", os.sep}
    ]
    for original in originals:
        message = message.replace(original, replacements[original])

    def head(match: re.Match[str]) -> str:
        fragment = match.group(1)
        if len(fragment) > 1 and any(o.startswith(fragment) for o in originals):
            return _REDACTED_ROOT + "..."
        return match.group(0)

    def tail(match: re.Match[str]) -> str:
        fragment = match.group(1)
        for original in originals:
            if original.endswith(fragment):
                return "..." + replacements[original]
        return match.group(0)

    return _TRUNCATED_TAIL.sub(tail, _TRUNCATED_HEAD.sub(head, message))


def _write_request(stream: IO[bytes], request: bytes) -> None:
    with contextlib.suppress(OSError):  # BrokenPipeError once the worker exits or is killed
        stream.write(request)
    with contextlib.suppress(OSError):
        stream.close()


class DataPlaneClient:
    # Seconds allowed beyond an operation's own deadline before the worker is killed.
    kill_grace_seconds = _KILL_GRACE_SECONDS
    # Ask the kernel to kill the worker when the server exits (Linux PR_SET_PDEATHSIG). The
    # worker starts its portable parent-polling watchdog only when the death signal could not
    # be armed (macOS, a failed prctl, or this flag off); tests turn the flag off to
    # exercise the watchdog alone.
    parent_death_signal = True

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.work_root = dataplane_scratch_dir(settings.state_dir.resolve(strict=False))
        self._swept = False

    def limits(self, timeout_seconds: float) -> EngineLimits:
        """Engine limits shared by every operation."""

        return EngineLimits(
            timeout_seconds=timeout_seconds,
            memory_limit=self.settings.query_memory_limit,
            preview_bytes=self.settings.max_result_preview_bytes,
            cell_chars=self.settings.max_result_cell_chars,
            threads=self.settings.data_plane_threads,
            max_temp_bytes=self.settings.data_plane_max_temp_bytes,
        )

    def _os_limits(self, deadline_seconds: float) -> OsLimits:
        threads = self.settings.data_plane_threads
        return OsLimits(
            address_space_bytes=self.settings.data_plane_memory_bytes,
            # CPU seconds across every DuckDB thread plus the interpreter itself.
            cpu_seconds=math.ceil(deadline_seconds * (threads + 1)) + 5,
            max_file_bytes=self.settings.data_plane_max_file_bytes,
            max_open_files=default_limits.DATA_PLANE_MAX_OPEN_FILES,
        )

    def sandbox_policy(self, request: WorkerRequest, workdir: Path) -> SandboxPolicy:
        """Least-privilege filesystem policy for one operation.

        Built only from the request's declared paths (C10). Read: its authorized source files.
        Write: the private scratch directory plus the request's own output directories (for a
        query, the per-execution archive directory that receives the spill).
        """

        return SandboxPolicy(
            mode=self.settings.data_plane_sandbox,
            read_files=request.read_paths(),
            write_dirs=(str(workdir), *request.write_dirs()),
            protected_roots=self.protected_roots(),
        )

    def protected_roots(self) -> tuple[str, ...]:
        """Directories no sandbox grant may cover: workspaces, server state, and archives.

        The archive root and the data-plane scratch root live inside ``state_dir``.
        """

        settings = self.settings
        roots = [
            *settings.allowed_workspace_roots,
            settings.workspace_base_dir,
            settings.state_dir,
            archive_dir(settings.state_dir),
        ]
        return tuple(dict.fromkeys(os.path.realpath(root) for root in roots))

    def _redaction_roots(self, workdir: Path) -> list[str]:
        """Server directories never named in a public message, as given and as resolved."""

        settings = self.settings
        given = [
            *settings.allowed_workspace_roots,
            settings.workspace_base_dir,
            settings.state_dir,
            self.work_root,
            workdir,
        ]
        roots = [str(Path(root).expanduser().absolute()) for root in given]
        return list(dict.fromkeys([*roots, *self.protected_roots(), str(workdir.resolve())]))

    @staticmethod
    def worker_command() -> list[str]:
        # -I: ignore PYTHON* variables, user site-packages, and the working directory, so a
        # file in the workspace or scratch directory can never shadow a module.
        return [sys.executable, "-I", "-m", "agentic_analytics.dataplane.worker"]

    @staticmethod
    def _environment() -> dict[str, str]:
        # Never hand server secrets (API keys, tokens) to a process parsing untrusted files.
        env = {
            "PATH": os.defpath,
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            # glibc reserves a 64 MiB malloc arena per thread by default, which can exhaust the
            # worker's address-space limit with many DuckDB threads. Bound the arena count.
            "MALLOC_ARENA_MAX": "2",
        }
        # Coverage measurement settings only (no credentials), so test runs can measure the
        # worker the same way they measure the server.
        env.update({key: value for key, value in os.environ.items() if key.startswith("COVERAGE_")})
        return env

    def _run_worker(
        self, workdir: Path, request: bytes, deadline_seconds: float
    ) -> tuple[int | None, bytes, bool, bool]:
        """Run the worker; return (returncode, stdout, stdout_overflowed, timed_out).

        The worker is always reaped, even if setting up the pipes or threads fails. The process
        group is only signalled while it is known to exist (before the leader is reaped, or
        while a descendant still holds the pipes), so a recycled group id is never targeted.
        """

        # PR_SET_PDEATHSIG fires when the *thread* that forked the worker exits, not the whole
        # server process. This thread therefore must outlive the worker: it blocks in
        # proc.wait() below until the worker is reaped, and must keep doing so.
        proc = subprocess.Popen(
            self.worker_command(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=workdir,
            env=self._environment(),
            start_new_session=True,
        )
        reaped = False
        try:
            assert proc.stdin and proc.stdout and proc.stderr
            out: list[bytes] = []
            err: list[bytes] = []
            out_overflow = threading.Event()
            readers = [
                threading.Thread(
                    target=drain_bounded,
                    args=(
                        proc.stdout,
                        out,
                        self.settings.data_plane_max_response_bytes,
                        out_overflow,
                    ),
                ),
                threading.Thread(target=drain_bounded, args=(proc.stderr, err, _MAX_STDERR_BYTES)),
            ]
            # The request is written from its own thread, so a worker that never reads stdin
            # cannot block the server on a full pipe: the deadline below still applies, and
            # killing the worker closes the pipe, which releases the writer.
            writer = threading.Thread(target=_write_request, args=(proc.stdin, request))
            for thread in (*readers, writer):
                thread.start()
            timed_out = False
            try:
                proc.wait(timeout=deadline_seconds + self.kill_grace_seconds)
            except subprocess.TimeoutExpired:
                timed_out = True
                kill_tree(proc)  # leader not reaped yet: its group id is still ours
            proc.wait()
            reaped = True
            writer.join(timeout=5)
            for reader in readers:
                reader.join(timeout=5)
            if any(thread.is_alive() for thread in (*readers, writer)):
                # A descendant still holds the pipes, so the group still exists; kill it.
                kill_group(proc.pid)
                for thread in (*readers, writer):
                    thread.join(timeout=5)
            return proc.returncode, b"".join(out), out_overflow.is_set(), timed_out
        finally:
            if not reaped:
                kill_tree(proc)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=30)

    def _sweep_stale(self) -> None:
        """Remove scratch directories left by workers whose server died mid-operation.

        Only directories older than any possible operation are removed, so concurrent server
        processes sharing this state directory are never disturbed.
        """

        cutoff = time.time() - _STALE_SCRATCH_SECONDS
        with contextlib.suppress(OSError):
            for entry in self.work_root.iterdir():
                with contextlib.suppress(OSError):
                    if entry.is_dir() and entry.stat().st_mtime < cutoff:
                        shutil.rmtree(entry, ignore_errors=True)

    def call(self, request: WorkerRequest, *, deadline_seconds: float) -> dict[str, Any]:
        """Run one operation in a fresh worker and return its result or raise DataPlaneError."""

        op = request.op

        self.work_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not self._swept:
            self._sweep_stale()
            self._swept = True
        workdir = Path(tempfile.mkdtemp(prefix=f"{op}-", dir=self.work_root))
        # Collected before the scratch temp_directory is added: it sits under workdir, a root.
        request_files = _absolute_strings(request.to_json())
        try:
            request = request.with_limits(
                replace(request.limits, temp_directory=str(workdir / "duckdb"))
            )
            envelope = json.dumps(
                Envelope(
                    op=op,
                    payload=request.to_json(),
                    os_limits=self._os_limits(deadline_seconds),
                    sandbox=self.sandbox_policy(request, workdir).to_json(),
                    parent=ParentBinding(pid=os.getpid(), pdeathsig=self.parent_death_signal),
                ).to_json()
            ).encode("utf-8")
            returncode, out, out_overflow, timed_out = self._run_worker(
                workdir, envelope, deadline_seconds
            )
            if timed_out:
                raise DataPlaneError(
                    "timeout", "TimeoutError", "query exceeded the configured execution time limit"
                )
            if out_overflow:
                raise DataPlaneError(
                    "response_too_large",
                    "ResponseTooLarge",
                    "data-plane response exceeded the configured size limit",
                )
            try:
                response = json.loads(bytes(out)) if out else None
            except json.JSONDecodeError:
                response = None
            if not isinstance(response, dict):
                code = returncode
                how = (
                    f"signal {signal.Signals(-code).name}"
                    if code is not None and code < 0 and -code in signal.Signals._value2member_map_
                    else f"exit code {code}"
                )
                # A worker killed by its CPU or memory limit (or a native crash) lands here.
                raise DataPlaneError(
                    "crashed", "WorkerCrashed", f"data-plane worker terminated abnormally ({how})"
                )
            if "error" in response:
                error = response["error"]
                if not isinstance(error, dict):
                    raise DataPlaneError(
                        "internal", "MalformedResponse", "malformed worker response"
                    )
                category = str(error.get("category", "internal"))
                error_type = str(error.get("type", "Error"))
                raw = str(error.get("message", ""))
                # DuckDB errors can quote the rewritten SQL and so the absolute source path.
                public = redact_paths(raw, request_files, self._redaction_roots(workdir))
                _log.debug("data-plane %s failed (%s, %s): %s", op, category, error_type, raw)
                raise DataPlaneError(category, error_type, public, detail=raw)
            result = response.get("result")
            if not isinstance(result, dict):
                raise DataPlaneError("internal", "MalformedResponse", "malformed worker response")
            return result
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    # Typed operations (R5): each result is decoded strictly against its request, so a
    # malformed one fails as a DataPlaneError inside the caller's failure handling.

    def query(self, request: QueryRequest, *, deadline_seconds: float) -> QueryResult:
        raw = self.call(request, deadline_seconds=deadline_seconds)
        return _decode(request.op, raw, QueryResult.from_json)

    def profile(self, request: ProfileRequest, *, deadline_seconds: float) -> ProfileResult:
        raw = self.call(request, deadline_seconds=deadline_seconds)
        return _decode(request.op, raw, ProfileResult.from_json)

    def table_stats(self, request: TableStatsRequest, *, deadline_seconds: float) -> TableStats:
        raw = self.call(request, deadline_seconds=deadline_seconds)
        return _decode(request.op, raw, lambda value: TableStats.from_json(value, request))


def _decode[R](op: str, raw: dict[str, Any], decode: Callable[[Any], R]) -> R:
    try:
        return decode(raw)
    except RequestError as exc:
        _log.debug("data-plane %s returned a malformed result: %s", op, exc)
        raise DataPlaneError(
            "internal", "MalformedResponse", "malformed worker response", detail=str(exc)
        ) from exc

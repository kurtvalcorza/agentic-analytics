import csv
import io
import threading
from pathlib import Path
from typing import Any

import pytest

from agentic_analytics.execution_backends import docker as docker_module
from agentic_analytics.execution_backends.docker import DockerBackend, DockerExecutionError
from agentic_analytics.models import AnalysisSession


def _mounts(args: list[str]) -> list[list[str]]:
    return [next(csv.reader([args[i + 1]])) for i, value in enumerate(args) if value == "--mount"]


def _setup(tmp_path: Path) -> tuple[Path, Path, AnalysisSession]:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    script = tmp_path / "request.py"
    script.write_text("print('ready')", encoding="utf-8")
    return workspace, script, AnalysisSession(workspace_root=str(workspace))


@pytest.mark.parametrize(
    "relative_state", ["state", "custom/state,files", ".agentic-analytics/state"]
)
def test_masks_actual_nested_state_and_mounts_external_script(
    tmp_path: Path, relative_state: str
) -> None:
    workspace, script, session = _setup(tmp_path)
    state = workspace / relative_state
    state.mkdir(parents=True)
    backend = DockerBackend("test", protected_state_root=state)

    args = backend._run_args(session, "test", script)

    assert [
        "type=tmpfs",
        f"dst=/workspace/{relative_state}",
        "tmpfs-size=1048576",
        "tmpfs-mode=0555",
        "readonly",
    ] in _mounts(args)
    assert [
        "type=bind",
        f"src={script}",
        "dst=/run/agentic-analytics/request.py",
        "readonly",
    ] in _mounts(args)
    # The supervisor runs the request script and judges the outputs quota (SEC-01).
    assert args[-3] == "/run/agentic-analytics/supervisor.py"
    # The supervisor must stay PID 1 even when the daemon defaults to `"init": true`.
    assert "--init=false" in args
    assert ["type=bind", f"src={workspace}", "dst=/workspace", "readonly"] in _mounts(args)
    assert [
        "type=tmpfs",
        "dst=/workspace/outputs",
        f"tmpfs-size={256 * 1024 * 1024}",
        "tmpfs-mode=1777",
    ] in _mounts(args)


def test_state_outside_workspace_is_not_mounted(tmp_path: Path) -> None:
    _, script, session = _setup(tmp_path)
    state = tmp_path / "state"
    state.mkdir()
    args = DockerBackend("test", protected_state_root=state)._run_args(session, "test", script)
    # Only the run's outputs tmpfs; no state mask.
    tmpfs = [mount for mount in _mounts(args) if "type=tmpfs" in mount]
    assert [mount[1] for mount in tmpfs] == ["dst=/workspace/outputs"]


@pytest.mark.parametrize("is_nested", [False, True])
def test_rejects_workspace_inside_state(tmp_path: Path, is_nested: bool) -> None:
    workspace, script, session = _setup(tmp_path)
    state = tmp_path if is_nested else workspace
    with pytest.raises(DockerExecutionError, match="workspace must not be inside"):
        DockerBackend("test", protected_state_root=state)._run_args(session, "test", script)


def test_sources_and_existing_hardlinks_are_readonly(tmp_path: Path) -> None:
    workspace, script, session = _setup(tmp_path)
    source = workspace / "source,one.csv"
    source.write_text("x\n1\n", encoding="utf-8")
    alias = workspace / "alias.csv"
    alias.hardlink_to(source)
    args = DockerBackend("test")._run_args(session, "test", script, readonly_paths=(source,))

    for path in (source, alias):
        assert ["type=bind", f"src={path}", f"dst=/workspace/{path.name}", "readonly"] in _mounts(
            args
        )


def test_state_hardlink_outside_mask_is_rejected(tmp_path: Path) -> None:
    workspace, script, session = _setup(tmp_path)
    state = tmp_path / "state"
    state.mkdir()
    record = state / "record.json"
    record.write_text("{}", encoding="utf-8")
    (workspace / "exposed.json").hardlink_to(record)

    with pytest.raises(DockerExecutionError, match="hardlink to protected state"):
        DockerBackend("test", protected_state_root=state)._run_args(session, "test", script)


@pytest.mark.parametrize(
    "location",
    ["outside.csv", "workspace/state/source.csv", "workspace/.agentic-analytics/source.csv"],
)
def test_rejects_source_mounts_outside_workspace_or_overlapping_runtime(
    tmp_path: Path, location: str
) -> None:
    workspace, script, session = _setup(tmp_path)
    source = tmp_path / location
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("x\n1\n", encoding="utf-8")
    with pytest.raises(DockerExecutionError):
        DockerBackend("test", protected_state_root=workspace / "state")._run_args(
            session, "test", script, readonly_paths=(source,)
        )


def test_rejects_source_hardlink_to_script(tmp_path: Path) -> None:
    workspace, script, session = _setup(tmp_path)
    source = workspace / "source.csv"
    source.hardlink_to(script)
    with pytest.raises(DockerExecutionError, match="overlaps the execution script"):
        DockerBackend("test")._run_args(session, "test", script, readonly_paths=(source,))


def test_protected_ancestor_mounts_precede_leaf_mounts_without_duplicates(tmp_path: Path) -> None:
    workspace, script, session = _setup(tmp_path)
    state = workspace / "shared/nested/state"
    state.mkdir(parents=True)
    source = workspace / "shared/nested/input.csv"
    source.write_text("x\n1\n", encoding="utf-8")
    mounts = _mounts(
        DockerBackend("test", protected_state_root=state)._run_args(
            session, "test", script, readonly_paths=(source,)
        )
    )
    shared_mount = [
        "type=bind",
        f"src={workspace / 'shared'}",
        "dst=/workspace/shared",
        "readonly",
    ]
    nested_mount = [
        "type=bind",
        f"src={workspace / 'shared/nested'}",
        "dst=/workspace/shared/nested",
        "readonly",
    ]
    state_mount = [
        "type=tmpfs",
        "dst=/workspace/shared/nested/state",
        "tmpfs-size=1048576",
        "tmpfs-mode=0555",
        "readonly",
    ]
    source_mount = [
        "type=bind",
        f"src={source}",
        "dst=/workspace/shared/nested/input.csv",
        "readonly",
    ]
    assert mounts.count(shared_mount) == mounts.count(nested_mount) == 1
    assert mounts.index(shared_mount) < mounts.index(nested_mount) < mounts.index(state_mount)
    assert mounts.index(nested_mount) < mounts.index(source_mount)


@pytest.mark.parametrize("size", [0, 1023, 1024, 1025, 200000])
def test_drain_tracks_overflow_without_retaining_it(size: int) -> None:
    backend = DockerBackend("test", max_output_chars=1024)
    stream = io.StringIO("x" * size)
    buffer: list[str] = []
    truncated = threading.Event()

    backend._drain(stream, buffer, truncated)

    assert "".join(buffer) == "x" * min(size, 1024)
    assert truncated.is_set() is (size > 1024)
    assert stream.closed


class _Clock:
    """A fake monotonic clock: sleeping and slow execs advance it, nothing really waits."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.now += seconds


class _Running:
    def poll(self) -> None:
        return None


def _polling_backend(
    clock: _Clock, exec_seconds: float, *, found_at: float | None = None
) -> tuple[DockerBackend, list[tuple[float, float]]]:
    """A backend whose docker exec takes ``exec_seconds`` (or times out) and finds the verdict
    once the clock reaches ``found_at``. Records (remaining time, timeout given) per exec."""

    backend = DockerBackend("test")
    calls: list[tuple[float, float]] = []
    deadline = {"at": 0.0}

    def fake_exec(container: str, command: list[str], *, timeout: float = 30.0) -> int:
        calls.append((deadline["at"] - clock.now, timeout))
        if exec_seconds >= timeout:
            clock.now += timeout
            return -1
        clock.now += exec_seconds
        return 0 if found_at is not None and clock.now >= found_at else 1

    backend._exec = fake_exec  # type: ignore[method-assign]

    def start(seconds: float) -> None:
        deadline["at"] = clock.now + seconds

    backend._start_for_test = start  # type: ignore[attr-defined]
    return backend, calls


def _await(backend: DockerBackend, seconds: float) -> bool:
    backend._start_for_test(seconds)  # type: ignore[attr-defined]
    return backend._await_verdict(_Running(), "c", seconds)  # type: ignore[arg-type]


def test_verdict_polling_backs_off_to_a_bounded_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # R12: an hour-long run used to cost ~18,000 docker execs at a fixed 0.2 s interval.
    clock = _Clock()
    monkeypatch.setattr(docker_module.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(docker_module.time, "sleep", clock.sleep)
    backend, calls = _polling_backend(clock, exec_seconds=0.05)

    assert _await(backend, 3600.0) is True
    assert len(calls) < 2000
    assert clock.now <= 3600.0 + 1e-6


def test_verdict_found_early_is_noticed_quickly(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = _Clock()
    monkeypatch.setattr(docker_module.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(docker_module.time, "sleep", clock.sleep)
    backend, _ = _polling_backend(clock, exec_seconds=0.05, found_at=1.0)

    assert _await(backend, 3600.0) is False
    assert clock.now < 2.0


def test_hung_exec_cannot_overrun_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    # R12: each exec had a fixed 30 s timeout, so the backstop could overrun by up to 30 s.
    clock = _Clock()
    monkeypatch.setattr(docker_module.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(docker_module.time, "sleep", clock.sleep)
    backend, calls = _polling_backend(clock, exec_seconds=1000.0)

    assert _await(backend, 10.0) is True
    assert calls
    assert all(timeout <= remaining + 1e-9 for remaining, timeout in calls)
    assert clock.now <= 10.0 + 1e-6


def test_exec_timeout_is_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[float] = []

    def fake_run(args: list[str], *, check: bool = False, timeout: float = 30) -> Any:
        seen.append(timeout)

        class Done:
            returncode = 0

        return Done()

    backend = DockerBackend("test")
    monkeypatch.setattr(backend, "_run", fake_run)
    backend._exec("c", ["true"], timeout=3600.0)
    backend._exec("c", ["true"], timeout=2.5)
    assert seen == [30.0, 2.5]

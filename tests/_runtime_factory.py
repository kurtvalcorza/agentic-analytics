"""The settings every test runtime starts from, kept in one place (T4).

Tests take the ``make_runtime`` fixture from ``conftest.py``; module-level helpers that only
have ``tmp_path`` call ``build_runtime`` directly. Both build the same runtime.
"""

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Protocol

from agentic_analytics.models import AnalysisSession, SessionMode
from agentic_analytics.runtime import Runtime
from agentic_analytics.settings import Settings

DOCKER_TEST_IMAGE = "agentic-analytics-exec:test"


def build_runtime(
    tmp_path: Path, workspace: Path | None = None, *, docker: bool = False, **overrides: Any
) -> Runtime:
    """A runtime whose state lives in ``tmp_path/state`` and which may read ``workspace``.

    ``workspace`` defaults to ``tmp_path/workspace``, created if missing. The backend is
    ``subprocess_dev`` unless ``docker`` is set, which selects the Docker backend and the test
    image. Every keyword in ``overrides`` is a ``Settings`` field and wins over these defaults.
    """

    if workspace is None:
        workspace = tmp_path / "workspace"
        workspace.mkdir(exist_ok=True)
    settings: dict[str, Any] = {
        "state_dir": tmp_path / "state",
        "allowed_workspace_roots": [workspace],
        "execution_backend": "subprocess_dev",
        "unsafe_dev": True,
    }
    if docker:
        settings.update(execution_backend="docker", docker_image=DOCKER_TEST_IMAGE)
    settings.update(overrides)
    return Runtime.create(Settings(**settings))


def add_session(
    runtime: Runtime,
    files: Mapping[str, str] | None = None,
    *,
    mode: SessionMode = SessionMode.STRICT,
    inspect: Iterable[str] = (),
    **metadata: Any,
) -> AnalysisSession:
    """Register a session on the runtime's (first) workspace, after writing ``files`` there.

    ``files`` maps a file name to its text. Each name in ``inspect`` is then inspected, so it
    is a registered source of the session. ``metadata`` becomes the session's metadata, and
    ``mode`` defaults to the model's own default, STRICT (R16).
    """

    workspace = runtime.settings.allowed_workspace_roots[0]
    for name, text in (files or {}).items():
        (workspace / name).write_text(text, encoding="utf-8")
    session = runtime.sessions.add(
        AnalysisSession(workspace_root=str(workspace), mode=mode, metadata=metadata)
    )
    for name in inspect:
        runtime.inspector.inspect(session, name)
    return session


class MakeRuntime(Protocol):
    """The ``make_runtime`` fixture: ``build_runtime`` with this test's ``tmp_path`` bound."""

    def __call__(
        self, workspace: Path | None = None, *, docker: bool = False, **overrides: Any
    ) -> Runtime: ...

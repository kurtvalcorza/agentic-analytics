"""The subprocess_dev backend needs a second, explicit opt-in (R-C).

The non-conformant development backend runs analysis code natively on the host with no
container isolation. Strict sessions already refuse it at execution time; this gate stops a
single stray ``AGENTIC_ANALYTICS_EXECUTION_BACKEND`` env var from selecting it at all.
"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from agentic_analytics.settings import Settings


def _base(tmp_path: Path) -> dict[str, object]:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    return {"state_dir": tmp_path / "state", "allowed_workspace_roots": [workspace]}


def test_subprocess_dev_without_unsafe_flag_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="AGENTIC_ANALYTICS_UNSAFE_DEV"):
        Settings(**_base(tmp_path), execution_backend="subprocess_dev")


def test_subprocess_dev_allowed_with_unsafe_flag(tmp_path: Path) -> None:
    settings = Settings(**_base(tmp_path), execution_backend="subprocess_dev", unsafe_dev=True)
    assert settings.execution_backend == "subprocess_dev"
    assert settings.unsafe_dev is True


def test_docker_backend_is_the_default_and_ignores_the_flag(tmp_path: Path) -> None:
    settings = Settings(**_base(tmp_path))
    assert settings.execution_backend == "docker"
    assert settings.unsafe_dev is False


def test_unsafe_flag_alone_does_not_change_the_docker_default(tmp_path: Path) -> None:
    # Setting the acknowledgement without selecting the dev backend must not switch backends.
    settings = Settings(**_base(tmp_path), unsafe_dev=True)
    assert settings.execution_backend == "docker"

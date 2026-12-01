"""U1, R7, R8: CI's tools are pinned once, where Dependabot updates them."""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "quality.yml"
# The sed expression CI uses to read the uv version from the exec image's FROM line.
UV_SED = r"s#^FROM ghcr\.io/astral-sh/uv:([^@ ]+)@sha256:.*#\1#p"
UV_FROM = re.compile(r"^FROM ghcr\.io/astral-sh/uv:([^@ ]+)@sha256:.*$", re.MULTILINE)


def _workflow() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def test_exec_image_pins_uv_once_by_tag_and_digest() -> None:
    dockerfile = (ROOT / "docker" / "Dockerfile.exec").read_text(encoding="utf-8")
    tags = UV_FROM.findall(dockerfile)
    assert len(tags) == 1
    assert re.fullmatch(r"\d+\.\d+\.\d+", tags[0])


def test_ci_reads_uv_from_the_exec_image() -> None:
    # Dependabot bumps the Dockerfile's FROM line only; CI must follow it, not a second pin.
    workflow = _workflow()
    setup_steps = workflow.count("uses: astral-sh/setup-uv@")
    assert setup_steps > 0
    assert workflow.count(UV_SED) == setup_steps
    assert workflow.count("version: ${{ steps.uv.outputs.version }}") == setup_steps
    assert "version-file" not in workflow
    assert not (ROOT / ".tool-versions").exists()


def test_trivy_is_pinned_in_a_dockerfile_dependabot_reads() -> None:
    workflow = _workflow()
    assert "aquasec/trivy" not in workflow
    assert "< docker/Dockerfile.trivy" in workflow
    trivy = (ROOT / "docker" / "Dockerfile.trivy").read_text(encoding="utf-8")
    froms = [line for line in trivy.splitlines() if line.startswith("FROM ")]
    assert len(froms) == 1
    assert re.fullmatch(r"FROM aquasec/trivy:\d+\.\d+\.\d+@sha256:[0-9a-f]{64}", froms[0])


def test_pip_audit_comes_from_the_lockfile() -> None:
    workflow = _workflow()
    assert "uvx" not in workflow
    assert "uv run --frozen --only-group audit pip-audit" in workflow
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    audit = pyproject["dependency-groups"]["audit"]
    assert [entry.split(">")[0] for entry in audit] == ["pip-audit"]

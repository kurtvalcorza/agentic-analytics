"""U1: CI and the exec image build with the same uv version."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _tool_versions_uv() -> str:
    for line in (ROOT / ".tool-versions").read_text(encoding="utf-8").splitlines():
        fields = line.split()
        if fields[:1] == ["uv"]:
            return fields[1]
    raise AssertionError(".tool-versions has no uv line")


def test_exec_image_uv_matches_ci_uv() -> None:
    # setup-uv reads .tool-versions; Dependabot bumps only the Dockerfile tag, so a bump that
    # leaves .tool-versions behind fails here instead of splitting the image from CI.
    dockerfile = (ROOT / "docker" / "Dockerfile.exec").read_text(encoding="utf-8")
    tags = re.findall(r"^FROM ghcr\.io/astral-sh/uv:([^@\s]+)@sha256:", dockerfile, re.MULTILINE)
    assert tags == [_tool_versions_uv()]


def test_ci_reads_uv_from_tool_versions() -> None:
    workflow = (ROOT / ".github" / "workflows" / "quality.yml").read_text(encoding="utf-8")
    setup_steps = workflow.count("uses: astral-sh/setup-uv@")
    assert setup_steps > 0
    assert workflow.count("version-file: .tool-versions") == setup_steps
    assert not re.search(r"^\s+version:", workflow, re.MULTILINE)

"""Builders for scenario directories in tests."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

SYNTHETIC = {"synthetic": True, "license": "CC0-1.0", "tool": "tests"}


def write_fixture(
    scenario_dir: Path, relative: str = "fixtures/points", provenance=None, files=None
) -> Path:
    root = scenario_dir / relative
    root.mkdir(parents=True, exist_ok=True)
    if provenance is not False:
        (root / "litmus.json").write_text(json.dumps(provenance or SYNTHETIC))
    for name, content in (files or {"part-0.json": "{}\n"}).items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            target.write_bytes(content)
        else:
            target.write_text(content)
    return root


def write_scenario(
    scenario_dir: Path, text: str, name: str = "scenario.litmus.yaml"
) -> Path:
    scenario_dir.mkdir(parents=True, exist_ok=True)
    path = scenario_dir / name
    path.write_text(textwrap.dedent(text).lstrip())
    return path

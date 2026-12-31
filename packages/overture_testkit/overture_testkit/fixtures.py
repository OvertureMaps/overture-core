"""Fixtures: provenance metadata, size limits and staging.

A fixture is a directory inside the scenario directory that holds a
``metadata.json`` file, plus data files and an optional completion marker:
``success``, as in an Overture bundle, or Spark's ``_SUCCESS``.
``metadata.json`` records where the data came from and under what licence:

- ``synthetic: true``, or ``synthetic: false`` with a ``source``;
- a ``license`` (an SPDX identifier such as ``CDLA-Permissive-2.0``);
- a ``creator`` or the ``tool`` that produced it.

A ``fixture:`` binding may point at the fixture directory itself or at a file
or directory inside it. A bundle-shaped fixture keeps its data under
``data/`` beside ``success``, and scenarios bind ``fixture:<fixture>/data``,
since Spark would read a ``success`` file next to the data files as data. The
whole fixture, without ``metadata.json``, is staged for each run, so Spark
never reads the metadata as data and jobs never modify the committed files.
"""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path

from overture_testkit.errors import FixtureError

METADATA_FILE = "metadata.json"
"""Name of a fixture's provenance file."""

DEFAULT_MAX_SCENARIO_BYTES = 5 * 1024 * 1024
"""Default limit on the total size of a scenario directory."""

_SKIPPED_DIRS = {"__pycache__"}


@dataclass(frozen=True)
class FixtureMetadata:
    """A fixture's validated provenance.

    Attributes:
        path: The ``metadata.json`` file.
        synthetic: Whether the data was generated rather than extracted.
        license: Licence of the data.
        source: Where extracted data came from.
        creator: Who made the fixture.
        tool: What made the fixture.
        extra: Any other fields, kept as written.
    """

    path: Path
    synthetic: bool
    license: str
    source: str | None = None
    creator: str | None = None
    tool: str | None = None
    extra: dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class Fixture:
    """A fixture directory and its metadata.

    Attributes:
        root: The fixture directory, holding ``metadata.json``.
        relative_root: ``root`` relative to the scenario directory, POSIX style.
        metadata: The validated metadata.
    """

    root: Path
    relative_root: str
    metadata: FixtureMetadata


def find_fixture_root(scenario_dir: Path, relative: str) -> Path:
    """Find the fixture directory that holds a bound path.

    Args:
        scenario_dir: The scenario directory.
        relative: The bound path, relative to ``scenario_dir``.

    Returns:
        The nearest directory, from the bound path up to ``scenario_dir``, that
        has a ``metadata.json``.

    Raises:
        FixtureError: If the path is missing or no such directory exists.
    """
    scenario_dir = scenario_dir.resolve()
    target = (scenario_dir / relative).resolve()
    if not target.exists():
        raise FixtureError(f"fixture {relative!r} does not exist in {scenario_dir}")
    if target != scenario_dir and scenario_dir not in target.parents:
        raise FixtureError(f"fixture {relative!r} is outside {scenario_dir}")
    candidate = target if target.is_dir() else target.parent
    while True:
        if (candidate / METADATA_FILE).is_file():
            return candidate
        if candidate == scenario_dir:
            break
        candidate = candidate.parent
    raise FixtureError(
        f"fixture {relative!r} has no {METADATA_FILE}: put one in the fixture "
        "directory recording its source or synthetic status, license, and "
        "creator or tool"
    )


def load_metadata(root: Path) -> FixtureMetadata:
    """Read and validate a fixture's ``metadata.json``.

    Args:
        root: The fixture directory.

    Returns:
        The validated metadata.

    Raises:
        FixtureError: If the file is unreadable or a required field is
            missing or invalid. The message names the file and field.
    """
    path = root / METADATA_FILE
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FixtureError(f"{path}: cannot read JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise FixtureError(f"{path}: must be a JSON object")

    def text(name: str) -> str | None:
        value = document.get(name)
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip():
            raise FixtureError(f"{path}: {name}: must be a non-empty string")
        return value

    synthetic = document.get("synthetic")
    if not isinstance(synthetic, bool):
        raise FixtureError(f"{path}: synthetic: is required and must be true or false")
    source = text("source")
    if not synthetic and source is None:
        raise FixtureError(
            f"{path}: source: is required when synthetic is false (record where "
            "the data came from)"
        )
    license_name = text("license")
    if license_name is None:
        raise FixtureError(f"{path}: license: is required")
    creator = text("creator")
    tool = text("tool")
    if creator is None and tool is None:
        raise FixtureError(f"{path}: creator or tool: one of them is required")
    known = {"synthetic", "source", "license", "creator", "tool"}
    return FixtureMetadata(
        path=path,
        synthetic=synthetic,
        license=license_name,
        source=source,
        creator=creator,
        tool=tool,
        extra={k: v for k, v in document.items() if k not in known},
    )


def resolve_fixtures(scenario_dir: Path, bound_paths: list[str]) -> dict[str, Fixture]:
    """Find and validate the fixtures behind a scenario's bindings.

    Args:
        scenario_dir: The scenario directory.
        bound_paths: ``fixture:`` paths, relative to ``scenario_dir``.

    Returns:
        The fixture holding each bound path, keyed by bound path.

    Raises:
        FixtureError: If a fixture is missing or its metadata is invalid.
    """
    scenario_dir = scenario_dir.resolve()
    by_root: dict[Path, Fixture] = {}
    resolved: dict[str, Fixture] = {}
    for relative in bound_paths:
        root = find_fixture_root(scenario_dir, relative)
        if root not in by_root:
            relative_root = root.relative_to(scenario_dir).as_posix()
            by_root[root] = Fixture(root, relative_root, load_metadata(root))
        resolved[relative] = by_root[root]
    return resolved


def directory_size(directory: Path) -> tuple[int, list[tuple[int, Path]]]:
    """Total size of the files in a directory tree.

    Hidden entries and ``__pycache__`` directories are skipped.

    Args:
        directory: The directory to measure.

    Returns:
        The total in bytes, and the five largest files as ``(bytes, path)``.
    """
    total = 0
    files: list[tuple[int, Path]] = []
    for current, dirs, names in os.walk(directory):
        dirs[:] = [d for d in dirs if not d.startswith(".") and d not in _SKIPPED_DIRS]
        for name in names:
            if name.startswith("."):
                continue
            path = Path(current) / name
            size = path.stat().st_size
            total += size
            files.append((size, path))
    files.sort(key=lambda item: (-item[0], str(item[1])))
    return total, files[:5]


def check_size(scenario_dir: Path, max_bytes: int) -> int:
    """Enforce the scenario directory size limit.

    Args:
        scenario_dir: The scenario directory.
        max_bytes: The limit in bytes.

    Returns:
        The directory's size in bytes.

    Raises:
        FixtureError: If the directory is larger than ``max_bytes``.
    """
    total, largest = directory_size(scenario_dir)
    if total > max_bytes:
        listing = ", ".join(
            f"{path.relative_to(scenario_dir)} ({_megabytes(size)})"
            for size, path in largest
        )
        raise FixtureError(
            f"scenario directory {scenario_dir} is {_megabytes(total)}, above the "
            f"{_megabytes(max_bytes)} limit (largest files: {listing}). Shrink the "
            "fixtures, or raise the limit with --max-bytes / litmus_max_bytes."
        )
    return total


def _megabytes(size: int) -> str:
    return f"{size / (1024 * 1024):.2f} MB"


def stage_fixture(root: Path, destination: Path) -> list[Path]:
    """Copy a fixture's data files, without ``metadata.json``.

    Args:
        root: The fixture directory.
        destination: Directory to create and copy into.

    Returns:
        The copied files.
    """
    destination.mkdir(parents=True, exist_ok=True)
    copied: list[Path] = []
    for current, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if d not in _SKIPPED_DIRS)
        relative_dir = Path(current).relative_to(root)
        for name in sorted(names):
            if relative_dir == Path(".") and name == METADATA_FILE:
                continue
            if name.startswith("."):
                continue
            target = destination / relative_dir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(current) / name, target)
            copied.append(target)
    return copied

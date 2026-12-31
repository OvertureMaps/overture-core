"""Fixtures: provenance, size limits and staging.

A fixture is a directory inside the scenario directory that holds a
``litmus.json`` provenance file plus whatever the job reads: data files, a
completion marker (``success``, as in an Overture bundle, or Spark's
``_SUCCESS``), and for a copy of a real bundle its own ``metadata.json`` and
``data/``. ``litmus.json`` records where the data came from and under what
licence:

- ``synthetic: true``, or ``synthetic: false`` with a ``source``;
- a ``license`` (an SPDX identifier such as ``CDLA-Permissive-2.0``);
- a ``creator`` or the ``tool`` that produced it.

A ``fixture:`` binding may point at the fixture directory itself or at a file
or directory inside it. Each run stages a copy of the whole fixture without
``litmus.json``; every other file, ``metadata.json`` included, is staged as
data, and jobs never modify the committed files. A bundle-shaped fixture is
bound as ``fixture:<fixture>`` for jobs that take a bundle, or
``fixture:<fixture>/data`` for jobs that read its data, since Spark would read
``success`` or ``metadata.json`` next to the data files as data.
"""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path

from overture_testkit.errors import FixtureError

PROVENANCE_FILE = "litmus.json"
"""Name of a fixture's provenance file; it is never staged."""

LEGACY_PROVENANCE_FILE = "metadata.json"
"""Where provenance used to live; now ordinary fixture data, such as a bundle's
own metadata."""

DEFAULT_MAX_SCENARIO_BYTES = 5 * 1024 * 1024
"""Default limit on the total size of a scenario directory."""

_SKIPPED_DIRS = {"__pycache__"}
_PROVENANCE_FIELDS = {"synthetic", "source", "license", "creator", "tool"}


@dataclass(frozen=True)
class FixtureProvenance:
    """A fixture's validated provenance.

    Attributes:
        path: The ``litmus.json`` file.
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
    """A fixture directory and its provenance.

    Attributes:
        root: The fixture directory, holding ``litmus.json``.
        relative_root: ``root`` relative to the scenario directory, POSIX style.
        provenance: The validated provenance.
    """

    root: Path
    relative_root: str
    provenance: FixtureProvenance


def _looks_like_provenance(path: Path) -> bool:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(document, dict) and bool(_PROVENANCE_FIELDS & set(document))


def find_fixture_root(scenario_dir: Path, relative: str) -> Path:
    """Find the fixture directory that holds a bound path.

    Args:
        scenario_dir: The scenario directory.
        relative: The bound path, relative to ``scenario_dir``.

    Returns:
        The nearest directory, from the bound path up to ``scenario_dir``, that
        has a ``litmus.json``.

    Raises:
        FixtureError: If the path is missing or no such directory exists. When
            there is a ``metadata.json`` on the way, the message explains how
            to migrate it to ``litmus.json``.
    """
    scenario_dir = scenario_dir.resolve()
    target = (scenario_dir / relative).resolve()
    if not target.exists():
        raise FixtureError(f"fixture {relative!r} does not exist in {scenario_dir}")
    if target != scenario_dir and scenario_dir not in target.parents:
        raise FixtureError(f"fixture {relative!r} is outside {scenario_dir}")
    candidate = target if target.is_dir() else target.parent
    legacy: Path | None = None
    while True:
        if (candidate / PROVENANCE_FILE).is_file():
            return candidate
        if legacy is None and (candidate / LEGACY_PROVENANCE_FILE).is_file():
            legacy = candidate / LEGACY_PROVENANCE_FILE
        if candidate == scenario_dir:
            break
        candidate = candidate.parent
    if legacy is not None and _looks_like_provenance(legacy):
        raise FixtureError(
            f"fixture {relative!r} has no {PROVENANCE_FILE}, but {legacy} holds "
            f"provenance: rename it to {PROVENANCE_FILE}. Fixture provenance now "
            f"lives in {PROVENANCE_FILE}, and {LEGACY_PROVENANCE_FILE} is staged as "
            "data, like a bundle's own metadata."
        )
    hint = (
        f". If {legacy} holds this fixture's provenance, rename it to "
        f"{PROVENANCE_FILE}; otherwise, like a bundle's own metadata, it stays "
        "and is staged as data"
        if legacy
        else ""
    )
    raise FixtureError(
        f"fixture {relative!r} has no {PROVENANCE_FILE}: put one in the fixture "
        "directory recording its source or synthetic status, license, and "
        f"creator or tool{hint}"
    )


def load_provenance(root: Path) -> FixtureProvenance:
    """Read and validate a fixture's ``litmus.json``.

    Args:
        root: The fixture directory.

    Returns:
        The validated provenance.

    Raises:
        FixtureError: If the file is unreadable or a required field is
            missing or invalid. The message names the file and field.
    """
    path = root / PROVENANCE_FILE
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
    return FixtureProvenance(
        path=path,
        synthetic=synthetic,
        license=license_name,
        source=source,
        creator=creator,
        tool=tool,
        extra={k: v for k, v in document.items() if k not in _PROVENANCE_FIELDS},
    )


def resolve_fixtures(scenario_dir: Path, bound_paths: list[str]) -> dict[str, Fixture]:
    """Find and validate the fixtures behind a scenario's bindings.

    Args:
        scenario_dir: The scenario directory.
        bound_paths: ``fixture:`` paths, relative to ``scenario_dir``.

    Returns:
        The fixture holding each bound path, keyed by bound path.

    Raises:
        FixtureError: If a fixture is missing or its provenance is invalid.
    """
    scenario_dir = scenario_dir.resolve()
    by_root: dict[Path, Fixture] = {}
    resolved: dict[str, Fixture] = {}
    for relative in bound_paths:
        root = find_fixture_root(scenario_dir, relative)
        if root not in by_root:
            relative_root = root.relative_to(scenario_dir).as_posix()
            by_root[root] = Fixture(root, relative_root, load_provenance(root))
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
    """Copy a fixture's files, without ``litmus.json``.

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
            if relative_dir == Path(".") and name == PROVENANCE_FILE:
                continue
            if name.startswith("."):
                continue
            target = destination / relative_dir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(current) / name, target)
            copied.append(target)
    return copied

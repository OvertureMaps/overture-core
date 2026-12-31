"""Goldens: canonical snapshots of expected outputs, and diffs against them.

Each expected output has two files in the scenario's goldens directory:

- ``<output>.jsonl``: one normalized row per line as canonical JSON, sorted by
  the key columns and then by the whole row;
- ``<output>.schema.json``: the output's columns, types and nullability.

An output with a sub-path, such as ``bundle/data``, keeps them in a
subdirectory: ``bundle/data.jsonl`` and ``bundle/data.schema.json``.

``compare_output`` reports schema differences and a row diff: with key
columns, rows are matched by key and changed rows list the leaf paths that
differ, such as ``sources[1].resource``, descending into struct fields, map
keys and array elements matched by position; without key columns, rows are
compared as a multiset.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from overture_testkit.errors import GoldenError
from overture_testkit.normalize import canonical_json, row_key, sort_rows

DEFAULT_SUMMARY_LIMIT = 10
"""Rows shown per category in a diff summary."""

PATHS_PER_ROW = 8
"""Changed leaf paths shown per row in a diff summary."""

_VALUE_CHARS = 160
_FIELD_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class _Absent:
    """A struct field, map key or array element that one side lacks."""

    def __repr__(self) -> str:
        return "<absent>"


ABSENT = _Absent()
"""Stands for a value missing on one side of a ``PathChange``."""


@dataclass(frozen=True)
class PathChange:
    """One differing leaf value within a changed row.

    Attributes:
        path: Column, then struct fields and map keys as ``.name`` (or
            ``["key"]`` when not an identifier) and array indexes as ``[i]``.
        golden: The golden value, or ``ABSENT``.
        actual: The actual value, or ``ABSENT``.
    """

    path: str
    golden: object
    actual: object

    def describe(self) -> str:
        """``path: golden -> actual``, with long values clipped."""
        return f"{self.path}: {_render(self.golden)} -> {_render(self.actual)}"

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form; an absent side is left out."""
        entry: dict[str, object] = {"path": self.path}
        if self.golden is not ABSENT:
            entry["golden"] = self.golden
        if self.actual is not ABSENT:
            entry["actual"] = self.actual
        return entry


def _render(value: object) -> str:
    return repr(ABSENT) if value is ABSENT else _clip(canonical_json(value))


def _child(path: str, key: str) -> str:
    if _FIELD_NAME.match(key):
        return f"{path}.{key}"
    return f"{path}[{json.dumps(key, ensure_ascii=False)}]"


def leaf_changes(golden: object, actual: object, path: str) -> list[PathChange]:
    """The leaf paths at which two normalized values differ.

    Mappings (structs and maps) are compared key by key and lists element by
    element, by position; anything else, or a mapping against a non-mapping,
    is a leaf.

    Args:
        golden: The golden value, or ``ABSENT``.
        actual: The actual value, or ``ABSENT``.
        path: The path of these values.

    Returns:
        The differing leaves, in key and index order.
    """
    if isinstance(golden, Mapping) and isinstance(actual, Mapping):
        changes: list[PathChange] = []
        for key in sorted({str(k) for k in golden} | {str(k) for k in actual}):
            changes.extend(
                leaf_changes(
                    golden.get(key, ABSENT), actual.get(key, ABSENT), _child(path, key)
                )
            )
        return changes
    if isinstance(golden, list) and isinstance(actual, list):
        changes = []
        for index in range(max(len(golden), len(actual))):
            changes.extend(
                leaf_changes(
                    golden[index] if index < len(golden) else ABSENT,
                    actual[index] if index < len(actual) else ABSENT,
                    f"{path}[{index}]",
                )
            )
        return changes
    if golden is ABSENT or actual is ABSENT:
        return [PathChange(path, golden, actual)]
    if canonical_json(golden) != canonical_json(actual):
        return [PathChange(path, golden, actual)]
    return []


def golden_paths(goldens_dir: Path, output: str) -> tuple[Path, Path]:
    """Return the rows and schema golden files of an output.

    ``bundle/data`` maps to ``bundle/data.jsonl`` and
    ``bundle/data.schema.json`` under ``goldens_dir``.
    """
    return goldens_dir / f"{output}.jsonl", goldens_dir / f"{output}.schema.json"


def render_rows(rows: Sequence[Mapping[str, object]]) -> str:
    """Render sorted, normalized rows as JSON Lines text."""
    return "".join(canonical_json(row) + "\n" for row in rows)


def render_schema(schema: Mapping[str, object]) -> str:
    """Render a schema snapshot as indented JSON text."""
    return json.dumps(schema, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def check_unique_keys(
    rows: Sequence[Mapping[str, object]], key: Sequence[str], what: str
) -> None:
    """Fail if two rows share key values.

    Args:
        rows: Normalized rows.
        key: Key columns; nothing is checked when empty.
        what: Description of the rows for the error message.

    Raises:
        GoldenError: If a key value repeats.
    """
    if not key:
        return
    counts = Counter(canonical_json(list(row_key(row, key))) for row in rows)
    duplicates = [value for value, count in counts.items() if count > 1]
    if duplicates:
        raise GoldenError(
            f"{what}: key columns {list(key)} are not unique; repeated values "
            f"include {', '.join(sorted(duplicates)[:3])}. Add columns to the key."
        )


def write_golden(
    goldens_dir: Path,
    output: str,
    schema: Mapping[str, object],
    rows: Sequence[Mapping[str, object]],
) -> bool:
    """Write an output's goldens.

    Args:
        goldens_dir: The goldens directory, created if needed.
        output: The output, ``name`` or ``name/sub/path``; a sub-path's
            goldens go in a subdirectory.
        schema: The schema snapshot.
        rows: Sorted, normalized rows.

    Returns:
        Whether either file's content changed.
    """
    rows_path, schema_path = golden_paths(goldens_dir, output)
    rows_path.parent.mkdir(parents=True, exist_ok=True)
    changed = False
    for path, text in (
        (rows_path, render_rows(rows)),
        (schema_path, render_schema(schema)),
    ):
        if not path.exists() or path.read_text(encoding="utf-8") != text:
            path.write_text(text, encoding="utf-8")
            changed = True
    return changed


def read_golden(
    goldens_dir: Path, output: str
) -> tuple[dict[str, object], list[dict[str, object]]]:
    """Read an output's goldens.

    Returns:
        The schema snapshot and the rows.

    Raises:
        GoldenError: If either file is missing or invalid.
    """
    rows_path, schema_path = golden_paths(goldens_dir, output)
    missing = [path for path in (rows_path, schema_path) if not path.is_file()]
    if missing:
        raise GoldenError(
            f"output {output!r}: no golden at {missing[0]}; run `litmus update` "
            "(or pytest --litmus-update) to create it, then review and commit it"
        )
    try:
        document: object = json.loads(schema_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise GoldenError(f"{schema_path}: invalid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise GoldenError(f"{schema_path}: must be a JSON object")
    schema: dict[str, object] = {str(name): value for name, value in document.items()}
    rows: list[dict[str, object]] = []
    # Split on "\n" only: str.splitlines() also breaks on U+0085, U+2028 and
    # U+2029, which canonical JSON leaves unescaped inside strings.
    lines = rows_path.read_text(encoding="utf-8").split("\n")
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            row: object = json.loads(line)
        except ValueError as exc:
            raise GoldenError(f"{rows_path}:{number}: invalid JSON: {exc}") from exc
        if not isinstance(row, dict):
            raise GoldenError(f"{rows_path}:{number}: must be a JSON object")
        rows.append({str(name): value for name, value in row.items()})
    return schema, rows


@dataclass(frozen=True)
class RowChange:
    """A row whose key matches a golden row but whose values differ.

    Attributes:
        key: Key column values.
        columns: Column name to ``(golden, actual)`` value.
    """

    key: dict[str, object]
    columns: dict[str, tuple[object, object]]

    @property
    def paths(self) -> list[PathChange]:
        """The differing leaf paths, column by column."""
        return [
            change
            for column, (old, new) in self.columns.items()
            for change in leaf_changes(old, new, column)
        ]


@dataclass
class GoldenDiff:
    """Differences between an output and its goldens.

    Attributes:
        output: The output name.
        expected_rows: Rows in the golden.
        actual_rows: Rows in the output.
        schema_changes: Readable schema differences.
        added: Rows in the output but not the golden.
        removed: Rows in the golden but not the output.
        changed: Keyed rows whose values differ.
    """

    output: str
    expected_rows: int
    actual_rows: int
    schema_changes: list[str] = field(default_factory=list)
    added: list[dict[str, object]] = field(default_factory=list)
    removed: list[dict[str, object]] = field(default_factory=list)
    changed: list[RowChange] = field(default_factory=list)

    @property
    def matches(self) -> bool:
        """Whether the output matches its goldens."""
        return not (self.schema_changes or self.added or self.removed or self.changed)

    def headline(self) -> str:
        """One-line description of the differences."""
        if self.matches:
            return f"output {self.output!r}: matches golden ({self.actual_rows} rows)"
        parts = []
        if self.schema_changes:
            parts.append(f"{len(self.schema_changes)} schema changes")
        parts.extend(
            f"{len(rows)} {label}"
            for rows, label in (
                (self.added, "added"),
                (self.removed, "removed"),
                (self.changed, "changed"),
            )
            if rows
        )
        return (
            f"output {self.output!r}: {', '.join(parts)} "
            f"(golden {self.expected_rows} rows, actual {self.actual_rows} rows)"
        )

    def summary(self, limit: int = DEFAULT_SUMMARY_LIMIT) -> str:
        """A readable diff, showing at most *limit* items per category."""
        lines = [self.headline()]
        lines.extend(f"  schema: {change}" for change in self.schema_changes[:limit])
        _more(lines, self.schema_changes, limit, "schema changes")
        lines.extend(f"  + {_clip(canonical_json(row))}" for row in self.added[:limit])
        _more(lines, self.added, limit, "added rows")
        lines.extend(
            f"  - {_clip(canonical_json(row))}" for row in self.removed[:limit]
        )
        _more(lines, self.removed, limit, "removed rows")
        for change in self.changed[:limit]:
            key = ", ".join(
                f"{k}={_clip(canonical_json(v))}" for k, v in change.key.items()
            )
            paths = change.paths
            values = "; ".join(path.describe() for path in paths[:PATHS_PER_ROW])
            if len(paths) > PATHS_PER_ROW:
                values += f"; ... and {len(paths) - PATHS_PER_ROW} more paths"
            lines.append(f"  ~ {key}: {values}")
        _more(lines, self.changed, limit, "changed rows")
        return "\n".join(lines)

    def to_dict(self, limit: int = 50) -> dict[str, object]:
        """A JSON-serializable report.

        Shows at most *limit* rows per category, and at most *limit* leaf
        paths per changed row; ``path_count`` has the full number.
        """
        return {
            "output": self.output,
            "matches": self.matches,
            "expected_rows": self.expected_rows,
            "actual_rows": self.actual_rows,
            "schema_changes": self.schema_changes,
            "added": self.added[:limit],
            "removed": self.removed[:limit],
            "changed": [
                {
                    "key": change.key,
                    "columns": {
                        column: {"golden": old, "actual": new}
                        for column, (old, new) in change.columns.items()
                    },
                    "paths": [path.to_dict() for path in change.paths[:limit]],
                    "path_count": len(change.paths),
                }
                for change in self.changed[:limit]
            ],
            "counts": {
                "added": len(self.added),
                "removed": len(self.removed),
                "changed": len(self.changed),
            },
        }


def _more(lines: list[str], items: Sequence[object], limit: int, label: str) -> None:
    if len(items) > limit:
        lines.append(f"  ... and {len(items) - limit} more {label}")


def _clip(text: str) -> str:
    if len(text) <= _VALUE_CHARS:
        return text
    return text[: _VALUE_CHARS - 3] + "..."


def diff_schema(
    expected: Mapping[str, object], actual: Mapping[str, object]
) -> list[str]:
    """Describe the differences between two schema snapshots."""

    def columns(schema: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
        items = schema.get("columns")
        return {
            str(column.get("name")): column
            for column in (items if isinstance(items, list) else [])
            if isinstance(column, Mapping)
        }

    old, new = columns(expected), columns(actual)
    changes: list[str] = []
    for name in sorted(set(old) | set(new)):
        if name not in new:
            changes.append(f"column {name!r} removed (was {old[name].get('type')})")
        elif name not in old:
            changes.append(f"column {name!r} added ({new[name].get('type')})")
        else:
            if old[name].get("type") != new[name].get("type"):
                changes.append(
                    f"column {name!r} type {old[name].get('type')} -> {new[name].get('type')}"
                )
            if old[name].get("nullable") != new[name].get("nullable"):
                changes.append(
                    f"column {name!r} nullable {old[name].get('nullable')} -> "
                    f"{new[name].get('nullable')}"
                )
    return changes


def compare_output(
    output: str,
    expected_schema: Mapping[str, object],
    expected_rows: Sequence[Mapping[str, object]],
    actual_schema: Mapping[str, object],
    actual_rows: Sequence[Mapping[str, object]],
    key: Sequence[str] = (),
) -> GoldenDiff:
    """Compare an output with its goldens.

    Args:
        output: The output name.
        expected_schema: The golden schema snapshot.
        expected_rows: The golden rows.
        actual_schema: The output's schema snapshot.
        actual_rows: The output's normalized rows.
        key: Key columns; without them rows are compared as a multiset.

    Returns:
        The differences, with rows in golden order.

    Raises:
        GoldenError: If key values repeat in either set of rows.
    """
    diff = GoldenDiff(
        output=output,
        expected_rows=len(expected_rows),
        actual_rows=len(actual_rows),
        schema_changes=diff_schema(expected_schema, actual_schema),
    )
    if key:
        check_unique_keys(expected_rows, key, f"golden for output {output!r}")
        check_unique_keys(actual_rows, key, f"output {output!r}")
        golden = {canonical_json(list(row_key(row, key))): row for row in expected_rows}
        actual = {canonical_json(list(row_key(row, key))): row for row in actual_rows}
        for identity, row in actual.items():
            if identity not in golden:
                diff.added.append(dict(row))
        for identity, old in golden.items():
            new = actual.get(identity)
            if new is None:
                diff.removed.append(dict(old))
                continue
            if canonical_json(old) == canonical_json(new):
                continue
            columns = {
                column: (old.get(column), new.get(column))
                for column in sorted(set(old) | set(new))
                if canonical_json(old.get(column)) != canonical_json(new.get(column))
            }
            diff.changed.append(
                RowChange(
                    key={column: old.get(column) for column in key}, columns=columns
                )
            )
    else:
        golden_counts = Counter(canonical_json(row) for row in expected_rows)
        actual_counts = Counter(canonical_json(row) for row in actual_rows)
        extra = actual_counts - golden_counts
        missing = golden_counts - actual_counts
        for row in actual_rows:
            line = canonical_json(row)
            if extra[line] > 0:
                extra[line] -= 1
                diff.added.append(dict(row))
        for row in expected_rows:
            line = canonical_json(row)
            if missing[line] > 0:
                missing[line] -= 1
                diff.removed.append(dict(row))
    diff.added = sort_rows(diff.added, key)
    return diff

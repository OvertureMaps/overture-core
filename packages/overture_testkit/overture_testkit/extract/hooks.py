"""Closure hooks: add the rows that selected rows depend on.

An area selection can cut relationships a stage relies on: a road segment in
the area references connectors that may lie outside it. A closure hook looks
at rows already in the fixture and asks for more rows by value, from the same
dataset or another one below the data root. Hooks run until no hook asks for
anything new; every row they add is recorded in ``litmus.json``.

A hook is a callable that takes a ``ClosureInput`` and returns
``ClosureRequest`` objects. Wrap it in a ``ClosureHook`` to name it and to
list columns it needs even when ``--columns`` leaves them out. Hooks are
named on the command line (``--closure``) as:

- a built-in name, such as ``transportation-connectors``;
- an entry point in the ``overture_testkit.closure_hooks`` group, which a
  package registers in its ``pyproject.toml``::

      [project.entry-points."overture_testkit.closure_hooks"]
      parent-divisions = "my_package.litmus_hooks:parent_divisions"

- or a ``module:attribute`` reference to a ``ClosureHook`` or a callable.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from typing import TYPE_CHECKING

from overture_testkit.errors import ExtractError

if TYPE_CHECKING:
    import pyarrow as pa

ENTRY_POINT_GROUP = "overture_testkit.closure_hooks"
"""Entry point group for closure hooks other packages provide."""


@dataclass(frozen=True)
class ClosureInput:
    """Rows a hook may depend on.

    Attributes:
        dataset: The rows' dataset, as a POSIX path below the data root (``""``
            for the data root itself), such as
            ``theme=transportation/type=segment``.
        uri: The dataset's full URI or local path.
        rows: The rows newly added to the fixture from that dataset.
    """

    dataset: str
    uri: str
    rows: pa.Table


@dataclass(frozen=True)
class ClosureRequest:
    """Rows a hook asks to add.

    Attributes:
        dataset: The dataset to read, as a POSIX path below the data root.
        column: The column to match.
        values: The values to match; strings, integers or booleans.
        reason: Why the rows are needed, recorded in ``litmus.json``.
    """

    dataset: str
    column: str
    values: tuple[object, ...]
    reason: str = ""


ClosureFunction = Callable[[ClosureInput], Iterable[ClosureRequest]]
"""The signature of a closure hook: requests for the rows some rows depend on."""


@dataclass(frozen=True)
class ClosureHook:
    """A named closure hook.

    Attributes:
        name: The name recorded in ``litmus.json``.
        expand: The hook itself, a ``ClosureFunction``. What it returns is
            checked when it runs, since hooks are often loaded by name.
        required_columns: Columns the hook reads; they are fetched even when
            ``--columns`` leaves them out of the fixture.
    """

    name: str
    expand: Callable[[ClosureInput], object]
    required_columns: tuple[str, ...] = field(default_factory=tuple)

    def __call__(self, closure_input: ClosureInput) -> list[ClosureRequest]:
        """Run the hook and validate what it returns.

        Args:
            closure_input: The rows the hook may depend on.

        Returns:
            The requests.

        Raises:
            ExtractError: If the hook returns something other than an
                iterable of ``ClosureRequest`` objects.
        """
        result = self.expand(closure_input)
        if not isinstance(result, Iterable):
            raise ExtractError(
                f"closure hook {self.name!r} returned {result!r}; expected an "
                "iterable of ClosureRequest objects"
            )
        requests: list[ClosureRequest] = []
        for request in result:
            if not isinstance(request, ClosureRequest):
                raise ExtractError(
                    f"closure hook {self.name!r} returned {request!r}; expected "
                    "ClosureRequest objects"
                )
            requests.append(request)
        return requests


def _connector_ids(rows: pa.Table) -> set[str]:
    ids: set[str] = set()
    if "connectors" in rows.column_names:
        for connectors in rows.column("connectors").to_pylist():
            for connector in connectors or []:
                if isinstance(connector, dict) and connector.get("connector_id"):
                    ids.add(str(connector["connector_id"]))
    if "connector_ids" in rows.column_names:
        for connector_ids in rows.column("connector_ids").to_pylist():
            ids.update(str(value) for value in connector_ids or [] if value)
    return ids


def transportation_connectors(closure_input: ClosureInput) -> list[ClosureRequest]:
    """Keep the connectors that selected segments reference.

    Applies to datasets with a ``type=segment`` path segment, and asks for
    rows of the sibling ``type=connector`` dataset whose ``id`` a segment
    references in ``connectors[].connector_id`` (or the older
    ``connector_ids``).

    Args:
        closure_input: Rows newly added to the fixture.

    Returns:
        One request for the referenced connectors, or none.
    """
    segments = closure_input.dataset.split("/") if closure_input.dataset else []
    if "type=segment" not in segments:
        return []
    ids = _connector_ids(closure_input.rows)
    if not ids:
        return []
    target = "/".join("type=connector" if s == "type=segment" else s for s in segments)
    return [
        ClosureRequest(
            dataset=target,
            column="id",
            values=tuple(sorted(ids)),
            reason="connectors referenced by selected segments",
        )
    ]


BUILTIN_HOOKS: dict[str, ClosureHook] = {
    "transportation-connectors": ClosureHook(
        "transportation-connectors",
        transportation_connectors,
        required_columns=("connectors", "connector_ids"),
    ),
}
"""Closure hooks that ship with the testkit, by name."""


def _as_hook(name: str, target: object) -> ClosureHook:
    if isinstance(target, ClosureHook):
        if target.name == name:
            return target
        return ClosureHook(name, target.expand, target.required_columns)
    if callable(target):
        return ClosureHook(name, target)
    raise ExtractError(f"closure hook {name!r} is not a ClosureHook or a callable")


def resolve_hook(name: str) -> ClosureHook:
    """Find a closure hook by name.

    Args:
        name: A built-in name, an entry point in ``overture_testkit.closure_hooks``,
            or a ``module:attribute`` reference.

    Returns:
        The hook.

    Raises:
        ExtractError: If no hook has that name or the reference cannot be
            imported.
    """
    if name in BUILTIN_HOOKS:
        return BUILTIN_HOOKS[name]
    for entry_point in entry_points(group=ENTRY_POINT_GROUP):
        if entry_point.name == name:
            try:
                return _as_hook(name, entry_point.load())
            except ImportError as exc:
                raise ExtractError(
                    f"closure hook {name!r}: cannot load entry point: {exc}"
                ) from exc
    module_name, sep, attribute = name.partition(":")
    if not sep or not module_name or not attribute:
        known = ", ".join(sorted(BUILTIN_HOOKS))
        raise ExtractError(
            f"closure hook {name!r} is unknown: use a built-in hook ({known}), an "
            f"entry point in {ENTRY_POINT_GROUP!r}, or a module:attribute reference"
        )
    try:
        target: object = importlib.import_module(module_name)
        for part in attribute.split("."):
            target = getattr(target, part)
    except (ImportError, AttributeError) as exc:
        raise ExtractError(f"closure hook {name!r}: cannot import it: {exc}") from exc
    return _as_hook(name, target)


def resolve_hooks(names: Sequence[str]) -> list[ClosureHook]:
    """Resolve hook names, rejecting duplicates.

    Args:
        names: Hook names, in the order they run.

    Returns:
        The hooks.

    Raises:
        ExtractError: For an unknown or repeated name.
    """
    if len(set(names)) != len(names):
        raise ExtractError(f"closure: hooks are named more than once: {list(names)}")
    return [resolve_hook(name) for name in names]

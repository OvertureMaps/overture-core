"""Registry of durable Iceberg tables and the resolver that names them.

``tables.toml`` holds one entry per logical table. ``table_ref`` turns a
logical name and a developer namespace into the catalog, database and table
identifiers, so no caller re-implements the namespacing rule.
"""

import re
import tomllib
from dataclasses import dataclass
from functools import cache
from importlib import resources
from string import Formatter
from typing import Literal, TypeGuard, get_args

from overture_core.iceberg.catalog import CatalogAlias

DevPrefix = Literal["table", "database", "none"]

_FIELDS = frozenset({"catalog", "database", "table", "dev_prefix"})
_IDENTIFIER = re.compile(r"\w+", re.ASCII)
_NAMESPACE = re.compile(r"[\w-]+", re.ASCII)


def _is_catalog(value: object) -> TypeGuard[CatalogAlias]:
    return value in get_args(CatalogAlias)


def _is_dev_prefix(value: object) -> TypeGuard[DevPrefix]:
    return value in get_args(DevPrefix)


@dataclass(frozen=True)
class TableSpec:
    """One registry entry. ``database`` and ``table`` may hold ``{placeholders}``."""

    name: str
    catalog: CatalogAlias
    database: str
    table: str
    dev_prefix: DevPrefix

    @property
    def placeholders(self) -> frozenset[str]:
        return frozenset(
            field
            for part in (self.database, self.table)
            for _, field, _, _ in Formatter().parse(part)
            if field
        )


@dataclass(frozen=True)
class TableRef:
    """A resolved table identifier."""

    catalog: CatalogAlias
    database: str
    table: str

    @property
    def qualified(self) -> str:
        """The three-part ``catalog.database.table`` identifier."""
        return f"{self.catalog}.{self.database}.{self.table}"

    @property
    def athena(self) -> str:
        """The ``database.table`` form Athena addresses within a catalog."""
        return f"{self.database}.{self.table}"


def _parse_entry(name: str, raw: object) -> TableSpec:
    if not isinstance(raw, dict):
        raise ValueError(f"{name!r}: expected a table, got {type(raw).__name__}")
    missing = sorted(_FIELDS - raw.keys())
    unknown = sorted(raw.keys() - _FIELDS)
    if missing or unknown:
        raise ValueError(f"{name!r}: missing keys {missing}, unknown keys {unknown}")
    catalog, database, table, dev_prefix = (
        raw["catalog"],
        raw["database"],
        raw["table"],
        raw["dev_prefix"],
    )
    if not isinstance(database, str) or not isinstance(table, str):
        raise ValueError(f"{name!r}: database and table must be strings")
    if not _is_catalog(catalog):
        raise ValueError(f"{name!r}: unknown catalog {catalog!r}")
    if not _is_dev_prefix(dev_prefix):
        raise ValueError(f"{name!r}: unknown dev_prefix {dev_prefix!r}")
    return TableSpec(name, catalog, database, table, dev_prefix)


def _parse_registry(text: str) -> dict[str, TableSpec]:
    tables = tomllib.loads(text).get("tables")
    if not isinstance(tables, dict):
        raise ValueError("tables.toml has no [tables] table")
    return {name: _parse_entry(name, raw) for name, raw in tables.items()}


@cache
def _registry() -> dict[str, TableSpec]:
    text = (resources.files("overture_core.iceberg") / "tables.toml").read_text(
        encoding="utf-8"
    )
    return _parse_registry(text)


def registered_table_names() -> tuple[str, ...]:
    """Names accepted by ``table_ref``."""
    return tuple(_registry())


def table_ref(name: str, namespace: str = "", **params: str) -> TableRef:
    """Resolve a registered table for a developer namespace.

    Hyphens in *namespace* become underscores, because Iceberg and Glue table
    names allow only letters, digits and underscores. ``jane-doe`` and
    ``jane_doe`` therefore resolve to the same table.

    Args:
        name: Logical table name from ``tables.toml``.
        namespace: Developer namespace, letters, digits, underscores and
            hyphens. Empty resolves the production table.
        **params: Values for the entry's ``{placeholders}``, such as ``theme``.

    Raises:
        ValueError: *name* is not registered, *params* do not match the
            entry's placeholders, *namespace* contains another character, or
            a param value is not made of letters, digits and underscores.
    """
    spec = _registry().get(name)
    if spec is None:
        raise ValueError(
            f"Unknown Iceberg table {name!r}; registered: {sorted(_registry())}"
        )
    if set(params) != spec.placeholders:
        raise ValueError(
            f"Iceberg table {name!r} takes {sorted(spec.placeholders)}, "
            f"got {sorted(params)}"
        )
    if namespace and not _NAMESPACE.fullmatch(namespace):
        raise ValueError(
            f"namespace {namespace!r} must contain only letters, digits, "
            "underscores and hyphens"
        )
    for label, value in params.items():
        if value and not _IDENTIFIER.fullmatch(value):
            raise ValueError(
                f"{label} {value!r} must contain only letters, digits and underscores"
            )
    namespace = namespace.replace("-", "_")

    database = spec.database.format(**params)
    table = spec.table.format(**params)
    if namespace and spec.dev_prefix == "table":
        table = f"{namespace}_{table}"
    elif namespace and spec.dev_prefix == "database":
        database = f"{namespace}_{database}"
    return TableRef(spec.catalog, database, table)

"""Registry of durable Iceberg tables and the resolver that names them.

``iceberg_tables.toml`` holds one entry per logical table. ``table_ref`` turns a
logical name and a developer namespace into the catalog, database and table
identifiers, so no caller re-implements the namespacing rule.
"""

import tomllib
from dataclasses import dataclass
from functools import cache
from importlib import resources
from string import Formatter
from typing import Literal, TypedDict, cast, get_args

from overture_core.iceberg import CatalogAlias

DevPrefix = Literal["table", "database", "none"]


class TableEntry(TypedDict):
    """The shape of one ``[tables.<name>]`` entry in ``iceberg_tables.toml``."""

    catalog: CatalogAlias
    database: str
    table: str
    dev_prefix: DevPrefix


class _Registry(TypedDict):
    tables: dict[str, TableEntry]


@dataclass(frozen=True)
class TableSpec:
    """One registry entry. ``database`` and ``table`` may hold ``{placeholders}``."""

    name: str
    catalog: CatalogAlias
    database: str
    table: str
    dev_prefix: DevPrefix

    def __post_init__(self):
        if self.catalog not in get_args(CatalogAlias):
            raise ValueError(f"{self.name!r}: unknown catalog {self.catalog!r}")
        if self.dev_prefix not in get_args(DevPrefix):
            raise ValueError(f"{self.name!r}: unknown dev_prefix {self.dev_prefix!r}")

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


@cache
def _registry() -> dict[str, TableSpec]:
    text = (resources.files("overture_core") / "iceberg_tables.toml").read_text(
        encoding="utf-8"
    )
    # The TOML is the source of truth; TableSpec re-validates each literal.
    data = cast(_Registry, tomllib.loads(text))
    return {
        name: TableSpec(
            name=name,
            catalog=entry["catalog"],
            database=entry["database"],
            table=entry["table"],
            dev_prefix=entry["dev_prefix"],
        )
        for name, entry in data["tables"].items()
    }


def registered_table_names() -> tuple[str, ...]:
    """Names accepted by ``table_ref``."""
    return tuple(_registry())


def table_ref(name: str, namespace: str = "", **params: str) -> TableRef:
    """Resolve a registered table for a developer namespace.

    Args:
        name: Logical table name from ``iceberg_tables.toml``.
        namespace: Developer namespace. Empty resolves the production table.
        **params: Values for the entry's ``{placeholders}``, such as ``theme``.

    Raises:
        ValueError: *name* is not registered, or *params* do not match the
            entry's placeholders.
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

    database = spec.database.format(**params)
    table = spec.table.format(**params)
    if namespace and spec.dev_prefix == "table":
        table = f"{namespace}_{table}"
    elif namespace and spec.dev_prefix == "database":
        database = f"{namespace}_{database}"
    return TableRef(spec.catalog, database, table)

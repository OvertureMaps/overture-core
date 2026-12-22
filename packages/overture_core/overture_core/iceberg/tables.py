"""Registry of durable Iceberg tables and the resolver that names them.

``tables.toml`` holds one entry per logical table. ``table_ref`` turns a
logical name and a developer namespace into the catalog, database and table
identifiers, so no caller re-implements the namespacing rule.
"""

import os
import re
import tomllib
from dataclasses import dataclass
from functools import cache
from importlib import resources
from string import Formatter
from typing import Literal, NotRequired, TypeGuard, TypedDict, get_args

from overture_core.iceberg.catalog import CatalogAlias

DevPrefix = Literal["table", "database", "none"]
FieldType = Literal[
    "string",
    "binary",
    "integer",
    "long",
    "boolean",
    "timestamp",
    "double",
    "array",
    "map",
    "struct",
]

_REQUIRED_FIELDS = frozenset({"catalog", "database", "table", "dev_prefix"})
_OPTIONAL_FIELDS = frozenset(
    {
        "fields",
        "partition_by",
        "properties",
    }
)
_ENTRY_FIELDS = _REQUIRED_FIELDS | _OPTIONAL_FIELDS
_IDENTIFIER = re.compile(r"\w+", re.ASCII)

USER_PREFIX_ENV = "OVERTURE_USER_PREFIX"


def _is_catalog(value: object) -> TypeGuard[CatalogAlias]:
    return value in get_args(CatalogAlias)


def _is_dev_prefix(value: object) -> TypeGuard[DevPrefix]:
    return value in get_args(DevPrefix)


class FieldSpec(TypedDict):
    """Schema of one column or nested struct field.

    Attributes:
        name: Field name.
        type: Field type.
        nullable: Whether the field accepts nulls.
        fields: Nested field definitions.
        element_type: Element type of an array.
        key_type: Key type of a map.
        value_type: Value type of a map.
    """

    name: str
    type: FieldType
    nullable: bool
    fields: NotRequired[tuple["FieldSpec", ...]]
    element_type: NotRequired[FieldType]
    key_type: NotRequired[FieldType]
    value_type: NotRequired[FieldType]


@dataclass(frozen=True)
class TableSpec:
    """One registry entry. ``database`` and ``table`` may hold ``{placeholders}``."""

    name: str
    catalog: CatalogAlias
    database: str
    table: str
    dev_prefix: DevPrefix
    fields: tuple[FieldSpec, ...] = ()
    partition_by: tuple[str, ...] = ()
    properties: tuple[tuple[str, str], ...] = ()

    @property
    def placeholders(self) -> frozenset[str]:
        """Placeholder names used in ``database`` and ``table``."""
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


def _is_field_type(value: object) -> TypeGuard[FieldType]:
    return value in get_args(FieldType)


def _parse_fields(raw: object, label: str) -> tuple[FieldSpec, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError(f"{label}: expected a list")
    fields: list[FieldSpec] = []
    for index, entry in enumerate(raw):
        field_label = f"{label}[{index}]"
        if not isinstance(entry, dict):
            raise ValueError(f"{field_label}: expected a field")
        missing = sorted({"name", "type", "nullable"} - entry.keys())
        unknown = sorted(
            entry.keys()
            - {
                "name",
                "type",
                "nullable",
                "fields",
                "element_type",
                "key_type",
                "value_type",
            }
        )
        if missing or unknown:
            raise ValueError(
                f"{field_label}: missing keys {missing}, unknown keys {unknown}"
            )
        name, kind, nullable = entry["name"], entry["type"], entry["nullable"]
        if not isinstance(name, str):
            raise ValueError(f"{field_label}.name must be a string")
        if not _is_field_type(kind):
            raise ValueError(f"{field_label}.type is unknown: {kind!r}")
        if not isinstance(nullable, bool):
            raise ValueError(f"{field_label}.nullable must be a boolean")
        field: FieldSpec = {"name": name, "type": kind, "nullable": nullable}
        if "fields" in entry:
            if kind not in ("struct", "array"):
                raise ValueError(
                    f"{field_label}: nested fields require type 'struct' or 'array'"
                )
            if kind == "array" and entry.get("element_type") != "struct":
                raise ValueError(
                    f"{field_label}: nested array fields require element_type 'struct'"
                )
            field["fields"] = _parse_fields(entry["fields"], f"{field_label}.fields")
        if kind == "array":
            element_type = entry.get("element_type")
            if not isinstance(element_type, str) or not _is_field_type(element_type):
                raise ValueError(f"{field_label}.element_type is unknown")
            field["element_type"] = element_type
        if kind == "map":
            key_type = entry.get("key_type")
            value_type = entry.get("value_type")
            if not isinstance(key_type, str) or not _is_field_type(key_type):
                raise ValueError(f"{field_label}.key_type is unknown")
            if not isinstance(value_type, str) or not _is_field_type(value_type):
                raise ValueError(f"{field_label}.value_type is unknown")
            field["key_type"] = key_type
            field["value_type"] = value_type
        fields.append(field)
    return tuple(fields)


def _parse_string_list(raw: object, label: str) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError(f"{label}: expected a list")
    values: list[str] = []
    for value in raw:
        if not isinstance(value, str):
            raise ValueError(f"{label}: every value must be a string")
        values.append(value)
    return tuple(values)


def _parse_properties(raw: object, label: str) -> tuple[tuple[str, str], ...]:
    if raw is None:
        return ()
    if not isinstance(raw, dict):
        raise ValueError(f"{label}: expected a table")
    properties: list[tuple[str, str]] = []
    for name, value in raw.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise ValueError(f"{label}: property names and values must be strings")
        properties.append((name, value))
    return tuple(properties)


def _parse_entry(name: str, raw: object) -> TableSpec:
    if not isinstance(raw, dict):
        raise ValueError(f"{name!r}: expected a table, got {type(raw).__name__}")
    missing = sorted(_REQUIRED_FIELDS - raw.keys())
    unknown = sorted(raw.keys() - _ENTRY_FIELDS)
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
    fields = _parse_fields(raw.get("fields"), f"{name}.fields")
    partition_by = _parse_string_list(raw.get("partition_by"), f"{name}.partition_by")
    properties = _parse_properties(raw.get("properties"), f"{name}.properties")
    return TableSpec(
        name,
        catalog,
        database,
        table,
        dev_prefix,
        fields,
        partition_by,
        properties,
    )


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


def table_spec(name: str) -> TableSpec:
    """Return a registered table's complete registry entry.

    Args:
        name: Logical table name from ``tables.toml``.

    Returns:
        The registered table specification, including optional schema metadata.

    Raises:
        ValueError: If the logical table name is not registered.
    """
    spec = _registry().get(name)
    if spec is None:
        raise ValueError(
            f"Unknown Iceberg table {name!r}; registered: {sorted(_registry())}"
        )
    fields = tuple(_copy_field(field) for field in spec.fields)
    return TableSpec(
        name=spec.name,
        catalog=spec.catalog,
        database=spec.database,
        table=spec.table,
        dev_prefix=spec.dev_prefix,
        fields=fields,
        partition_by=tuple(spec.partition_by),
        properties=tuple(spec.properties),
    )


def _copy_field(field: FieldSpec) -> FieldSpec:
    copied: FieldSpec = {
        "name": field["name"],
        "type": field["type"],
        "nullable": field["nullable"],
    }
    if "fields" in field:
        copied["fields"] = tuple(_copy_field(nested) for nested in field["fields"])
    if "element_type" in field:
        copied["element_type"] = field["element_type"]
    if "key_type" in field:
        copied["key_type"] = field["key_type"]
    if "value_type" in field:
        copied["value_type"] = field["value_type"]
    return copied


def table_ref(name: str, namespace: str = "", **params: str) -> TableRef:
    """Resolve a registered table for a developer namespace.

    Args:
        name: Logical table name from ``tables.toml``.
        namespace: Developer namespace. Empty resolves the production table.
        **params: Values for the entry's ``{placeholders}``, such as ``theme``.

    Raises:
        ValueError: *name* is not registered, *params* do not match the
            entry's placeholders, or *namespace* or a param value is not made
            of letters, digits and underscores.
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
    for label, value in {"namespace": namespace, **params}.items():
        if value and not _IDENTIFIER.fullmatch(value):
            raise ValueError(
                f"{label} {value!r} must contain only letters, digits and underscores"
            )

    database = spec.database.format(**params)
    table = spec.table.format(**params)
    if namespace and spec.dev_prefix == "table":
        table = f"{namespace}_{table}"
    elif namespace and spec.dev_prefix == "database":
        database = f"{namespace}_{database}"
    return TableRef(spec.catalog, database, table)


def user_prefix() -> str:
    """Return the developer prefix from the environment, or ``""`` in prod.

    Reads ``OVERTURE_USER_PREFIX`` (``USER_PREFIX_ENV``) at call time. The
    variable is set only on developer machines and unset in staging and prod,
    where the prefix is ``""``. Use the value to build resource names such as
    S3 key prefixes and database names. Never branch on it to tell prod from
    dev.

    This is the value ``table_ref`` takes as ``namespace``. It is not the
    registry's ``dev_prefix`` setting, which says where a prefix goes in a
    table identifier.

    Raises:
        ValueError: The variable is set to something other than letters,
            digits and underscores.
    """
    value = os.environ.get(USER_PREFIX_ENV, "")
    if value and not _IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"{USER_PREFIX_ENV} {value!r} must contain only letters, digits "
            "and underscores"
        )
    return value


def user_table_ref(name: str, **params: str) -> TableRef:
    """Resolve a registered table for the current user's prefix.

    Equivalent to ``table_ref(name, user_prefix(), **params)``. Plain
    ``table_ref`` keeps its ``namespace=""`` default and never reads the
    environment, so callers that pass no namespace still resolve the
    production table.

    Args:
        name: Logical table name from ``tables.toml``.
        **params: Values for the entry's ``{placeholders}``, such as ``theme``.

    Raises:
        ValueError: As ``user_prefix`` and ``table_ref``.
    """
    return table_ref(name, user_prefix(), **params)

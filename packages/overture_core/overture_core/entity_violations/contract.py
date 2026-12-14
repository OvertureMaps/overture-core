"""Literal, engine-neutral Violation Store table contracts."""

from typing import Literal, NotRequired, TypedDict

FieldType = Literal["string", "binary", "integer", "struct"]


class FieldSpec(TypedDict):
    """One field in an Iceberg table contract."""

    name: str
    type: FieldType
    nullable: bool
    fields: NotRequired[tuple["FieldSpec", ...]]


class IcebergTableContract(TypedDict):
    """Literal schema and execution metadata for an Iceberg table."""

    fields: tuple[FieldSpec, ...]
    partition_by: tuple[str, ...]
    properties: tuple[tuple[str, str], ...]
    merge_key: tuple[str, ...]
    update_columns: tuple[str, ...]


COUNTERPART_FIELDS: tuple[FieldSpec, ...] = (
    {"name": "dataset", "type": "string", "nullable": True},
    {"name": "id", "type": "string", "nullable": True},
    {"name": "version", "type": "string", "nullable": True},
)

FEATURE_VIOLATIONS_FIELDS: tuple[FieldSpec, ...] = (
    {"name": "dataset", "type": "string", "nullable": False},
    {"name": "violation_name", "type": "string", "nullable": False},
    {"name": "id", "type": "string", "nullable": False},
    {"name": "version", "type": "string", "nullable": True},
    {"name": "severity", "type": "integer", "nullable": False},
    {"name": "geometry", "type": "binary", "nullable": False},
    {"name": "context", "type": "string", "nullable": True},
    {
        "name": "counterpart",
        "type": "struct",
        "nullable": True,
        "fields": COUNTERPART_FIELDS,
    },
)

ENTITY_FAST_FORWARD_FIELDS: tuple[FieldSpec, ...] = (
    {"name": "dataset", "type": "string", "nullable": True},
    {"name": "violation_name", "type": "string", "nullable": True},
    {"name": "id", "type": "string", "nullable": True},
    {"name": "version", "type": "string", "nullable": True},
    {"name": "status", "type": "string", "nullable": True},
    {"name": "created_by", "type": "string", "nullable": True},
    {"name": "created_date", "type": "string", "nullable": True},
)

FEATURE_VIOLATIONS_CONTRACT: IcebergTableContract = {
    "fields": FEATURE_VIOLATIONS_FIELDS,
    "partition_by": ("violation_name", "bucket(20, dataset)"),
    "properties": (
        ("vacuum_max_snapshot_age_seconds", "2592000"),
        ("format", "parquet"),
        ("write_compression", "zstd"),
    ),
    "merge_key": ("dataset", "violation_name", "id", "version", "counterpart"),
    "update_columns": ("severity", "geometry", "context"),
}

ENTITY_FAST_FORWARD_CONTRACT: IcebergTableContract = {
    "fields": ENTITY_FAST_FORWARD_FIELDS,
    "partition_by": ("violation_name",),
    "properties": (
        ("vacuum_max_snapshot_age_seconds", "2592000"),
        ("format", "parquet"),
        ("write_compression", "zstd"),
    ),
    "merge_key": (),
    "update_columns": (),
}


def get_feature_violations_contract() -> IcebergTableContract:
    """Return the literal contract for entity violation rows.

    Returns:
        Field definitions, partitioning, properties, and merge metadata.
    """
    return FEATURE_VIOLATIONS_CONTRACT


def get_entity_fast_forward_contract() -> IcebergTableContract:
    """Return the literal contract for entity fast-forward rows.

    Returns:
        Field definitions, partitioning, and table properties.
    """
    return ENTITY_FAST_FORWARD_CONTRACT

"""Spark schemas for Violation Store rows."""

from typing import TYPE_CHECKING

from overture_core.entity_violations.contract import (
    FieldSpec,
    get_entity_fast_forward_contract,
    get_feature_violations_contract,
)

if TYPE_CHECKING:
    from pyspark.sql.types import StructField, StructType


def _struct_field(field: FieldSpec) -> "StructField":
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    kind = field["type"]
    nullable = field["nullable"]
    if kind == "string":
        data_type = StringType()
    elif kind == "binary":
        data_type = BinaryType()
    elif kind == "integer":
        data_type = IntegerType()
    else:
        nested = field.get("fields", ())
        data_type = StructType([_struct_field(child) for child in nested])
    return StructField(field["name"], data_type, nullable)


def get_feature_violations_schema() -> "StructType":
    """Return the Spark schema for entity violation rows.

    Returns:
        StructType matching the entity violations table contract.
    """
    from pyspark.sql.types import StructType

    contract = get_feature_violations_contract()
    return StructType([_struct_field(field) for field in contract["fields"]])


def get_entity_fast_forward_schema() -> "StructType":
    """Return the Spark schema for entity fast-forward rows.

    Returns:
        StructType matching the entity fast-forward table contract.
    """
    from pyspark.sql.types import StructType

    contract = get_entity_fast_forward_contract()
    return StructType([_struct_field(field) for field in contract["fields"]])

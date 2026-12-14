"""Generic Spark schema conversion for registered Iceberg tables."""

from typing import TYPE_CHECKING

from overture_core.iceberg.tables import FieldSpec, table_spec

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


def get_spark_schema(table_name: str) -> "StructType":
    """Build a Spark schema from a registered Iceberg table spec.

    Args:
        table_name: Logical table name in overture-core's Iceberg registry.

    Returns:
        StructType built from the registered field definitions.

    Raises:
        ValueError: If the logical table name is not registered.
    """
    from pyspark.sql.types import StructType

    spec = table_spec(table_name)
    if not spec.fields:
        raise ValueError(
            f"Iceberg table {table_name!r} has no fields registered in tables.toml"
        )
    return StructType([_struct_field(field) for field in spec.fields])

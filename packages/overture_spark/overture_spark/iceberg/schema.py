"""Generic Spark schema conversion for registered Iceberg tables."""

from typing import TYPE_CHECKING
from collections.abc import Mapping

from overture_core.iceberg.tables import FieldSpec, table_spec

if TYPE_CHECKING:
    from pyspark.sql.types import DataType, StructField, StructType


def _collection_field_type(field: FieldSpec, key: str) -> str:
    metadata: Mapping[str, object] = field
    value = metadata.get(key)
    if not isinstance(value, str):
        raise ValueError(f"field {field['name']!r} requires {key}")
    return value


def _spark_scalar_type(kind: str) -> "DataType":
    from pyspark.sql.types import (
        BinaryType,
        BooleanType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        TimestampType,
    )

    if kind == "string":
        return StringType()
    if kind == "binary":
        return BinaryType()
    if kind == "integer":
        return IntegerType()
    if kind == "long":
        return LongType()
    if kind == "boolean":
        return BooleanType()
    if kind == "timestamp":
        return TimestampType()
    if kind == "double":
        return DoubleType()
    raise ValueError(f"unsupported scalar field type {kind!r}")


def _struct_field(field: FieldSpec) -> "StructField":
    from pyspark.sql.types import (
        ArrayType,
        BinaryType,
        BooleanType,
        DoubleType,
        IntegerType,
        LongType,
        MapType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    kind = str(field["type"])
    nullable = field["nullable"]
    if kind == "string":
        data_type = StringType()
    elif kind == "binary":
        data_type = BinaryType()
    elif kind == "integer":
        data_type = IntegerType()
    elif kind == "long":
        data_type = LongType()
    elif kind == "boolean":
        data_type = BooleanType()
    elif kind == "timestamp":
        data_type = TimestampType()
    elif kind == "double":
        data_type = DoubleType()
    elif kind == "array":
        element_type = _collection_field_type(field, "element_type")
        if element_type == "struct":
            nested = field.get("fields", ())
            element_data_type = StructType([_struct_field(child) for child in nested])
        else:
            element_data_type = _spark_scalar_type(element_type)
        data_type = ArrayType(element_data_type, True)
    elif kind == "map":
        key_type = _collection_field_type(field, "key_type")
        value_type = _collection_field_type(field, "value_type")
        data_type = MapType(
            _spark_scalar_type(key_type),
            _spark_scalar_type(value_type),
            True,
        )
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

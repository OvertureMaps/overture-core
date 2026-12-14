"""Generic Spark adapters for registered Iceberg tables."""

from overture_spark.iceberg.schema import get_spark_schema
from overture_spark.iceberg.tables import (
    create_iceberg_table,
    maintain_iceberg_table,
    verify_namespace_exists,
)

__all__ = [
    "create_iceberg_table",
    "get_spark_schema",
    "maintain_iceberg_table",
    "verify_namespace_exists",
]

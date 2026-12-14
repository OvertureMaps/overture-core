"""Spark schemas for Violation Store rows."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql.types import StructType


def get_feature_violations_schema() -> "StructType":
    """Return the Spark schema for entity violation rows.

    Returns:
        StructType matching the entity violations table contract.
    """
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("dataset", StringType(), False),
            StructField("violation_name", StringType(), False),
            StructField("id", StringType(), False),
            StructField("version", StringType(), True),
            StructField("severity", IntegerType(), False),
            StructField("geometry", BinaryType(), False),
            StructField("context", StringType(), True),
            StructField(
                "counterpart",
                StructType(
                    [
                        StructField("dataset", StringType(), True),
                        StructField("id", StringType(), True),
                        StructField("version", StringType(), True),
                    ]
                ),
                True,
            ),
        ]
    )


def get_entity_fast_forward_schema() -> "StructType":
    """Return the Spark schema for entity fast-forward rows.

    Returns:
        StructType matching the entity fast-forward table contract.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType(
        [
            StructField("dataset", StringType(), True),
            StructField("violation_name", StringType(), True),
            StructField("id", StringType(), True),
            StructField("version", StringType(), True),
            StructField("status", StringType(), True),
            StructField("created_by", StringType(), True),
            StructField("created_date", StringType(), True),
        ]
    )

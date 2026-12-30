"""MetricRecord data structure and Spark schema for standardized metrics output.

Every metric, regardless of stage, theme, or producer, is stored as a
MetricRecord. This module provides:

- MetricRecord: Python dataclass for type-safe metric construction
- METRIC_RECORD_SCHEMA: Spark StructType for DataFrame validation
- validate_dataframe(): Validates a DataFrame conforms to the MetricRecord schema

Column names, order and types come from the ``pipeline_metrics`` entry in
overture-core's Iceberg registry. The registry declares every column nullable,
so ``REQUIRED_COLUMNS`` are enforced here.
"""

from dataclasses import dataclass
from datetime import datetime
from functools import cache
from typing import TYPE_CHECKING

from overture_core.iceberg.tables import table_spec

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.types import StructType

    METRIC_RECORD_SCHEMA: StructType
    """Spark StructType for the MetricRecord schema, built on first access."""

# Required columns that must be present and non-nullable
REQUIRED_COLUMNS = {"metric_id", "stage", "value", "timestamp", "snapshot"}

# All columns in the schema
ALL_COLUMNS = {field["name"] for field in table_spec("pipeline_metrics").fields}


@dataclass
class MetricRecord:
    """Standardized output format for all pipeline metrics.

    Attributes:
        metric_id: What's being measured (e.g., "IngestInputCount", "MatchReductionRate").
            Defined as enums/constants in consumer repos.
        stage: Pipeline stage that produced the metric.
            One of: "feed_ingest", "matching", "corpus_load", "merge",
            "theme_promote".
        value: The numeric metric value (count, percentage, rate, etc.)
        timestamp: When the metric was calculated.
        snapshot: Dataset + version identifier
            (e.g., "meta-places-2026-03-04").
        theme: Theme the data belongs to (e.g., "places", "addresses").
        type: Specific type within a theme (e.g., "place", "division").
        location_id: Geographic identifier (country, H3 cell) if applicable.
        primary_partition: Primary slicing dimension. Meaning depends on the metric.
            For per-provider stages, typically the dataset (e.g., "meta-places").
        sub_partition: Secondary slicing dimension. Meaning depends on the metric.
            (e.g., filter name, confidence bucket, match sub-type).
        metadata: Additional context about the metric (if any).
        baseline_snapshot: Snapshot identifier of the baseline run this metric
            was compared against, if applicable. Empty/null for metrics that
            don't involve a baseline comparison.
    """

    metric_id: str
    stage: str
    value: float
    timestamp: datetime
    snapshot: str
    theme: str | None = None
    type: str | None = None
    location_id: str | None = None
    primary_partition: str | None = None
    sub_partition: str | None = None
    metadata: str | None = None
    baseline_snapshot: str | None = None


class SchemaValidationError(Exception):
    """Raised when a DataFrame does not conform to the MetricRecord schema."""


@cache
def _metric_record_schema() -> "StructType":
    from overture_spark.iceberg.schema import get_spark_schema
    from pyspark.sql.types import StructField, StructType

    return StructType(
        [
            StructField(
                field.name, field.dataType, nullable=field.name not in REQUIRED_COLUMNS
            )
            for field in get_spark_schema("pipeline_metrics").fields
        ]
    )


def __getattr__(name: str) -> object:
    """Build ``METRIC_RECORD_SCHEMA`` on first access, so importing needs no pyspark."""
    if name == "METRIC_RECORD_SCHEMA":
        return _metric_record_schema()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def validate_dataframe(df: "DataFrame") -> None:
    """Validate that a DataFrame conforms to the MetricRecord schema.

    Checks:

    - All required columns are present
    - No unexpected columns exist
    - Column types match the expected schema

    Args:
        df: The DataFrame to validate

    Raises:
        SchemaValidationError: If the DataFrame does not conform to the schema
    """
    df_columns = set(df.columns)
    df_schema = {field.name: type(field.dataType) for field in df.schema.fields}
    expected_types = {
        field.name: type(field.dataType) for field in _metric_record_schema().fields
    }

    # Check for missing required columns
    missing = REQUIRED_COLUMNS - df_columns
    if missing:
        raise SchemaValidationError(f"Missing required columns: {sorted(missing)}")

    # Check for unexpected columns
    unexpected = df_columns - ALL_COLUMNS
    if unexpected:
        raise SchemaValidationError(
            f"Unexpected columns: {sorted(unexpected)}. "
            f"Expected columns: {sorted(ALL_COLUMNS)}"
        )

    # Check column types for columns that are present
    type_mismatches = []
    for col_name in df_columns:
        expected_type = expected_types[col_name]
        actual_type = df_schema[col_name]
        if actual_type != expected_type:
            type_mismatches.append(
                f"Column '{col_name}': expected {expected_type.__name__}, "
                f"got {actual_type.__name__}"
            )

    if type_mismatches:
        raise SchemaValidationError(
            f"Column type mismatches: {'; '.join(type_mismatches)}"
        )

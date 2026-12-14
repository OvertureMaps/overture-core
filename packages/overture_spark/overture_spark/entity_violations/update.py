"""Generic Spark job for updating the entity violations table."""

from typing import TYPE_CHECKING

from overture_spark.entity_violations.merge import (
    merge_violations,
    violation_counts,
)
from overture_spark.iceberg.tables import create_iceberg_table
from overture_spark.job import SparkSedonaJob

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class EntityViolationsUpdate(SparkSedonaJob):
    """Update the entity violations store and build per-run ViolationCount metrics."""

    def __init__(self) -> None:
        super().__init__()
        self.violation_count_metrics: "DataFrame | None" = None

    def execute_job(self) -> None:
        """Create the table, merge violations, and record ViolationCount metrics."""
        spark = self.spark
        if spark is None:
            raise RuntimeError("Spark session is not initialized")

        input_path = self.get_param("input_path")
        entity_violations_table = self.get_param("entity_violations_table")

        violations = spark.read.parquet(input_path)
        violations.createOrReplaceTempView("v_violations")

        create_iceberg_table(
            spark,
            entity_violations_table,
            "entity_violations",
        )
        print(f"Starting merge operation into {entity_violations_table}")
        merge_violations(
            spark,
            entity_violations_table,
            skip_unchanged_updates=True,
        )
        print(f"Merge operation completed successfully for {entity_violations_table}")

        self.violation_count_metrics = violation_counts(violations)

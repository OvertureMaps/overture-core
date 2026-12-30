"""Iceberg (S3 Tables) writer for pipeline metrics.

Writes MetricRecord DataFrames to a per-environment Iceberg table in the
``pipeline_metrics`` S3 Tables namespace. S3 Tables auto-registers them into
the Glue Data Catalog, so query engines see them with no Crawler.

The table's identity, columns and partitioning come from the
``pipeline_metrics`` entry in overture-core's Iceberg registry.
"""

import logging
import re
from typing import TYPE_CHECKING

from overture_core.iceberg.tables import table_ref, table_spec
from overture_spark.iceberg.tables import create_iceberg_table

from overture_telemetry.writers.base import MetricsWriter

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

S3TABLES_CATALOG: str = table_spec("pipeline_metrics").catalog
NAMESPACE = table_spec("pipeline_metrics").database

# environment is interpolated straight into DDL/DML, so restrict it to a
# safe identifier shape. table_ref alone accepts empty and uppercase values.
_VALID_ENVIRONMENT = re.compile(r"^[a-z0-9_]+$")


def table_name(environment: str, catalog: str = S3TABLES_CATALOG) -> str:
    """Return the metrics table identifier for an environment.

    Args:
        environment: Deployment environment, such as ``prod``.
        catalog: Spark catalog alias.

    Returns:
        ``catalog.pipeline_metrics.{environment}_pipeline_metrics``.

    Raises:
        ValueError: If environment is not lowercase letters, digits and
            underscores.
    """
    if not _VALID_ENVIRONMENT.fullmatch(environment):
        raise ValueError(
            f"Invalid environment {environment!r}: must match "
            f"{_VALID_ENVIRONMENT.pattern!r} to be used in a SQL table identifier."
        )
    return f"{catalog}.{table_ref('pipeline_metrics', environment=environment).athena}"


def ensure_table_exists(spark: "SparkSession", table: str) -> None:
    """Create the Iceberg table if it doesn't exist yet.

    Partitioned by all three columns the write-time overwrite predicate
    filters on. Leaving snapshot out lets one file hold several snapshots,
    and overwrite()'s file-level delete rejects a partial match.

    Args:
        spark: Active Spark session.
        table: Fully qualified table name, from ``table_name``.

    Raises:
        RuntimeError: If the catalog namespace cannot be resolved.
    """
    create_iceberg_table(spark, table, "pipeline_metrics")


class IcebergMetricsWriter(MetricsWriter):
    """Writes MetricRecord DataFrames to a per-environment Iceberg table.

    Args:
        environment: Deployment environment ("dev", "staging", "prod"). Selects
            the table ``pipeline_metrics.{environment}_pipeline_metrics``.
        catalog: Spark catalog alias. Override for cross-environment writes
            via a secondary catalog registered through ``extra_spark_conf``.

    Raises:
        ValueError: As ``table_name``.
    """

    def __init__(self, environment: str, catalog: str = S3TABLES_CATALOG) -> None:
        self.environment = environment
        self.table = table_name(environment, catalog=catalog)

    def write(
        self,
        spark: "SparkSession",
        df: "DataFrame",
        stage: str,
        metric_id: str,
        snapshot: str,
    ) -> None:
        """Write a DataFrame of MetricRecords to the Iceberg table.

        overwrite() replaces this (stage, metric_id, snapshot)'s rows in one
        atomic commit, so retries are idempotent without the duplicate-row
        window a DELETE plus append() would leave on partial failure.

        Args:
            spark: Active SparkSession.
            df: DataFrame conforming to the MetricRecord schema.
            stage: Pipeline stage of the rows to replace.
            metric_id: Metric of the rows to replace.
            snapshot: Snapshot of the rows to replace.
        """
        from pyspark.sql import functions as F

        ensure_table_exists(spark, self.table)

        condition = (
            (F.col("stage") == stage)
            & (F.col("metric_id") == metric_id)
            & (F.col("snapshot") == snapshot)
        )

        logger.info(f"Writing metric '{metric_id}' to: {self.table}")
        df.writeTo(self.table).overwrite(condition)
        logger.info(f"Successfully wrote metric '{metric_id}' to {self.table}")

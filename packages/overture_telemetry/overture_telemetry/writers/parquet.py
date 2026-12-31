"""Parquet writer for pipeline metrics."""

import logging
from typing import TYPE_CHECKING

from overture_telemetry.writers.base import MetricsWriter

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


class ParquetMetricsWriter(MetricsWriter):
    """Writes MetricRecord parquet under ``{path}/metric_id=<id>/``, one folder per metric.

    Args:
        path: Root directory or URI to write under.
    """

    def __init__(self, path: str) -> None:
        self.path = path.rstrip("/")

    def write(
        self,
        spark: "SparkSession",
        df: "DataFrame",
        stage: str,
        metric_id: str,
        snapshot: str,
    ) -> None:
        """Write df with ``write_all``; the other arguments are not used.

        Args:
            spark: Active SparkSession.
            df: DataFrame conforming to the MetricRecord schema.
            stage: Pipeline stage.
            metric_id: The metric being recorded.
            snapshot: Dataset + version identifier.
        """
        self.write_all(df)

    def write_all(self, df: "DataFrame") -> None:
        """Write every metric_id in df in one job, replacing only those metric_id folders.

        Args:
            df: DataFrame with a ``metric_id`` column.
        """
        logger.info(f"Writing metrics to: {self.path}")
        (
            df.repartition("metric_id")
            .write.mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy("metric_id")
            .parquet(self.path)
        )

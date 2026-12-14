"""Generic Spark job for updating the entity violations table."""

from importlib import import_module
from typing import TYPE_CHECKING, Callable, Protocol

from overture_spark.entity_violations.merge import (
    merge_violations,
    violation_counts,
)
from overture_spark.iceberg.tables import create_iceberg_table
from overture_spark.job import SparkSedonaJob

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class ViolationMetricEmitter(Protocol):
    """Minimal metric-emitter contract used by the update job."""

    def record_dataframe(self, df: "DataFrame") -> None:
        """Record a DataFrame of metric rows."""


MetricEmitterFactory = Callable[..., "ViolationMetricEmitter | None"]


class _LazyTelemetryEmitter:
    """Adapt an optional overture-telemetry emitter to the local protocol."""

    def __init__(self, emitter: object) -> None:
        self.emitter = emitter

    def record_dataframe(self, df: "DataFrame") -> None:
        record_dataframe = getattr(self.emitter, "record_dataframe", None)
        if not callable(record_dataframe):
            raise RuntimeError("TelemetryEmitter does not implement record_dataframe")
        record_dataframe(df)


class EntityViolationsUpdate(SparkSedonaJob):
    """Update the entity violations store and emit per-run ViolationCount metrics."""

    def __init__(
        self,
        metric_emitter_factory: MetricEmitterFactory | None = None,
    ) -> None:
        super().__init__()
        self.metric_emitter_factory = metric_emitter_factory
        self.violation_count_metrics: "DataFrame | None" = None

    def _create_metric_emitter(self) -> "ViolationMetricEmitter | None":
        spark = self.spark
        if spark is None:
            raise RuntimeError("Spark session is not initialized")

        stage = self.get_param("stage")
        snapshot = self.get_param("snapshot")
        theme = self.get_param("theme", is_required=False)
        metrics_path = self.get_param("metrics_path", is_required=False)
        if self.metric_emitter_factory is not None:
            return self.metric_emitter_factory(
                spark=spark,
                stage=stage,
                snapshot=snapshot,
                theme=theme,
                metrics_path=metrics_path,
            )

        try:
            telemetry = import_module("overture_telemetry")
        except ImportError as exc:
            raise RuntimeError(
                "TelemetryEmitter is unavailable. Install overture-telemetry "
                "or pass metric_emitter_factory."
            ) from exc
        telemetry_emitter = getattr(telemetry, "TelemetryEmitter", None)
        if not callable(telemetry_emitter):
            raise RuntimeError("overture_telemetry does not export TelemetryEmitter")
        emitter: object = telemetry_emitter(
            spark=spark,
            stage=stage,
            snapshot=snapshot,
            theme=theme,
            metrics_path=metrics_path,
        )
        return _LazyTelemetryEmitter(emitter)

    def execute_job(self) -> None:
        """Create the table, merge violations, and record ViolationCount metrics."""
        spark = self.spark
        if spark is None:
            raise RuntimeError("Spark session is not initialized")

        input_path = self.get_param("input_path")
        entity_violations_table = self.get_param("entity_violations_table")
        emitter = self._create_metric_emitter()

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
        if emitter is not None:
            emitter.record_dataframe(self.violation_count_metrics)

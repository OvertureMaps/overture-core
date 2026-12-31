"""Telemetry wrapper for the generic Entity Violations Update job."""

from overture_spark.entity_violations import EntityViolationsUpdate

from overture_telemetry.emitter import TelemetryEmitter


class EntityViolationsUpdateTelemetryJob(EntityViolationsUpdate):
    """Create, merge, and emit metrics for entity violations.

    Takes the ``EntityViolationsUpdate`` params plus ``stage``, ``snapshot``,
    and optionally ``theme`` and ``metrics_path``.
    """

    def execute_job(self) -> None:
        """Run the violations update, then emit its ViolationCount metrics."""
        emitter = TelemetryEmitter(
            spark=self.spark,
            stage=self.get_param("stage"),
            snapshot=self.get_param("snapshot"),
            theme=self.get_param("theme", is_required=False),
            metrics_path=self.get_param("metrics_path", is_required=False),
        )
        super().execute_job()

        if self.violation_count_metrics is not None:
            emitter.record_dataframe(self.violation_count_metrics)

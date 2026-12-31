"""Post-matcher telemetry Spark job.

Reads metric parquet files written by the Scala matcher and emits them to the
metrics table via TelemetryEmitter.

Feature statistics and score distribution are computed on the matcher side and
included in the metrics parquet.
"""

from overture_spark.job import SparkSedonaJob

from overture_telemetry.emitter import TelemetryEmitter


class MatcherTelemetryJob(SparkSedonaJob):
    """Spark job that reads matcher metrics and emits via TelemetryEmitter.

    Params: ``metrics_path``, ``provider``, ``run_id`` and ``theme``.
    """

    def execute_job(self) -> None:
        """Emit the matcher metrics with ``stage=matching``."""
        metrics_path = self.get_param("metrics_path")
        provider = self.get_param("provider")
        run_id = self.get_param("run_id")
        theme = self.get_param("theme")
        snapshot = f"{provider}-{theme}-{run_id}"

        emitter = TelemetryEmitter(
            spark=self.spark,
            stage="matching",
            snapshot=snapshot,
            theme=theme,
        )

        # Emit matcher metrics (includes feature stats + score distribution)
        try:
            metrics_df = self.spark.read.parquet(metrics_path)
        except Exception as e:
            self.log(f"Failed to read matcher metrics at {metrics_path}: {e}")
            raise

        try:
            emitter.record_dataframe(metrics_df)
        except Exception as e:
            self.log(f"Failed to emit matcher metrics: {e}")
            raise

        self.log(f"Emitted matcher metrics for snapshot={snapshot}")

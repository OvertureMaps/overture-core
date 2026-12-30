"""Emit the small metrics parquet produced by the Scala corpus DataLoad job."""

from overture_spark.job import SparkSedonaJob

from overture_telemetry.emitter import TelemetryEmitter


class CorpusLoadTelemetryJob(SparkSedonaJob):
    """Emit DataLoad's metrics parquet (``metrics_path``) with ``stage=corpus_load``."""

    def execute_job(self) -> None:
        """Emit each snapshot's metrics; a missing metrics path only warns."""
        from pyspark.sql import functions as F
        from pyspark.sql.utils import AnalysisException

        metrics_path = self.get_param("metrics_path")
        try:
            metrics = self.spark.read.parquet(metrics_path)
        except AnalysisException as exc:
            if exc.getErrorClass() != "PATH_NOT_FOUND":
                raise
            self.log(
                f"WARNING: No corpus metrics at {metrics_path}; nothing emitted. "
                "Check DataLoad logs for a metrics write/count failure."
            )
            return

        # The writer replaces one snapshot at a time. Keep providers separate
        # so retrying a multi-source load replaces the correct metrics.
        for row in metrics.select("snapshot").distinct().collect():
            if not row.snapshot:
                raise ValueError("Corpus metrics contain an empty snapshot")
            emitter = TelemetryEmitter(
                spark=self.spark, stage="corpus_load", snapshot=row.snapshot
            )
            emitter.record_dataframe(metrics.filter(F.col("snapshot") == row.snapshot))
            self.log(f"Emitted corpus load metrics for snapshot={row.snapshot}")

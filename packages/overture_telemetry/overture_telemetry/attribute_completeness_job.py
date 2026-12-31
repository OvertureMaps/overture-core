"""Attribute Completeness Spark job.

Computes the percentage of records with non-null values for each attribute
in the input DataFrame, and the diff from the previous run.

Emits two metric types per attribute:

- AttributeCompleteness: current % non-null
- AttributeCompletenessDiff: change from previous run
"""

from typing import TYPE_CHECKING

from overture_spark.job import SparkSedonaJob

from overture_telemetry import record as metric_record
from overture_telemetry.emitter import TelemetryEmitter

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def compute_completeness(df: "DataFrame") -> dict[str, float]:
    """Compute % non-null for each column in the DataFrame.

    Empty strings and ``[]`` count as missing.

    Args:
        df: DataFrame to measure.

    Returns:
        ``{column_name: completeness_percentage}``, empty for an empty DataFrame.
    """
    from pyspark.sql.functions import col, isnotnull, trim

    total = df.count()
    if total == 0:
        return {}

    results: dict[str, float] = {}
    for attr in df.columns:
        non_null = df.filter(
            isnotnull(col(attr))
            & (trim(col(attr).cast("string")) != "")
            & (trim(col(attr).cast("string")) != "[]")
        ).count()
        results[attr] = (non_null / total) * 100.0
    return results


def compute_diff(
    current: dict[str, float], previous: dict[str, float] | None
) -> dict[str, float] | None:
    """Compute difference between current and previous completeness.

    Only computes diff for fields present in both runs.

    Args:
        current: Completeness of this run by column name.
        previous: Completeness of the previous run by column name.

    Returns:
        ``{column_name: diff_percentage}``, or None if there is no previous run.
    """
    if not previous:
        return None
    common = set(current.keys()) & set(previous.keys())
    return {attr: current[attr] - previous[attr] for attr in common}


class AttributeCompletenessJob(SparkSedonaJob):
    """Computes attribute completeness and diff for a dataset.

    Params: ``input_path``, ``provider``, ``stage``, ``snapshot``,
    ``metric_id``, and optionally ``theme`` (default ``places``) and ``type``
    (default ``place``). Read and emit failures are logged and don't fail the
    job.
    """

    def __init__(self) -> None:
        super().__init__()
        self._previous_snapshot: str | None = None

    def execute_job(self) -> None:
        """Compute completeness and diffs, and emit them as metrics."""
        from datetime import datetime, timezone

        from pyspark.sql import Row

        input_path = self.get_param("input_path")
        provider = self.get_param("provider")
        stage = self.get_param("stage")
        snapshot = self.get_param("snapshot")
        metric_id = self.get_param("metric_id")
        theme = self.get_param("theme", default_value="places", is_required=False)
        data_type = self.get_param("type", default_value="place", is_required=False)

        dataset = f"{provider}-{theme}"

        # Read input data
        try:
            df = self.spark.read.parquet(input_path)
        except Exception as e:
            self.log(f"Failed to read input at {input_path}: {e}")
            return

        # Compute completeness for each attribute
        total = df.count()
        if total == 0:
            self.log("Input DataFrame is empty, skipping.")
            return

        current_completeness = compute_completeness(df)
        if not current_completeness:
            self.log("Input DataFrame is empty, skipping.")
            return

        # Read previous metrics for diff computation
        previous_completeness = self._read_previous_completeness(
            stage, metric_id, dataset, data_type, snapshot
        )
        diffs = compute_diff(current_completeness, previous_completeness)

        # Build metric rows
        now = datetime.now(timezone.utc)
        rows = []

        for attr, pct in current_completeness.items():
            rows.append(
                Row(
                    metric_id=metric_id,
                    stage=stage,
                    value=float(pct),
                    timestamp=now,
                    snapshot=snapshot,
                    theme=theme,
                    type=data_type,
                    location_id="",
                    primary_partition=dataset,
                    sub_partition=attr,
                    metadata="",
                    baseline_snapshot="",
                )
            )

        if diffs:
            for attr, diff_val in diffs.items():
                rows.append(
                    Row(
                        metric_id=f"{metric_id}Diff",
                        stage=stage,
                        value=float(diff_val),
                        timestamp=now,
                        snapshot=snapshot,
                        theme=theme,
                        type=data_type,
                        location_id="",
                        primary_partition=dataset,
                        sub_partition=attr,
                        metadata="",
                        baseline_snapshot=self._previous_snapshot or "",
                    )
                )

        # Emit via TelemetryEmitter
        try:
            metrics_df = self.spark.createDataFrame(
                rows, schema=metric_record.METRIC_RECORD_SCHEMA
            )
            emitter = TelemetryEmitter(
                spark=self.spark,
                stage=stage,
                snapshot=snapshot,
                theme=theme,
            )
            emitter.record_dataframe(metrics_df)
            self.log(
                f"Emitted {len(rows)} attribute completeness metrics "
                f"for {provider} snapshot={snapshot}"
            )
        except Exception as e:
            self.log(f"Failed to emit attribute completeness metrics: {e}")

    def _read_previous_completeness(
        self,
        stage: str,
        metric_id: str,
        dataset: str,
        data_type: str,
        current_snapshot: str,
    ) -> dict[str, float] | None:
        """Read the most recent previous completeness metrics from the Iceberg table.

        Returns dict of {attribute: completeness_pct} or None if no previous run.
        """
        from overture_telemetry.writers.iceberg import table_name

        self._previous_snapshot = None

        env = self.spark.conf.get("spark.overture.metrics.environment", None)
        if env is None:
            raise ValueError(
                "spark.overture.metrics.environment is not set. "
                "Cannot resolve the metrics table for previous completeness lookup."
            )
        table = table_name(env)

        try:
            prev_rows = self.spark.sql(
                f"SELECT sub_partition, value, snapshot FROM {table} WHERE "
                "stage = :stage AND metric_id = :metric_id "
                "AND primary_partition = :dataset AND type = :data_type "
                "AND snapshot < :current_snapshot",
                args={
                    "stage": stage,
                    "metric_id": metric_id,
                    "dataset": dataset,
                    "data_type": data_type,
                    "current_snapshot": current_snapshot,
                },
            ).collect()
        except Exception as e:
            self.log(f"Failed to read previous completeness: {e}")
            return None

        if not prev_rows:
            self.log("No previous snapshot found for diff.")
            return None

        previous_snapshot: str = max(row.snapshot for row in prev_rows)
        self._previous_snapshot = previous_snapshot

        # Build lookup: sub_partition (attribute) -> value, for the most recent snapshot
        return {
            row.sub_partition: row.value
            for row in prev_rows
            if row.snapshot == previous_snapshot
        }

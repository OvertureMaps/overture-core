"""Tests for MatcherTelemetryJob."""

from unittest.mock import patch

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from overture_telemetry.matcher_telemetry_job import MatcherTelemetryJob

_EMITTER = "overture_telemetry.matcher_telemetry_job.TelemetryEmitter"


def _params(metrics_path):
    return {
        "metrics_path": str(metrics_path),
        "provider": "meta",
        "run_id": "test-001",
        "theme": "places",
    }


@pytest.fixture
def metrics_output(spark: SparkSession, tmp_path):
    """Write sample matcher metrics parquet."""
    data = [
        ("MatchCandidateInputCount", 500.0, "", "", "place"),
        ("MatchResultsCount", 450.0, "", "", "place"),
        ("MatchFeature.name_similarity", 0.63, "mean", "meta-places", ""),
        ("MatchScoreDistribution", 100.0, "clear_match", "meta-places", ""),
    ]
    df = spark.createDataFrame(
        data,
        schema=["metric_id", "value", "sub_partition", "primary_partition", "type"],
    )
    path = str(tmp_path / "metrics")
    df.write.parquet(path)
    return path


class TestMatcherTelemetryJob:
    def test_emits_matcher_metrics(self, spark: SparkSession, metrics_output):
        job = MatcherTelemetryJob()
        job.spark = spark

        with patch(_EMITTER) as MockEmitter:
            mock_instance = MockEmitter.return_value
            captured = []
            mock_instance.record_dataframe = lambda df: captured.append(df.collect())

            job.run(_params(metrics_output))

        assert job.result.isSuccess
        assert len(captured) == 1

        # All metrics emitted in one call
        rows = captured[0]
        metric_ids = {r.metric_id for r in rows}
        assert "MatchCandidateInputCount" in metric_ids
        assert "MatchFeature.name_similarity" in metric_ids
        assert "MatchScoreDistribution" in metric_ids

    def test_read_failure_fails_the_job(self, spark: SparkSession, tmp_path):
        job = MatcherTelemetryJob()
        job.spark = spark

        with patch(_EMITTER):
            job.run(_params(tmp_path / "missing"))

        assert not job.result.isSuccess
        assert "Failed to read matcher metrics" in str(job.result.messages)

    def test_emit_failure_fails_the_job(self, spark: SparkSession, metrics_output):
        job = MatcherTelemetryJob()
        job.spark = spark

        with patch(_EMITTER) as emitter:
            emitter.return_value.record_dataframe.side_effect = RuntimeError("boom")
            job.run(_params(metrics_output))

        assert not job.result.isSuccess
        assert "Failed to emit matcher metrics: boom" in str(job.result.messages)

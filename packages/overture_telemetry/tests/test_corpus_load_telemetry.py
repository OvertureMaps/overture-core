"""Corpus telemetry uses real local Spark and the emitter, with storage mocked."""

from datetime import datetime
from unittest.mock import Mock, patch

import pytest

pytest.importorskip("pyspark")

from pyspark.sql.utils import AnalysisException

from overture_telemetry.corpus_load_telemetry_job import CorpusLoadTelemetryJob
from overture_telemetry.record import METRIC_RECORD_SCHEMA
from overture_telemetry.writers.base import MetricsWriter

METRICS = {
    "CorpusNewEntityCount": 2.0,
    "CorpusResurrectedEntityCount": 0.0,
    "CorpusActiveMatchedEntityCount": 3.0,
    "CorpusActiveUnmatchedEntityCount": 0.0,
    "CorpusDeletedEntityCount": 3.0,
    "CorpusActiveBeforeEntityCount": 6.0,
    "CorpusActiveAfterEntityCount": 5.0,
    "CorpusDeletedBeforeEntityCount": 0.0,
    "CorpusDeletedAfterEntityCount": 3.0,
}


def make_job(spark, path):
    job = CorpusLoadTelemetryJob()
    job.spark = spark
    job.get_param = Mock(return_value=str(path))
    return job


@pytest.mark.parametrize(
    "datasets",
    [
        [("meta", "places", "place")],
        [("meta", "places", "place"), ("example", "places", "place")],
        [("osm", "divisions", "division"), ("osm", "divisions", "division_area")],
    ],
)
def test_emits_each_snapshot_and_retry_preserves_zero_counts(spark, tmp_path, datasets):
    path = tmp_path / "metrics"
    rows = [
        (
            metric_id,
            "corpus_load",
            value,
            datetime(2026, 8, 14),
            f"{source}-{theme}-{table}-run1",
            theme,
            table,
            "",
            source,
            "",
            '{"branch_name":"main","previous_snapshot_id":"122","new_snapshot_id":"123"}',
            "",
        )
        for source, theme, table in datasets
        for metric_id, value in METRICS.items()
    ]
    spark.createDataFrame(rows, METRIC_RECORD_SCHEMA).write.parquet(str(path))
    stored = {}
    writer = Mock(spec=MetricsWriter)

    def write(_spark, df, stage, metric_id, snapshot):
        records = df.collect()
        assert {r.snapshot for r in records} == {snapshot}
        assert {r.stage for r in records} == {stage}
        stored[(stage, metric_id, snapshot)] = records

    writer.write.side_effect = write
    with patch(
        "overture_telemetry.writers.iceberg.IcebergMetricsWriter", return_value=writer
    ):
        job = make_job(spark, path)
        job.execute_job()
        job.execute_job()

    assert len(stored) == 9 * len(datasets)
    for source, theme, table in datasets:
        for metric_id, value in METRICS.items():
            (record,) = stored[
                ("corpus_load", metric_id, f"{source}-{theme}-{table}-run1")
            ]
            assert record.value == value
            assert record.primary_partition == source
            assert record.theme == theme
            assert record.type == table
            assert record.baseline_snapshot == ""
            assert '"previous_snapshot_id":"122"' in record.metadata


def test_missing_metrics_warns_and_emits_nothing(spark, tmp_path):
    job = make_job(spark, tmp_path / "missing")
    job.log = Mock()
    with patch(
        "overture_telemetry.corpus_load_telemetry_job.TelemetryEmitter"
    ) as emitter:
        job.execute_job()
    emitter.assert_not_called()
    assert "WARNING" in job.log.call_args.args[0]


def test_existing_but_invalid_parquet_is_not_silently_skipped(spark, tmp_path):
    with pytest.raises(AnalysisException):
        make_job(spark, tmp_path).execute_job()


def test_empty_snapshot_raises(spark, tmp_path):
    path = tmp_path / "metrics"
    spark.createDataFrame(
        [("CorpusDeletedEntityCount", 1.0, "")], ["metric_id", "value", "snapshot"]
    ).write.parquet(str(path))

    with pytest.raises(ValueError, match="empty snapshot"):
        make_job(spark, path).execute_job()


def test_emission_failure_propagates(spark, tmp_path):
    path = tmp_path / "metrics"
    spark.createDataFrame(
        [("CorpusDeletedEntityCount", 1.0, "meta-places-place-run1")],
        ["metric_id", "value", "snapshot"],
    ).write.parquet(str(path))
    with patch(
        "overture_telemetry.corpus_load_telemetry_job.TelemetryEmitter"
    ) as emitter:
        emitter.return_value.record_dataframe.side_effect = RuntimeError("write failed")
        with pytest.raises(RuntimeError, match="write failed"):
            make_job(spark, path).execute_job()

"""Tests for AttributeCompletenessJob."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from overture_telemetry.attribute_completeness_job import (
    AttributeCompletenessJob,
    compute_completeness,
    compute_diff,
)

_JOB = "overture_telemetry.attribute_completeness_job"


class TestComputeCompleteness:
    """Tests for the compute_completeness function."""

    def test_all_filled(self, spark):
        """100% completeness when all attributes are non-null."""
        data = [("id1", "name1", "cat1"), ("id2", "name2", "cat2")]
        df = spark.createDataFrame(data, ["id", "names", "taxonomy"])

        results = compute_completeness(df)

        assert results["id"] == 100.0
        assert results["names"] == 100.0
        assert results["taxonomy"] == 100.0

    def test_partial_nulls(self, spark):
        """Correct percentage when some values are null."""
        data = [("id1", "name1"), ("id2", None), ("id3", "name3"), ("id4", None)]
        df = spark.createDataFrame(data, ["id", "names"])

        results = compute_completeness(df)

        assert results["id"] == 100.0
        assert results["names"] == 50.0

    def test_empty_strings_treated_as_missing(self, spark):
        """Empty strings count as missing."""
        data = [("id1", ""), ("id2", ""), ("id3", "value")]
        df = spark.createDataFrame(data, ["id", "names"])

        results = compute_completeness(df)

        assert results["names"] == pytest.approx(33.33, abs=0.01)

    def test_empty_list_treated_as_missing(self, spark):
        """'[]' string representation counts as missing."""
        data = [("id1", "[]"), ("id2", "[value]"), ("id3", "[]")]
        df = spark.createDataFrame(data, ["id", "websites"])

        results = compute_completeness(df)

        assert results["websites"] == pytest.approx(33.33, abs=0.01)

    def test_empty_dataframe_returns_empty(self, spark):
        """Empty DataFrame returns empty dict."""
        df = spark.createDataFrame([], "id string, names string")

        results = compute_completeness(df)

        assert results == {}

    def test_reports_all_columns(self, spark):
        """Reports completeness for every column in the DataFrame."""
        data = [("id1", "name1", None, "phone1"), ("id2", "name2", None, "phone2")]
        df = spark.createDataFrame(
            data, "id string, names string, emails string, phones string"
        )

        results = compute_completeness(df)

        assert set(results.keys()) == {"id", "names", "emails", "phones"}
        assert results["emails"] == 0.0


class TestReadPreviousCompleteness:
    """Tests for AttributeCompletenessJob._read_previous_completeness()."""

    def _job_with_spark(self, spark):
        job = AttributeCompletenessJob()
        job.spark = spark
        return job

    def test_queries_iceberg_table_for_environment(self):
        spark = MagicMock()
        spark.conf.get.return_value = "prod"
        spark.sql.return_value.collect.return_value = []
        job = self._job_with_spark(spark)

        result = job._read_previous_completeness(
            "feed_ingest",
            "IngestAttributeCompleteness",
            "meta-places",
            "place",
            "snap-2",
        )

        assert result is None
        sql, kwargs = spark.sql.call_args.args[0], spark.sql.call_args.kwargs
        assert sql.startswith(
            "SELECT sub_partition, value, snapshot FROM "
            "s3tables_catalog.pipeline_metrics.prod_pipeline_metrics WHERE"
        )
        # Only strictly-older snapshots are candidates.
        assert "snapshot < :current_snapshot" in sql
        assert "snapshot != :current_snapshot" not in sql
        # A dataset can hold several types; each diffs against its own history.
        assert "type = :data_type" in sql
        assert kwargs["args"] == {
            "stage": "feed_ingest",
            "metric_id": "IngestAttributeCompleteness",
            "dataset": "meta-places",
            "data_type": "place",
            "current_snapshot": "snap-2",
        }

    def test_picks_most_recent_previous_snapshot(self):
        spark = MagicMock()
        spark.conf.get.return_value = "dev"
        spark.sql.return_value.collect.return_value = [
            SimpleNamespace(sub_partition="name", value=80.0, snapshot="snap-1"),
            SimpleNamespace(sub_partition="name", value=90.0, snapshot="snap-2"),
            SimpleNamespace(sub_partition="email", value=50.0, snapshot="snap-2"),
        ]
        job = self._job_with_spark(spark)

        result = job._read_previous_completeness(
            "feed_ingest",
            "IngestAttributeCompleteness",
            "meta-places",
            "place",
            "snap-3",
        )

        assert job._previous_snapshot == "snap-2"
        assert result == {"name": 90.0, "email": 50.0}

    def test_unset_environment_raises(self):
        spark = MagicMock()
        spark.conf.get.return_value = None
        job = self._job_with_spark(spark)

        with pytest.raises(ValueError, match="spark.overture.metrics.environment"):
            job._read_previous_completeness(
                "feed_ingest", "M", "meta-places", "place", "s"
            )

    def test_query_failure_is_logged_and_returns_none(self):
        spark = MagicMock()
        spark.conf.get.return_value = "dev"
        spark.sql.side_effect = RuntimeError("no table")
        job = self._job_with_spark(spark)

        assert (
            job._read_previous_completeness(
                "feed_ingest", "M", "meta-places", "place", "s"
            )
            is None
        )
        assert "Failed to read previous completeness: no table" in str(
            job.result.messages
        )


class TestComputeDiff:
    """Tests for the compute_diff function."""

    def test_computes_diffs(self):
        current = {"id": 100.0, "names": 80.0, "emails": 50.0}
        previous = {"id": 100.0, "names": 75.0, "emails": 60.0}

        diffs = compute_diff(current, previous)

        assert diffs == {"id": 0.0, "names": 5.0, "emails": -10.0}

    def test_returns_none_when_no_previous(self):
        assert compute_diff({"id": 100.0}, None) is None

    def test_new_attribute_not_included_in_diff(self):
        diffs = compute_diff({"id": 100.0, "new_field": 50.0}, {"id": 100.0})

        assert diffs == {"id": 0.0}


class TestExecuteJob:
    """Tests for AttributeCompletenessJob.execute_job()."""

    def _job(self, spark, input_path):
        job = AttributeCompletenessJob()
        job.spark = spark
        job.result.params = {
            "input_path": str(input_path),
            "provider": "meta",
            "stage": "feed_ingest",
            "snapshot": "snap-2",
            "metric_id": "IngestAttributeCompleteness",
        }
        return job

    def _write_input(self, spark, path, rows):
        spark.createDataFrame(rows, "id string, names string").write.parquet(str(path))

    def test_emits_completeness_and_diff(self, spark, tmp_path):
        self._write_input(spark, tmp_path / "in", [("1", "a"), ("2", None)])
        job = self._job(spark, tmp_path / "in")

        def previous(*args):
            job._previous_snapshot = "snap-1"
            return {"names": 25.0}

        emitted = []
        with (
            patch.object(job, "_read_previous_completeness", side_effect=previous),
            patch(f"{_JOB}.TelemetryEmitter") as emitter,
        ):
            emitter.return_value.record_dataframe = lambda df: emitted.extend(
                df.collect()
            )
            job.execute_job()

        assert {
            (r.metric_id, r.sub_partition, r.value, r.baseline_snapshot)
            for r in emitted
        } == {
            ("IngestAttributeCompleteness", "id", 100.0, ""),
            ("IngestAttributeCompleteness", "names", 50.0, ""),
            ("IngestAttributeCompletenessDiff", "names", 25.0, "snap-1"),
        }
        assert {r.primary_partition for r in emitted} == {"meta-places"}

    @pytest.mark.parametrize(
        ("rows", "message"),
        [(None, "Failed to read input"), ([], "Input DataFrame is empty")],
    )
    def test_unusable_input_is_logged_and_skipped(self, spark, tmp_path, rows, message):
        if rows is not None:
            self._write_input(spark, tmp_path / "in", rows)
        job = self._job(spark, tmp_path / "in")

        with patch(f"{_JOB}.TelemetryEmitter") as emitter:
            job.execute_job()

        emitter.assert_not_called()
        assert message in str(job.result.messages)

    def test_emit_failure_is_logged(self, spark, tmp_path):
        self._write_input(spark, tmp_path / "in", [("1", "a")])
        job = self._job(spark, tmp_path / "in")

        with (
            patch.object(job, "_read_previous_completeness", return_value=None),
            patch(f"{_JOB}.TelemetryEmitter", side_effect=RuntimeError("boom")),
        ):
            job.execute_job()

        assert "Failed to emit attribute completeness metrics: boom" in str(
            job.result.messages
        )

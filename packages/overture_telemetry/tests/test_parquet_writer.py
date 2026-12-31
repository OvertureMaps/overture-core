"""Tests for the ParquetMetricsWriter."""

from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from overture_telemetry.record import METRIC_RECORD_SCHEMA
from overture_telemetry.writers.parquet import ParquetMetricsWriter


def metric_rows(spark: SparkSession, metric_id: str, values: list[float]):
    return spark.createDataFrame(
        [
            (
                metric_id,
                "feed_ingest",
                v,
                datetime(2026, 10, 13),
                "snap",
                "",
                "",
                "",
                "",
                f"p{i}",
                "",
                "",
            )
            for i, v in enumerate(values)
        ],
        schema=METRIC_RECORD_SCHEMA,
    )


class TestParquetMetricsWriter:
    def test_writes_under_metric_id_partition(self, spark: SparkSession, tmp_path):
        writer = ParquetMetricsWriter(str(tmp_path))
        writer.write(
            spark,
            metric_rows(spark, "ViolationCount", [3.0]),
            "feed_ingest",
            "ViolationCount",
            "snap",
        )

        assert (tmp_path / "metric_id=ViolationCount").is_dir()
        rows = spark.read.parquet(str(tmp_path)).collect()
        assert [(r.metric_id, r.value, r.snapshot) for r in rows] == [
            ("ViolationCount", 3.0, "snap")
        ]

    def test_metric_id_lives_only_in_the_path(self, spark: SparkSession, tmp_path):
        writer = ParquetMetricsWriter(str(tmp_path))
        writer.write(
            spark,
            metric_rows(spark, "ViolationCount", [3.0]),
            "feed_ingest",
            "ViolationCount",
            "snap",
        )

        file_schema = spark.read.parquet(
            str(tmp_path / "metric_id=ViolationCount")
        ).columns
        assert "metric_id" not in file_schema
        assert "snapshot" in file_schema

    def test_rewrite_replaces_only_that_metric(self, spark: SparkSession, tmp_path):
        writer = ParquetMetricsWriter(str(tmp_path))
        writer.write(spark, metric_rows(spark, "A", [1.0, 2.0]), "s", "A", "snap")
        writer.write(spark, metric_rows(spark, "B", [5.0]), "s", "B", "snap")
        writer.write(spark, metric_rows(spark, "A", [9.0]), "s", "A", "snap")

        rows = spark.read.parquet(str(tmp_path)).collect()
        assert sorted((r.metric_id, r.value) for r in rows) == [("A", 9.0), ("B", 5.0)]


class TestWriteAll:
    def test_one_folder_per_metric_id(self, spark: SparkSession, tmp_path):
        writer = ParquetMetricsWriter(str(tmp_path))
        writer.write_all(
            metric_rows(spark, "A_count", [1.0]).union(
                metric_rows(spark, "A_percentage", [50.0, 60.0])
            )
        )

        for metric_id in ["A_count", "A_percentage"]:
            folder = tmp_path / f"metric_id={metric_id}"
            assert len(list(folder.glob("*.parquet"))) == 1
            assert "metric_id" not in spark.read.parquet(str(folder)).columns
        rows = spark.read.parquet(str(tmp_path)).collect()
        assert sorted((r.metric_id, r.value) for r in rows) == [
            ("A_count", 1.0),
            ("A_percentage", 50.0),
            ("A_percentage", 60.0),
        ]

    def test_rewrite_keeps_other_metric_folders(self, spark: SparkSession, tmp_path):
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
        writer = ParquetMetricsWriter(str(tmp_path))
        writer.write(spark, metric_rows(spark, "Other", [7.0]), "s", "Other", "snap")
        writer.write_all(metric_rows(spark, "A", [1.0, 2.0]))
        writer.write_all(metric_rows(spark, "A", [9.0]))

        rows = spark.read.parquet(str(tmp_path)).collect()
        assert sorted((r.metric_id, r.value) for r in rows) == [
            ("A", 9.0),
            ("Other", 7.0),
        ]

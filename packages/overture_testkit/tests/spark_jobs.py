"""Tiny SparkSedonaJob subclasses the Spark integration tests run as stages."""

from __future__ import annotations

import socket

from overture_spark.job import SparkSedonaJob


class PointsJob(SparkSedonaJob):
    """Buffers the points inside the test area, with a mix of column types."""

    def execute_job(self) -> None:
        points = self.spark.read.parquet(self.get_param("input_uri"))
        points = self.apply_test_area_filter(points, "geometry", is_wkb=True)
        scale = float(self.get_param("scale", 1.0, is_required=False))
        # A Python UDF needs Python workers running the driver's interpreter.
        self.spark.udf.register("litmus_title", lambda text: text.title())
        points.selectExpr(
            "id",
            "litmus_title(name) AS name",
            f"score * {scale} AS score",
            "ST_Buffer(ST_GeomFromWKB(geometry), 0.5, false, 'quad_segs=2') AS geometry",
            "geometry AS wkb",
            "tags",
            "map('score', score) AS attrs",
            "array(named_struct('resource', 'signal', 'score', score), "
            f"named_struct('resource', 'feed', 'score', score * {scale})) AS sources",
            "current_timestamp() AS updated",
            "named_struct('seen', timestamp '2026-01-02 03:04:05', 'day', date '2026-01-02') AS meta",
        ).write.mode("overwrite").parquet(self.get_param("output_uri"))


class SummaryJob(SparkSedonaJob):
    """Summarizes an upstream output as JSON."""

    def execute_job(self) -> None:
        df = self.spark.read.parquet(self.get_param("input_uri"))
        df.selectExpr("count(*) AS n", "round(sum(score), 3) AS total").coalesce(
            1
        ).write.mode("overwrite").json(self.get_param("output_uri"))


class Boto3ListingJob(SparkSedonaJob):
    """Lists the input fixture with boto3, which only works against loopback S3."""

    def execute_job(self) -> None:
        import boto3

        bucket, _, prefix = (
            self.get_param("input_uri").split("://", 1)[1].partition("/")
        )
        listed = boto3.client("s3").list_objects_v2(Bucket=bucket, Prefix=prefix)
        names = [item["Key"].rsplit("/", 1)[-1] for item in listed.get("Contents", [])]
        self.spark.createDataFrame(
            [(sum(name.endswith(".parquet") for name in names), "_SUCCESS" in names)],
            "parquet_files int, success boolean",
        ).write.mode("overwrite").parquet(self.get_param("output_uri"))


class BundleStatusJob(SparkSedonaJob):
    """Reads a bundle's own metadata.json, success marker and data/."""

    def execute_job(self) -> None:
        from overture_spark.hadoop_fs import list_files

        bundle = self.get_param("bundle_uri").rstrip("/")
        metadata = self.spark.read.option("multiLine", "true").json(
            f"{bundle}/metadata.json"
        )
        rows = self.spark.read.parquet(f"{bundle}/data").count()
        complete = any(
            path.rstrip("/").endswith("/success")
            for path in list_files(self.spark, bundle)
        )
        metadata.selectExpr(
            "bundle_type",
            "status",
            f"{rows} AS rows",
            f"{str(complete).lower()} AS complete",
        ).write.mode("overwrite").parquet(self.get_param("output_uri"))


class BundleWriterJob(SparkSedonaJob):
    """Writes a bundle the production way: data/ and a success marker."""

    def execute_job(self) -> None:
        from overture_spark.hadoop_fs import write_text

        base = self.get_param("output_base_uri").rstrip("/")
        points = self.spark.read.parquet(self.get_param("input_uri"))
        points.selectExpr("id", "name", "score").write.mode("overwrite").parquet(
            self.get_param("output_data_uri")
        )
        write_text(self.spark, f"{base}/success", "")


class PlaceNamesJob(SparkSedonaJob):
    """Reads an extracted Overture places dataset: names and points."""

    def execute_job(self) -> None:
        places = self.spark.read.parquet(self.get_param("input_uri"))
        places.selectExpr(
            "id",
            "names.primary AS name",
            "ST_AsText(ST_GeomFromWKB(geometry)) AS point",
        ).write.mode("overwrite").parquet(self.get_param("output_uri"))


class FailingJob(SparkSedonaJob):
    def execute_job(self) -> None:
        self.log("checking input")
        raise ValueError("bad input")


class OutboundJob(SparkSedonaJob):
    def execute_job(self) -> None:
        socket.create_connection(("203.0.113.10", 443), timeout=1)


class HardcodedS3Job(SparkSedonaJob):
    def execute_job(self) -> None:
        self.spark.read.parquet("s3://overture-not-a-real-bucket/release/").count()

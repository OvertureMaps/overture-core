"""Tests for Athena DDL generation and S3 Hive partition discovery."""

import pytest

from overture_core.cloud.aws.athena import (
    arrow_type_to_athena,
    discover_existing_partitions,
    extract_partition_columns,
    find_parquet_children,
    find_parquet_key,
    generate_batch_add_partition_ddl,
    generate_create_table_ddl,
)

pa = pytest.importorskip("pyarrow")

BUCKET = "bkt"


@pytest.mark.parametrize(
    ("dtype", "athena"),
    [
        (pa.bool_(), "boolean"),
        (pa.int32(), "int"),
        (pa.int64(), "bigint"),
        (pa.float32(), "float"),
        (pa.float64(), "double"),
        (pa.string(), "string"),
        (pa.decimal128(10, 2), "decimal(10, 2)"),
        (pa.date32(), "date"),
        (
            pa.struct([pa.field("x", pa.string()), pa.field("y", pa.int32())]),
            "struct<`x`:string,`y`:int>",
        ),
        (pa.list_(pa.string()), "array<string>"),
        (pa.map_(pa.string(), pa.int64()), "map<string,bigint>"),
        (pa.duration("us"), "string"),
    ],
)
def test_arrow_type_to_athena(dtype, athena: str) -> None:
    assert arrow_type_to_athena(dtype) == athena


def test_extract_partition_columns_dedupes_in_path_order() -> None:
    key = "base/run=1/nested/run=1/theme=places/file.parquet"
    assert extract_partition_columns("base", key) == ["run", "theme"]


def test_create_table_ddl_declares_partition_columns_separately() -> None:
    schema = pa.schema([("id", pa.string()), ("run", pa.string())])
    ddl = generate_create_table_ddl("db", "t", schema, "s3://bkt/x", ["run"])
    assert "`id` string" in ddl
    assert "`run` string" not in ddl.split("PARTITIONED BY")[0]
    assert "PARTITIONED BY (\n    `run` string\n)" in ddl
    assert ddl.endswith("LOCATION 's3://bkt/x'")


def test_batch_add_partition_ddl_lists_each_partition() -> None:
    ddl = generate_batch_add_partition_ddl(
        "db",
        "t",
        [
            ({"run": "r1", "theme": "a"}, "s3://bkt/r1/a"),
            ({"run": "r2", "theme": "b"}, "s3://bkt/r2/b"),
        ],
    )
    assert ddl == (
        "ALTER TABLE db.t\nADD\n"
        "PARTITION (run='r1', theme='a') LOCATION 's3://bkt/r1/a'\n"
        "PARTITION (run='r2', theme='b') LOCATION 's3://bkt/r2/b'"
    )


class TestS3Walks:
    @pytest.fixture()
    def s3(self, moto_s3):
        moto_s3.create_bucket(Bucket=BUCKET)
        for key in (
            "root/run=r1/theme=a/part.parquet",
            "root/run=r1/theme=b/part.parquet",
            "root/run=r2/theme=a/part.parquet",
            "root/run=r2/notes.txt",
            "root/.hidden/part.parquet",
            "other/part.parquet",
        ):
            moto_s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")
        return moto_s3

    def test_find_parquet_key_returns_first_parquet(self, s3) -> None:
        assert find_parquet_key(BUCKET, "root/run=r1", client=s3) == (
            "root/run=r1/theme=a/part.parquet"
        )

    def test_find_parquet_key_raises_without_parquet(self, s3) -> None:
        with pytest.raises(FileNotFoundError):
            find_parquet_key(BUCKET, "root/run=r2/notes.txt", client=s3)

    def test_discover_existing_partitions_returns_leaves_with_all_columns(
        self, s3
    ) -> None:
        found = discover_existing_partitions(
            BUCKET, "root", ["run", "theme"], client=s3
        )
        assert sorted(found, key=lambda item: item[1]) == [
            ({"run": "r1", "theme": "a"}, f"s3://{BUCKET}/root/run=r1/theme=a"),
            ({"run": "r1", "theme": "b"}, f"s3://{BUCKET}/root/run=r1/theme=b"),
            ({"run": "r2", "theme": "a"}, f"s3://{BUCKET}/root/run=r2/theme=a"),
        ]

    def test_discover_existing_partitions_accepts_s3_uri(self, s3) -> None:
        found = discover_existing_partitions(
            BUCKET, f"s3://{BUCKET}/root", ["run", "theme"], client=s3
        )
        assert len(found) == 3
        assert {values["run"] for values, _ in found} == {"r1", "r2"}

    def test_discover_existing_partitions_empty_without_columns(self, s3) -> None:
        assert discover_existing_partitions(BUCKET, "root", [], client=s3) == []

    def test_find_parquet_children_lists_dirs_with_parquet(self, s3) -> None:
        assert find_parquet_children(BUCKET, "root", client=s3) == ["run=r1", "run=r2"]

    def test_empty_prefix_walks_the_bucket_root(self, s3) -> None:
        assert find_parquet_children(BUCKET, "", client=s3) == ["other", "root"]
        found = discover_existing_partitions(BUCKET, "", ["run", "theme"], client=s3)
        assert len(found) == 3
        assert {values["run"] for values, _ in found} == {"r1", "r2"}

    def test_overlapping_leaves_raise(self, s3) -> None:
        with pytest.raises(ValueError, match="not unique"):
            discover_existing_partitions(BUCKET, "root", ["run"], client=s3)


class TestSqlEscaping:
    def test_partition_values_and_location_are_quoted(self) -> None:
        ddl = generate_batch_add_partition_ddl(
            "db", "t", [({"theme": "O'Brien"}, "s3://bkt/it's")]
        )
        assert ddl.endswith("PARTITION (theme='O''Brien') LOCATION 's3://bkt/it''s'")

    def test_identifiers_must_be_plain(self) -> None:
        with pytest.raises(ValueError, match="table name"):
            generate_batch_add_partition_ddl(
                "db", "my table", [({"run": "r"}, "s3://x")]
            )
        with pytest.raises(ValueError, match="partition column"):
            generate_create_table_ddl(
                "db", "t", pa.schema([("a", pa.string())]), "s3://x", ["bad-key"]
            )


class TestUnsupportedTypes:
    def test_uint64_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="uint64"):
            arrow_type_to_athena(pa.uint64())

    def test_uint32_fits_bigint(self) -> None:
        assert arrow_type_to_athena(pa.uint32()) == "bigint"

    def test_decimal_precision_over_38_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="maximum of 38"):
            arrow_type_to_athena(pa.decimal256(40, 2))

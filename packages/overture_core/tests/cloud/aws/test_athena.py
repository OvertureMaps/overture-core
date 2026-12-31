"""Tests for Athena DDL generation and S3 Hive partition discovery."""

import io
from unittest.mock import MagicMock, patch

import pytest

from overture_core.cloud.aws.athena import (
    arrow_type_to_athena,
    discover_existing_partitions,
    extract_partition_columns,
    find_parquet_children,
    find_parquet_key,
    generate_batch_add_partition_ddl,
    generate_create_table_ddl,
    get_workgroup_output_location,
    read_parquet_schema,
    run_query,
    sample_parquet_schema,
    unload_to_parquet,
)
from overture_core.cloud.aws.object import read_parquet_prefix_table

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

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


def _parquet_bytes(table) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


class TestParquetObjects:
    @pytest.fixture()
    def s3(self, moto_s3):
        moto_s3.create_bucket(Bucket=BUCKET)
        return moto_s3

    def test_find_parquet_key_skips_empty_objects_on_request(self, s3) -> None:
        s3.put_object(Bucket=BUCKET, Key="p/a.parquet", Body=b"")
        s3.put_object(Bucket=BUCKET, Key="p/b.parquet", Body=b"x")
        assert find_parquet_key(BUCKET, "p", client=s3) == "p/a.parquet"
        found = find_parquet_key(BUCKET, "p", skip_empty=True, client=s3)
        assert found == "p/b.parquet"

    @pytest.mark.parametrize("columns", [1, 3000])
    def test_read_parquet_schema_from_footer(self, s3, columns: int) -> None:
        # 3000 columns make a footer larger than the first ranged read.
        table = pa.table({f"column_{i}": [1] for i in range(columns)})
        s3.put_object(Bucket=BUCKET, Key="t.parquet", Body=_parquet_bytes(table))
        assert read_parquet_schema(BUCKET, "t.parquet", client=s3) == table.schema

    @pytest.mark.parametrize("body", [b"", b"short", b"not a parquet file at all"])
    def test_read_parquet_schema_rejects_other_files(self, s3, body: bytes) -> None:
        s3.put_object(Bucket=BUCKET, Key="bad", Body=body)
        with pytest.raises(ValueError, match="not a Parquet file"):
            read_parquet_schema(BUCKET, "bad", client=s3)

    def test_sample_parquet_schema_unifies_leaves(self, s3) -> None:
        for key, table in (
            ("r/a/x.parquet", pa.table({"id": [1]})),
            ("r/b/x.parquet", pa.table({"name": ["n"]})),
        ):
            s3.put_object(Bucket=BUCKET, Key=key, Body=_parquet_bytes(table))
        schema = sample_parquet_schema(BUCKET, "r", client=s3)
        assert sorted(schema.names) == ["id", "name"]

    def test_read_parquet_prefix_table_reads_suffixless_output(self, s3) -> None:
        body = _parquet_bytes(pa.table({"id": [1]}))
        s3.put_object(Bucket=BUCKET, Key="out/20260101_abc", Body=body)
        s3.put_object(Bucket=BUCKET, Key="out/sub/", Body=b"")
        s3.put_object(Bucket=BUCKET, Key="out/empty", Body=b"")
        uri = f"s3://{BUCKET}/out"
        assert read_parquet_prefix_table(uri, client=s3) is None
        table = read_parquet_prefix_table(uri, suffix="", client=s3)
        assert table is not None
        assert table.to_pylist() == [{"id": 1}]


def _athena(*states: str) -> MagicMock:
    athena = MagicMock()
    athena.start_query_execution.return_value = {"QueryExecutionId": "q1"}
    athena.get_query_execution.side_effect = [
        {"QueryExecution": {"Status": {"State": s, "StateChangeReason": "why"}}}
        for s in states
    ]
    return athena


class TestRunQuery:
    def test_polls_until_success(self) -> None:
        athena = _athena("QUEUED", "RUNNING", "SUCCEEDED")
        execution_id = run_query(
            "select ?",
            database="db",
            params=["'a'"],
            output_location="s3://bkt/results/",
            poll_seconds=0,
            client=athena,
        )
        assert execution_id == "q1"
        athena.start_query_execution.assert_called_once_with(
            QueryString="select ?",
            WorkGroup="primary",
            QueryExecutionContext={"Database": "db"},
            ExecutionParameters=["'a'"],
            ResultConfiguration={"OutputLocation": "s3://bkt/results/"},
        )
        athena.stop_query_execution.assert_not_called()

    @pytest.mark.parametrize("state", ["FAILED", "CANCELLED"])
    def test_terminal_failure_raises_without_cancel(self, state: str) -> None:
        athena = _athena(state)
        with pytest.raises(RuntimeError, match=f"{state}: why"):
            run_query("select 1", client=athena)
        athena.stop_query_execution.assert_not_called()

    def test_timeout_cancels(self) -> None:
        athena = _athena("RUNNING")
        athena.stop_query_execution.side_effect = RuntimeError("denied")
        with pytest.raises(TimeoutError):
            run_query("select 1", timeout_seconds=0, client=athena)
        athena.stop_query_execution.assert_called_once_with(QueryExecutionId="q1")

    def test_poll_sleep_stops_at_timeout(self) -> None:
        athena = _athena("RUNNING", "RUNNING")
        with patch("overture_core.cloud.aws.athena.time") as clock:
            clock.monotonic.side_effect = [0.0, 0.0, 1.0]
            with pytest.raises(TimeoutError):
                run_query("select 1", timeout_seconds=1, poll_seconds=60, client=athena)
        clock.sleep.assert_called_once_with(1.0)

    def test_interrupt_cancels(self) -> None:
        athena = _athena()
        athena.get_query_execution.side_effect = KeyboardInterrupt
        with pytest.raises(KeyboardInterrupt):
            run_query("select 1", client=athena)
        athena.stop_query_execution.assert_called_once_with(QueryExecutionId="q1")

    def test_unload_wraps_and_quotes(self) -> None:
        athena = _athena("SUCCEEDED")
        unload_to_parquet("select 1;\n", "s3://bkt/it's/", client=athena)
        assert athena.start_query_execution.call_args.kwargs["QueryString"] == (
            "UNLOAD (\nselect 1\n)\nTO 's3://bkt/it''s/'\n"
            "WITH (format = 'PARQUET', compression = 'ZSTD')"
        )


@pytest.mark.parametrize(
    ("configuration", "expected"),
    [
        ({"ResultConfiguration": {"OutputLocation": "s3://bkt/r/"}}, "s3://bkt/r/"),
        ({}, None),
    ],
)
def test_get_workgroup_output_location(configuration, expected: str | None) -> None:
    athena = MagicMock()
    athena.get_work_group.return_value = {"WorkGroup": {"Configuration": configuration}}
    assert get_workgroup_output_location("wg", client=athena) == expected
    athena.get_work_group.assert_called_once_with(WorkGroup="wg")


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

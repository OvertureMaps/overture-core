"""Tests for temporary Glue tables over Parquet data."""

from unittest.mock import MagicMock

import pytest

from overture_core.cloud.aws.athena import arrow_type_to_athena, arrow_type_to_glue
from overture_core.cloud.aws.glue import build_glue_table_input, temporary_glue_tables

pa = pytest.importorskip("pyarrow")


def test_glue_types_keep_small_ints_and_bare_struct_names() -> None:
    dtype = pa.list_(pa.struct([("a", pa.int8()), ("b", pa.int16())]))
    assert arrow_type_to_glue(dtype) == "array<struct<a:tinyint,b:smallint>>"
    assert arrow_type_to_athena(dtype) == "array<struct<`a`:int,`b`:int>>"


@pytest.mark.parametrize(
    ("dtype", "glue"),
    [
        (pa.dictionary(pa.int32(), pa.string()), "string"),
        (pa.list_(pa.float64(), 2), "array<double>"),
        (pa.binary(16), "binary"),
    ],
)
def test_glue_types_map_storage_variants(dtype, glue: str) -> None:
    assert arrow_type_to_glue(dtype) == glue


def test_glue_types_reject_unsupported_types() -> None:
    with pytest.raises(ValueError, match="No Glue column type"):
        arrow_type_to_glue(pa.list_(pa.duration("us")))


def test_glue_types_reject_unsafe_struct_names() -> None:
    with pytest.raises(ValueError, match="struct field"):
        arrow_type_to_glue(pa.struct([("a:int,b", pa.string())]))


def test_table_input_declares_included_columns() -> None:
    schema = pa.schema([("id", pa.string()), ("n", pa.int64()), ("x", pa.bool_())])
    table = build_glue_table_input(
        "t", "s3://bkt/data", schema, include_columns=["id", "n", "absent"]
    )
    descriptor = table["StorageDescriptor"]
    assert descriptor["Columns"] == [
        {"Name": "id", "Type": "string"},
        {"Name": "n", "Type": "bigint"},
    ]
    assert descriptor["Location"] == "s3://bkt/data/"


def test_table_input_needs_a_column() -> None:
    with pytest.raises(ValueError, match="No columns"):
        build_glue_table_input("t", "s3://bkt/data", pa.schema([]))


class TestTemporaryTables:
    def test_deletes_tables_when_the_block_raises(self) -> None:
        glue = MagicMock()
        with pytest.raises(KeyError):
            with temporary_glue_tables(
                "db", [{"Name": "a"}, {"Name": "b"}], client=glue
            ) as names:
                assert names == ["db.a", "db.b"]
                raise KeyError("boom")
        assert [c.kwargs["Name"] for c in glue.delete_table.call_args_list] == [
            "a",
            "b",
        ]

    def test_partial_create_deletes_only_what_was_created(self) -> None:
        glue = MagicMock()
        glue.create_table.side_effect = [None, RuntimeError("exists")]
        with pytest.raises(RuntimeError, match="exists"):
            with temporary_glue_tables(
                "db", [{"Name": "a"}, {"Name": "b"}], client=glue
            ):
                pytest.fail("block must not run")
        glue.delete_table.assert_called_once_with(DatabaseName="db", Name="a")

    def test_delete_failure_is_not_raised(self) -> None:
        glue = MagicMock()
        glue.delete_table.side_effect = RuntimeError("denied")
        with temporary_glue_tables("db", [{"Name": "a"}], client=glue):
            pass

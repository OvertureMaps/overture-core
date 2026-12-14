"""hadoop_fs goes through Spark's Hadoop FileSystem, exercised here on local paths."""

from __future__ import annotations

import re
from pathlib import Path
from unittest.mock import MagicMock, call

import pytest

from overture_spark.hadoop_fs import (
    copy_local_file,
    delete_prefix,
    file_size,
    list_files,
    normalize_s3_uri,
    read_json,
    read_text,
    to_s3a,
    write_text,
)

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

needs_spark = pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("s3://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("s3a://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("file:///tmp/x", "file:///tmp/x"),
        ("/tmp/x", "/tmp/x"),
        ("prefix/s3://bkt/tmp/x", "prefix/s3://bkt/tmp/x"),
    ],
)
def test_to_s3a(uri: str, expected: str):
    assert to_s3a(uri) == expected


@pytest.fixture(scope="module")
def spark():
    from overture_spark import SparkPlatform, getSparkSedonaSession

    session = getSparkSedonaSession(
        spark_platform=SparkPlatform.LOCAL, app_name="HadoopFs"
    )
    yield session
    session.stop()


def _rel(uris: list[str], root: Path) -> list[str]:
    return [u.split(f"/{root.name}/", 1)[1] for u in uris]


@pytest.mark.spark
@needs_spark
def test_read_text(spark, tmp_path: Path):
    f = tmp_path / "inputs.json"
    f.write_text('{"address": ["s3://b/ü"]}', encoding="utf-8")

    assert read_text(spark, str(f)) == '{"address": ["s3://b/ü"]}'


@pytest.mark.spark
@needs_spark
def test_read_text_larger_than_copy_buffer(spark, tmp_path: Path):
    text = "ü" * 100_000  # 200,000 bytes, several 64 KiB copyBytes chunks
    f = tmp_path / "big.txt"
    f.write_text(text, encoding="utf-8")

    assert read_text(spark, str(f)) == text


@pytest.mark.spark
@needs_spark
def test_read_json(spark, tmp_path: Path):
    f = tmp_path / "doc.json"
    f.write_text('{"k": [1, 2], "ü": "v"}', encoding="utf-8")

    assert read_json(spark, str(f)) == {"k": [1, 2], "ü": "v"}


def test_read_json_parses_read_text(monkeypatch):
    monkeypatch.setattr(
        "overture_spark.hadoop_fs.read_text", lambda spark, uri: '{"uri": "%s"}' % uri
    )

    assert read_json(None, "s3://b/k.json") == {  # ty: ignore[invalid-argument-type]
        "uri": "s3://b/k.json"
    }


@pytest.mark.spark
@needs_spark
def test_file_size_in_bytes(spark, tmp_path: Path):
    f = tmp_path / "input.txt"
    f.write_text("ü", encoding="utf-8")

    assert file_size(spark, str(f)) == 2


@pytest.mark.spark
@needs_spark
def test_copy_local_file(spark, tmp_path: Path):
    source = tmp_path / "source"
    dest = tmp_path / "dest"
    source.write_bytes(b"\xff\x00\x01")
    dest.write_bytes(b"longer original")

    copy_local_file(spark, str(source), str(dest))

    assert dest.read_bytes() == b"\xff\x00\x01"
    assert source.read_bytes() == b"\xff\x00\x01"


@pytest.mark.spark
@needs_spark
def test_copy_local_file_resolves_relative_path_from_python_working_directory(
    spark, tmp_path: Path, monkeypatch
):
    source = tmp_path / "source file"
    dest = tmp_path / "dest"
    source.write_bytes(b"contents")
    monkeypatch.chdir(tmp_path)

    copy_local_file(spark, "source file", str(dest))

    assert dest.read_bytes() == b"contents"


@pytest.mark.parametrize("source_kind", ["missing", "directory"])
def test_copy_local_file_rejects_non_files(tmp_path: Path, source_kind: str):
    source = tmp_path / "source"
    if source_kind == "directory":
        source.mkdir()

    with pytest.raises(
        FileNotFoundError, match=re.escape(f"No local file at {source}")
    ):
        copy_local_file(None, str(source), str(tmp_path / "dest"))  # ty: ignore[invalid-argument-type]


def test_copy_local_file_uses_s3a_destination(tmp_path: Path):
    spark = MagicMock(name="spark")
    destination_path = MagicMock(name="destination path")
    local_file = tmp_path / "source"
    local_file.write_bytes(b"contents")
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
    hadoop_path.side_effect = [destination_path, "local source path"]

    copy_local_file(spark, str(local_file), "s3://bkt/tmp/x")

    assert hadoop_path.call_args_list == [
        call("s3a://bkt/tmp/x"),
        call(str(local_file)),
    ]
    destination_path.getFileSystem.return_value.copyFromLocalFile.assert_called_once_with(
        False, True, "local source path", destination_path
    )


@pytest.mark.spark
@needs_spark
def test_write_text_round_trips(spark, tmp_path: Path):
    f = tmp_path / "config.json"

    write_text(spark, str(f), '{"address": ["s3://b/ü"]}')

    assert f.read_text(encoding="utf-8") == '{"address": ["s3://b/ü"]}'
    assert read_text(spark, str(f)) == '{"address": ["s3://b/ü"]}'


@pytest.mark.spark
@needs_spark
def test_write_text_overwrites(spark, tmp_path: Path):
    f = tmp_path / "marker"
    f.write_text("a much longer original", encoding="utf-8")

    write_text(spark, str(f), "new")

    assert read_text(spark, str(f)) == "new"


@pytest.mark.spark
@needs_spark
def test_write_text_unencodable_leaves_file_intact(spark, tmp_path: Path):
    f = tmp_path / "config.json"
    f.write_text("original", encoding="utf-8")

    with pytest.raises(UnicodeEncodeError):
        write_text(spark, str(f), "\ud800")

    assert f.read_text(encoding="utf-8") == "original"


@pytest.mark.spark
@needs_spark
def test_write_text_creates_parents(spark, tmp_path: Path):
    f = tmp_path / "a" / "b" / "_DONE"

    write_text(spark, str(f), "")

    assert f.exists()
    assert read_text(spark, str(f)) == ""


@pytest.mark.spark
@needs_spark
def test_list_files_is_recursive_and_sorted(spark, tmp_path: Path):
    for rel in ["b/part-1.parquet", "a/x/part-0.parquet", "_SUCCESS"]:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(b"")

    files = list_files(spark, str(tmp_path))

    assert all(f.startswith("file:") for f in files)
    assert _rel(files, tmp_path) == [
        "_SUCCESS",
        "a/x/part-0.parquet",
        "b/part-1.parquet",
    ]


@pytest.mark.spark
@needs_spark
def test_list_files_missing_path_is_empty(spark, tmp_path: Path):
    assert list_files(spark, str(tmp_path / "nope")) == []


@pytest.mark.spark
@needs_spark
def test_delete_prefix_is_recursive_and_tolerates_missing(spark, tmp_path: Path):
    (tmp_path / "x" / "y").mkdir(parents=True)
    (tmp_path / "x" / "y" / "f").write_bytes(b"")
    (tmp_path / "x2").mkdir()
    (tmp_path / "x2" / "f").write_bytes(b"")
    (tmp_path / "keep").write_bytes(b"")

    delete_prefix(spark, str(tmp_path / "x"))
    delete_prefix(spark, str(tmp_path / "x"))

    assert sorted(p.name for p in tmp_path.iterdir()) == ["keep", "x2"]
    assert (tmp_path / "x2" / "f").exists()


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("s3://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("s3a://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("file:///tmp/x", "file:///tmp/x"),
    ],
)
def test_normalize_s3_uri(uri, expected):
    assert normalize_s3_uri(uri) == expected


@pytest.mark.parametrize(
    "op",
    [
        read_text,
        file_size,
        list_files,
        delete_prefix,
        lambda s, u: write_text(s, u, ""),
    ],
)
@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("s3://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("s3a://bkt/tmp/x", "s3a://bkt/tmp/x"),
        ("/tmp/x", "/tmp/x"),
    ],
)
def test_s3_uris_use_s3a(op, uri, expected):
    spark = MagicMock(name="spark")
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
    # A missing path, so list_files returns without iterating the mock.
    hadoop_path.return_value.getFileSystem.return_value.exists.return_value = False

    op(spark, uri)

    hadoop_path.assert_called_once_with(expected)

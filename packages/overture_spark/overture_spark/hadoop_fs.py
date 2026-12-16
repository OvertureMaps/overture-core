"""Driver-side file operations through Spark's Hadoop FileSystem.

These use whatever credentials S3A is configured with on the Spark platform.
On Wherobots, S3A is the only client that gets the bucket's role.

``s3://`` URIs are read as ``s3a://``; other URIs, including local paths, go to
whichever Hadoop FileSystem handles their scheme. Keep text reads and writes
small: py4j copies their contents through the driver. For Python clients on
workers, see :mod:`overture_spark.s3`.
"""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

__all__ = [
    "copy_local_file",
    "delete_prefix",
    "file_size",
    "list_files",
    "read_json",
    "read_text",
    "to_s3a",
    "write_text",
]


def to_s3a(uri: str) -> str:
    """Convert a leading S3 URI scheme to S3A.

    Args:
        uri: The URI or local path to convert.

    Returns:
        The URI with a leading ``s3://`` replaced by ``s3a://``.
        Other schemes and local paths are unchanged.
    """
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def normalize_s3_uri(uri: str) -> str:
    """Normalize an S3 URI to the S3A scheme used by Spark Hadoop.

    Args:
        uri: Local or Hadoop-qualified URI.

    Returns:
        The URI unchanged, or converted from ``s3://`` to ``s3a://``.
    """
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def _jvm(spark: SparkSession) -> Any:
    return cast("Any", spark._jvm)


def _path_and_fs(spark: SparkSession, uri: str) -> tuple[Any, Any]:
    uri = to_s3a(uri)
    path = _jvm(spark).org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(cast("Any", spark._jsc).hadoopConfiguration())


def read_text(spark: SparkSession, uri: str) -> str:
    """The file at ``uri``, decoded as UTF-8.

    A missing file raises py4j's ``Py4JJavaError`` wrapping
    ``java.io.FileNotFoundException``.
    """
    path, fs = _path_and_fs(spark, uri)
    jvm = _jvm(spark)
    buf = jvm.java.io.ByteArrayOutputStream()
    # close=True closes both streams, including on failure.
    jvm.org.apache.hadoop.io.IOUtils.copyBytes(fs.open(path), buf, 65536, True)
    return cast("str", buf.toString("UTF-8"))


def read_json(spark: SparkSession, uri: str) -> Any:
    """The JSON document at ``uri``, parsed. Errors as in `read_text`."""
    return json.loads(read_text(spark, uri))


def file_size(spark: SparkSession, uri: str) -> int:
    """Return the length of the file at ``uri`` in bytes.

    A missing path raises py4j's ``Py4JJavaError`` wrapping
    ``java.io.FileNotFoundException``. For a directory, the returned length
    depends on the Hadoop FileSystem and does not represent its contents.
    """
    path, fs = _path_and_fs(spark, uri)
    return cast("int", fs.getFileStatus(path).getLen())


def copy_local_file(spark: SparkSession, local_path: str, uri: str) -> None:
    """Copy a local file to the destination path ``uri``, replacing any file there.

    A relative ``local_path`` is resolved against the driver's working
    directory. If ``uri`` is an existing directory, Hadoop copies the file
    inside it rather than replacing the directory.

    A missing path or directory raises ``FileNotFoundError``.
    """
    local_path = os.path.abspath(local_path)
    if not os.path.isfile(local_path):
        raise FileNotFoundError(f"No local file at {local_path}")
    path, fs = _path_and_fs(spark, uri)
    source = _jvm(spark).org.apache.hadoop.fs.Path(local_path)
    fs.copyFromLocalFile(False, True, source, path)


def write_text(spark: SparkSession, uri: str, text: str) -> None:
    """Write ``text`` to ``uri`` as UTF-8, replacing any file there.

    Missing parent directories are created.
    """
    # Encode before create: create truncates, so a bad string mustn't reach it.
    data = bytearray(text.encode("utf-8"))
    path, fs = _path_and_fs(spark, uri)
    out = fs.create(path, True)
    try:
        out.write(data)
    finally:
        out.close()


def list_files(spark: SparkSession, uri: str) -> list[str]:
    """Sorted URIs of every file under ``uri``; empty if it doesn't exist.

    URIs are Hadoop-qualified: ``s3://b/p`` lists ``s3a://b/p/...`` and
    ``/tmp/x`` lists ``file:/tmp/x/...``. If ``uri`` is a file, the result is
    just that file.
    """
    path, fs = _path_and_fs(spark, uri)
    if not fs.exists(path):
        return []
    files = []
    it = fs.listFiles(path, True)
    while it.hasNext():
        files.append(it.next().getPath().toString())
    return sorted(files)


def delete_prefix(spark: SparkSession, uri: str) -> None:
    """Delete ``uri`` and everything under it; a no-op if it doesn't exist.

    This deletes a path, not a string prefix: ``s3://b/tmp/run`` removes
    ``tmp/run`` and everything under ``tmp/run/``, not ``tmp/run-2/``.

    On S3A, removing the last object under a parent creates an empty directory
    marker for the parent (a zero-byte ``parent/`` object), so the parent
    still exists afterwards.
    """
    path, fs = _path_and_fs(spark, uri)
    fs.delete(path, True)

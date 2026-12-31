"""Temporary Glue catalog tables over existing Parquet data.

`build_glue_table_input` needs pyarrow, which is not a base dependency.
"""

from __future__ import annotations

import logging
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import boto3

from overture_core.cloud.aws.athena import arrow_type_to_glue, check_identifier
from overture_core.cloud.aws.core import get_region
from overture_core.cloud.aws.object import parse_s3_uri

if TYPE_CHECKING:
    import pyarrow as pa

logger = logging.getLogger(__name__)


def build_glue_table_input(
    table_name: str,
    s3_uri: str,
    schema: pa.Schema,
    *,
    include_columns: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Build a Glue ``TableInput`` for Parquet files under an S3 prefix.

    Args:
        table_name: Name of the table.
        s3_uri: ``s3://`` prefix holding the Parquet files.
        schema: Arrow schema of the files.
        include_columns: Columns to declare. All of *schema* when omitted;
            names missing from *schema* are ignored.

    Returns:
        A dict to pass as ``TableInput`` to ``glue.create_table``.

    Raises:
        ValueError: If a name or type can't be declared, *s3_uri* isn't an
            ``s3://`` URI, or no columns remain.
    """
    check_identifier(table_name, "table name")
    parse_s3_uri(s3_uri)
    included = None if include_columns is None else set(include_columns)
    columns = [
        {
            "Name": check_identifier(field.name, "column"),
            "Type": arrow_type_to_glue(field.type),
        }
        for field in schema
        if included is None or field.name in included
    ]
    if not columns:
        raise ValueError(f"No columns to declare for {s3_uri}")

    return {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
        "PartitionKeys": [],
        "StorageDescriptor": {
            "Columns": columns,
            "Location": s3_uri.rstrip("/") + "/",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "Parameters": {"serialization.format": "1"},
            },
        },
    }


@contextmanager
def temporary_glue_tables(
    database: str,
    table_inputs: Sequence[dict[str, Any]],
    *,
    client: Any = None,
) -> Generator[list[str]]:
    """Create Glue tables for the duration of a ``with`` block.

    Every table created here is deleted on exit, including when the block
    or a later create fails. A failed delete is logged, not raised. Give
    tables unique names: creating one that already exists fails and leaves
    the existing table alone.

    Args:
        database: Existing Glue database.
        table_inputs: ``TableInput`` dicts, such as from
            `build_glue_table_input`.
        client: boto3 Glue client to reuse.

    Yields:
        The created tables as ``database.table`` names.
    """
    glue = (
        client if client is not None else boto3.client("glue", region_name=get_region())
    )
    created: list[str] = []
    try:
        for table_input in table_inputs:
            glue.create_table(DatabaseName=database, TableInput=table_input)
            created.append(table_input["Name"])
        yield [f"{database}.{name}" for name in created]
    finally:
        for name in created:
            try:
                glue.delete_table(DatabaseName=database, Name=name)
            except Exception:
                logger.warning(
                    "Failed to delete temporary Glue table %s.%s",
                    database,
                    name,
                    exc_info=True,
                )

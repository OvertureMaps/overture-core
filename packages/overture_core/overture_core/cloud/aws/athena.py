"""Athena queries, external table DDL and S3 Hive partition discovery.

Runs queries and ``UNLOAD``s, builds ``CREATE EXTERNAL TABLE`` and
``ALTER TABLE ... ADD PARTITION`` statements from a PyArrow schema, reads
schemas from Parquet footers, and walks ``key=value`` S3 prefixes to find
partitions.

Functions that read a schema need pyarrow, which is not a base dependency.
Pass a boto3 client as *client* to reuse one; each call creates its own
client when it is omitted.
"""

from __future__ import annotations

import io
import logging
import re
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import boto3
import botocore.exceptions

from overture_core.cloud.aws.core import get_region
from overture_core.cloud.aws.object import parse_s3_uri

if TYPE_CHECKING:
    import pyarrow as pa

logger = logging.getLogger(__name__)

_IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")
_FOOTER_TAIL_BYTES = 64 * 1024


def _s3_client(client: Any) -> Any:
    return client if client is not None else boto3.client("s3")


def _athena_client(client: Any) -> Any:
    if client is not None:
        return client
    return boto3.client("athena", region_name=get_region())


def _dir_prefix(prefix: str) -> str:
    """Return *prefix* as a directory prefix: ``""`` stays empty, else ends in ``/``."""
    stripped = prefix.rstrip("/")
    return f"{stripped}/" if stripped else ""


def check_identifier(name: str, label: str = "identifier") -> str:
    """Return *name* if it is safe to use as an unquoted identifier.

    Args:
        name: Database, table, column or other identifier.
        label: What *name* is, used in the error message.

    Returns:
        *name*, unchanged.

    Raises:
        ValueError: If *name* has anything but letters, digits and underscores.
    """
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(
            f"{label} {name!r} must contain only letters, digits and underscores"
        )
    return name


def _escape_backticks(name: str) -> str:
    return name.replace("`", "``")


def sql_string(value: str) -> str:
    """Quote *value* as an Athena string literal, doubling embedded quotes."""
    return "'" + value.replace("'", "''") + "'"


def arrow_type_to_athena(dtype: pa.DataType) -> str:
    """Map a PyArrow DataType to an Athena DDL type string.

    Types Athena has no direct match for fall back to ``string``. For Glue
    catalog columns use `arrow_type_to_glue`.
    """
    return _arrow_type(dtype, glue=False)


def arrow_type_to_glue(dtype: pa.DataType) -> str:
    """Map a PyArrow DataType to a Glue catalog column type string.

    Differs from `arrow_type_to_athena` in keeping ``tinyint`` and
    ``smallint``, leaving struct field names unquoted, and rejecting unknown
    types instead of declaring them ``string``. Dictionary types map to their
    value type.

    Raises:
        ValueError: If the type has no Athena equivalent, or a struct field
            name has anything but letters, digits and underscores.
    """
    return _arrow_type(dtype, glue=True)


def _arrow_type(dtype: pa.DataType, *, glue: bool) -> str:
    import pyarrow as pa

    if glue and pa.types.is_dictionary(dtype):
        return _arrow_type(dtype.value_type, glue=glue)
    if glue and pa.types.is_fixed_size_list(dtype):
        return f"array<{_arrow_type(dtype.value_type, glue=glue)}>"
    if glue and pa.types.is_fixed_size_binary(dtype):
        return "binary"
    if pa.types.is_boolean(dtype):
        return "boolean"
    if glue and pa.types.is_int8(dtype):
        return "tinyint"
    if glue and pa.types.is_int16(dtype):
        return "smallint"
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_int32(dtype):
        return "int"
    if pa.types.is_int64(dtype):
        return "bigint"
    if pa.types.is_uint64(dtype):
        raise ValueError(
            "uint64 has no signed Athena type; cast the column before writing"
        )
    if pa.types.is_unsigned_integer(dtype):
        return "bigint"
    if pa.types.is_float16(dtype) or pa.types.is_float32(dtype):
        return "float"
    if pa.types.is_float64(dtype):
        return "double"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "string"
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return "binary"
    if pa.types.is_decimal(dtype):
        if dtype.precision > 38:
            raise ValueError(
                f"decimal precision {dtype.precision} exceeds Athena's maximum of 38"
            )
        return f"decimal({dtype.precision}, {dtype.scale})"
    if pa.types.is_timestamp(dtype):
        return "timestamp"
    if pa.types.is_date(dtype):
        return "date"
    if pa.types.is_struct(dtype):
        fields = []
        for child in dtype:
            name = (
                check_identifier(child.name, "struct field")
                if glue
                else f"`{child.name}`"
            )
            fields.append(f"{name}:{_arrow_type(child.type, glue=glue)}")
        return f"struct<{','.join(fields)}>"
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return f"array<{_arrow_type(dtype.value_type, glue=glue)}>"
    if pa.types.is_map(dtype):
        return (
            f"map<{_arrow_type(dtype.key_type, glue=glue)},"
            f"{_arrow_type(dtype.item_type, glue=glue)}>"
        )
    if glue:
        raise ValueError(f"No Glue column type for Arrow type {dtype}")
    return "string"


def extract_partition_columns(prefix: str, key: str) -> list[str]:
    """Return the partition column names in a key's Hive-style path segments.

    Only the directories between *prefix* and the file name are read, and
    each name is listed once, in path order.
    """
    relative = key[len(_dir_prefix(prefix)) :]
    parts = relative.split("/")[:-1]  # drop file name
    columns: list[str] = []
    for part in parts:
        if "=" not in part:
            continue
        col_name = part.split("=", 1)[0]
        if col_name not in columns:
            columns.append(col_name)
    return columns


def generate_create_table_ddl(
    database: str,
    table_name: str,
    schema: pa.Schema,
    location: str,
    partition_columns: list[str],
) -> str:
    """Build a CREATE EXTERNAL TABLE statement for Athena over Parquet data.

    Partition columns are removed from the column list and declared as
    ``string`` partition keys.
    """
    partition_set = set(partition_columns)
    check_identifier(database, "database")
    check_identifier(table_name, "table name")
    for col in partition_columns:
        check_identifier(col, "partition column")

    data_cols = [
        f"    `{_escape_backticks(field.name)}` {arrow_type_to_athena(field.type)}"
        for field in schema
        if field.name not in partition_set
    ]
    col_block = ",\n".join(data_cols)

    ddl_parts = [
        f"CREATE EXTERNAL TABLE IF NOT EXISTS `{database}`.`{table_name}` (",
        col_block,
        ")",
    ]

    if partition_columns:
        part_cols = ",\n".join(f"    `{col}` string" for col in partition_columns)
        ddl_parts += [
            "PARTITIONED BY (",
            part_cols,
            ")",
        ]

    ddl_parts += [
        "ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'",
        "STORED AS PARQUET",
        f"LOCATION {sql_string(location)}",
    ]

    return "\n".join(ddl_parts)


def generate_batch_add_partition_ddl(
    database: str,
    table_name: str,
    partitions: list[tuple[dict[str, str], str]],
) -> str:
    """Build an ``ALTER TABLE ... ADD PARTITION`` statement for several partitions.

    Identifiers are unquoted so Athena routes the statement through the Hive
    parser, so they must be plain letters, digits and underscores. Partition
    values and locations are quoted as string literals.

    Raises:
        ValueError: If an identifier is not plain, or a partition key is not.
    """
    check_identifier(database, "database")
    check_identifier(table_name, "table name")
    clauses = []
    for partition_values, location in partitions:
        for key in partition_values:
            check_identifier(key, "partition column")
        spec = ", ".join(f"{k}={sql_string(v)}" for k, v in partition_values.items())
        clauses.append(f"PARTITION ({spec}) LOCATION {sql_string(location)}")
    return f"ALTER TABLE {database}.{table_name}\nADD\n" + "\n".join(clauses)


def find_parquet_key(
    bucket: str, prefix: str, *, skip_empty: bool = False, client: Any = None
) -> str:
    """Return the S3 key of the first ``.parquet`` file under *prefix*.

    Args:
        bucket: Bucket to search.
        prefix: Directory prefix to search under.
        skip_empty: Ignore zero-byte objects.
        client: boto3 S3 client to reuse.

    Raises:
        FileNotFoundError: If there is no matching Parquet file under *prefix*.
    """
    paginator = _s3_client(client).get_paginator("list_objects_v2")
    normalized = _dir_prefix(prefix)
    for page in paginator.paginate(Bucket=bucket, Prefix=normalized):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet") and not (
                skip_empty and obj["Size"] == 0
            ):
                return str(obj["Key"])
    raise FileNotFoundError(f"No parquet files found under s3://{bucket}/{prefix}")


def _find_one_parquet_per_dir(bucket: str, prefix: str, client: Any) -> list[str]:
    """Return one ``.parquet`` key per leaf directory under *prefix*.

    Walks the directory tree one level at a time with ``Delimiter='/'``,
    sampling one file per leaf rather than listing every object.
    """
    paginator = client.get_paginator("list_objects_v2")
    normalized = _dir_prefix(prefix)
    keys: list[str] = []
    stack = [normalized]
    while stack:
        current = stack.pop()
        sampled = False
        for page in paginator.paginate(Bucket=bucket, Prefix=current, Delimiter="/"):
            if not sampled:
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith(".parquet"):
                        keys.append(str(obj["Key"]))
                        sampled = True
                        break
            for cp in page.get("CommonPrefixes", []):
                child = str(cp["Prefix"])
                if not child.rstrip("/").split("/")[-1].startswith("."):
                    stack.append(child)
    if not keys:
        raise FileNotFoundError(f"No parquet files found under s3://{bucket}/{prefix}")
    return keys


def _read_tail(client: Any, bucket: str, key: str, length: int) -> bytes:
    try:
        response = client.get_object(Bucket=bucket, Key=key, Range=f"bytes=-{length}")
    except botocore.exceptions.ClientError as exc:
        # S3 rejects any range on an empty object.
        if exc.response.get("Error", {}).get("Code") != "InvalidRange":
            raise
        return b""
    return bytes(response["Body"].read())


def read_parquet_schema(bucket: str, key: str, *, client: Any = None) -> pa.Schema:
    """Read one Parquet object's schema from its footer with ranged GETs.

    Args:
        bucket: Bucket holding the object.
        key: Key of the Parquet object.
        client: boto3 S3 client to read with.

    Returns:
        The object's Arrow schema.

    Raises:
        ValueError: If the object isn't a Parquet file.
    """
    import pyarrow.parquet as pq

    s3 = _s3_client(client)
    uri = f"s3://{bucket}/{key}"
    tail = _read_tail(s3, bucket, key, _FOOTER_TAIL_BYTES)
    if len(tail) < 12 or tail[-4:] != b"PAR1":
        raise ValueError(f"{uri} is not a Parquet file")
    needed = int.from_bytes(tail[-8:-4], "little") + 8
    if needed > len(tail):
        tail = _read_tail(s3, bucket, key, needed)
        if needed > len(tail):
            raise ValueError(f"{uri} has an invalid Parquet footer length")
    return pq.read_schema(io.BytesIO(b"PAR1" + tail[-needed:]))


def sample_parquet_schema(bucket: str, prefix: str, *, client: Any = None) -> pa.Schema:
    """Return the union schema of one Parquet file per leaf directory under *prefix*.

    Only each sampled file's footer is read. Use `read_parquet_schema` for a
    single known object.

    Raises:
        FileNotFoundError: If there is no Parquet file under *prefix*.
    """
    import pyarrow as pa

    s3 = _s3_client(client)
    keys = _find_one_parquet_per_dir(bucket, prefix, s3)
    return pa.unify_schemas(
        [read_parquet_schema(bucket, key, client=s3) for key in keys]
    )


def _stop_query(client: Any, execution_id: str) -> None:
    try:
        client.stop_query_execution(QueryExecutionId=execution_id)
    except Exception:
        logger.warning("Failed to cancel Athena query %s", execution_id, exc_info=True)


def run_query(
    sql: str,
    *,
    workgroup: str = "primary",
    database: str | None = None,
    params: Sequence[str] = (),
    output_location: str | None = None,
    timeout_seconds: float | None = None,
    poll_seconds: float = 2.0,
    client: Any = None,
) -> str:
    """Run an Athena query and wait for it to succeed.

    The query is cancelled if waiting stops for any reason before it
    finishes, including a timeout or ``KeyboardInterrupt``.

    Args:
        sql: Statement to run.
        workgroup: Athena workgroup.
        database: Default database for unqualified table names.
        params: ``ExecutionParameters`` for the ``?`` placeholders in *sql*,
            each already written as a SQL literal (see `sql_string`).
        output_location: S3 URI for query results. The workgroup's setting
            applies when omitted.
        timeout_seconds: How long to wait, or ``None`` for no client-side limit.
        poll_seconds: Delay between status checks.
        client: boto3 Athena client to reuse.

    Returns:
        The query execution ID.

    Raises:
        RuntimeError: If the query fails or is cancelled.
        TimeoutError: If it doesn't finish within *timeout_seconds*.
    """
    athena = _athena_client(client)
    request: dict[str, Any] = {"QueryString": sql, "WorkGroup": workgroup}
    if database is not None:
        request["QueryExecutionContext"] = {"Database": database}
    if params:
        request["ExecutionParameters"] = list(params)
    if output_location is not None:
        request["ResultConfiguration"] = {"OutputLocation": output_location}

    started = time.monotonic()
    execution_id = str(athena.start_query_execution(**request)["QueryExecutionId"])
    logger.info("Athena query %s submitted to %s", execution_id, workgroup)
    finished = False
    try:
        while True:
            execution = athena.get_query_execution(QueryExecutionId=execution_id)
            status = execution["QueryExecution"]["Status"]
            state = status["State"]
            finished = state in ("SUCCEEDED", "FAILED", "CANCELLED")
            if state == "SUCCEEDED":
                logger.info("Athena query %s succeeded", execution_id)
                return execution_id
            if finished:
                reason = status.get("StateChangeReason", "no reason given")
                raise RuntimeError(f"Athena query {execution_id} {state}: {reason}")
            delay = poll_seconds
            if timeout_seconds is not None:
                remaining = timeout_seconds - (time.monotonic() - started)
                if remaining <= 0:
                    raise TimeoutError(
                        f"Athena query {execution_id} still {state} "
                        f"after {timeout_seconds}s"
                    )
                delay = min(delay, remaining)
            time.sleep(delay)
    except BaseException:
        if not finished:
            _stop_query(athena, execution_id)
        raise


def unload_to_parquet(
    sql: str,
    s3_uri: str,
    *,
    workgroup: str = "primary",
    database: str | None = None,
    params: Sequence[str] = (),
    output_location: str | None = None,
    timeout_seconds: float | None = None,
    poll_seconds: float = 2.0,
    client: Any = None,
) -> str:
    """``UNLOAD`` a ``SELECT`` to ZSTD-compressed Parquet under *s3_uri*.

    Athena requires the destination to be empty. The files it writes have no
    ``.parquet`` suffix, so read them with
    `overture_core.cloud.aws.object.read_parquet_prefix_table` and
    ``suffix=""``.

    Args:
        sql: ``SELECT`` statement to unload.
        s3_uri: Destination ``s3://`` prefix.
        workgroup: Athena workgroup.
        database: Default database for unqualified table names.
        params: ``ExecutionParameters``, as for `run_query`.
        output_location: S3 URI for query results.
        timeout_seconds: How long to wait, or ``None`` for no client-side limit.
        poll_seconds: Delay between status checks.
        client: boto3 Athena client to reuse.

    Returns:
        The query execution ID.

    Raises:
        ValueError: If *s3_uri* isn't an ``s3://`` URI.
        RuntimeError: If the query fails or is cancelled.
        TimeoutError: If it doesn't finish within *timeout_seconds*.
    """
    parse_s3_uri(s3_uri)
    select = sql.strip().rstrip(";")
    return run_query(
        f"UNLOAD (\n{select}\n)\nTO {sql_string(s3_uri)}\n"
        "WITH (format = 'PARQUET', compression = 'ZSTD')",
        workgroup=workgroup,
        database=database,
        params=params,
        output_location=output_location,
        timeout_seconds=timeout_seconds,
        poll_seconds=poll_seconds,
        client=client,
    )


def get_workgroup_output_location(
    workgroup: str = "primary", *, client: Any = None
) -> str | None:
    """Return an Athena workgroup's query result location.

    Args:
        workgroup: Athena workgroup.
        client: boto3 Athena client to reuse.

    Returns:
        The ``s3://`` URI, or ``None`` if the workgroup doesn't set one.
    """
    response = _athena_client(client).get_work_group(WorkGroup=workgroup)
    configuration = response["WorkGroup"].get("Configuration", {})
    location = configuration.get("ResultConfiguration", {}).get("OutputLocation")
    return str(location) if location else None


def _discover_partition_paths(
    s3_client: Any,
    bucket: str,
    prefix: str,
    min_depth: int = 1,
    max_depth: int = 20,
    _current_depth: int = 0,
) -> set[str]:
    """Recursively find S3 Hive partition paths under *prefix*.

    A path counts when it holds files directly, has at least *min_depth*
    ``key=value`` segments, and has no visible subdirectories. Hidden
    directories (names starting with ``.``) are skipped and don't count as
    subdirectories. The whole listing is read before deciding, so a
    directory's files and subdirectories are judged together across pages.
    """
    if _current_depth >= max_depth:
        return set()
    prefix = _dir_prefix(prefix)
    paginator = s3_client.get_paginator("list_objects_v2")
    found: set[str] = set()
    subdirs: list[str] = []
    has_files = False

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            subprefix = cp["Prefix"]
            dir_name = subprefix.rstrip("/").split("/")[-1]
            if not dir_name.startswith("."):
                subdirs.append(subprefix)
        if page.get("Contents"):
            has_files = True

    for subprefix in subdirs:
        found |= _discover_partition_paths(
            s3_client,
            bucket,
            subprefix,
            min_depth,
            max_depth=max_depth,
            _current_depth=_current_depth + 1,
        )

    partition_depth = prefix.count("=")
    if has_files and not subdirs and partition_depth >= min_depth:
        found.add(prefix)

    return found


def _extract_partition_spec(path: str, base: str) -> tuple[list[tuple[str, str]], str]:
    """Return the ``key=value`` pairs of *path* relative to *base*, first value per key."""
    base = _dir_prefix(base)
    relative = path[len(base) :].strip("/")
    segments = relative.split("/") if relative else []
    seen: dict[str, str] = {}
    pairs: list[tuple[str, str]] = []
    for seg in segments:
        if "=" not in seg:
            continue
        k, v = seg.split("=", 1)
        if k not in seen:
            seen[k] = v
            pairs.append((k, v))
    return pairs, relative


def discover_existing_partitions(
    bucket: str,
    table_root_prefix: str,
    partition_columns: list[str],
    *,
    client: Any = None,
) -> list[tuple[dict[str, str], str]]:
    """Return ``(partition_values, s3_location)`` for each leaf under *table_root_prefix*.

    Only partitions that contain ALL of *partition_columns* are returned. The
    location is the full ``s3://bucket/...`` path to the data directory.
    """
    if not partition_columns:
        return []
    s3 = _s3_client(client)
    min_depth = len(partition_columns)
    # Accept an s3://bucket/ URI as well as a bare key prefix.
    key_prefix = table_root_prefix
    uri_prefix = f"s3://{bucket}/"
    if key_prefix.startswith(uri_prefix):
        key_prefix = key_prefix[len(uri_prefix) :]
    paths = _discover_partition_paths(s3, bucket, key_prefix, min_depth=min_depth)
    allowed = set(partition_columns)
    result: list[tuple[dict[str, str], str]] = []
    for path in sorted(paths):
        pairs, _ = _extract_partition_spec(path, key_prefix)
        partition_dict = {k: v for k, v in pairs if k in allowed}
        if set(partition_dict.keys()) == allowed:
            s3_location = f"s3://{bucket}/{path.rstrip('/')}"
            result.append((partition_dict, s3_location))
    if len({tuple(sorted(values.items())) for values, _ in result}) != len(result):
        raise ValueError(
            f"Partition values under s3://{bucket}/{key_prefix} are not unique for "
            f"{partition_columns}; choose the columns that identify each location"
        )
    return result


def find_parquet_children(bucket: str, prefix: str, *, client: Any = None) -> list[str]:
    """List the immediate child directories of *prefix* that hold a ``.parquet`` file.

    Hidden directories (names starting with ``.``) are skipped.
    """
    s3 = _s3_client(client)
    paginator = s3.get_paginator("list_objects_v2")
    normalized = _dir_prefix(prefix)
    children: list[str] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=normalized, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            child_prefix = cp["Prefix"]
            dir_name = child_prefix.rstrip("/").split("/")[-1]
            if dir_name.startswith("."):
                continue
            has_parquet = False
            for child_page in paginator.paginate(Bucket=bucket, Prefix=child_prefix):
                if any(
                    obj["Key"].endswith(".parquet")
                    for obj in child_page.get("Contents", [])
                ):
                    has_parquet = True
                    break
            if has_parquet:
                children.append(dir_name)
    return children

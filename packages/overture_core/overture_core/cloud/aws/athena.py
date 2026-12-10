"""Athena external table DDL and S3 Hive partition discovery.

Builds ``CREATE EXTERNAL TABLE`` and ``ALTER TABLE ... ADD PARTITION``
statements from a PyArrow schema, samples schemas from Parquet files, and
walks ``key=value`` S3 prefixes to find partitions.

Functions that read a schema need pyarrow, which is not a base dependency.
Pass a boto3 S3 client as *client* to reuse one; each call creates its own
client when it is omitted.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import boto3

from overture_core.cloud.aws.core import get_region

if TYPE_CHECKING:
    import pyarrow as pa

_IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")


def _s3_client(client: Any) -> Any:
    return client if client is not None else boto3.client("s3")


def _dir_prefix(prefix: str) -> str:
    """Return *prefix* as a directory prefix: ``""`` stays empty, else ends in ``/``."""
    stripped = prefix.rstrip("/")
    return f"{stripped}/" if stripped else ""


def _check_identifier(name: str, label: str) -> None:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(
            f"{label} {name!r} must contain only letters, digits and underscores"
        )


def _escape_backticks(name: str) -> str:
    return name.replace("`", "``")


def _sql_string(value: str) -> str:
    """Quote *value* as an Athena string literal, doubling embedded quotes."""
    return "'" + value.replace("'", "''") + "'"


def arrow_type_to_athena(dtype: pa.DataType) -> str:
    """Map a PyArrow DataType to an Athena-compatible type string.

    Types Athena has no direct match for fall back to ``string``.
    """
    import pyarrow as pa

    if pa.types.is_boolean(dtype):
        return "boolean"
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
        fields = ",".join(
            f"`{child.name}`:{arrow_type_to_athena(child.type)}" for child in dtype
        )
        return f"struct<{fields}>"
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return f"array<{arrow_type_to_athena(dtype.value_type)}>"
    if pa.types.is_map(dtype):
        return (
            f"map<{arrow_type_to_athena(dtype.key_type)},"
            f"{arrow_type_to_athena(dtype.item_type)}>"
        )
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
    _check_identifier(database, "database")
    _check_identifier(table_name, "table name")
    for col in partition_columns:
        _check_identifier(col, "partition column")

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
        f"LOCATION {_sql_string(location)}",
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
    _check_identifier(database, "database")
    _check_identifier(table_name, "table name")
    clauses = []
    for partition_values, location in partitions:
        for key in partition_values:
            _check_identifier(key, "partition column")
        spec = ", ".join(f"{k}={_sql_string(v)}" for k, v in partition_values.items())
        clauses.append(f"PARTITION ({spec}) LOCATION {_sql_string(location)}")
    return f"ALTER TABLE {database}.{table_name}\nADD\n" + "\n".join(clauses)


def _build_s3_filesystem(region: str | None = None) -> Any:
    """Return a PyArrow S3FileSystem that uses boto3's credentials."""
    from pyarrow import fs as pa_fs

    region = region or get_region()
    session = boto3.Session(region_name=region)
    creds = session.get_credentials()
    if creds is None:
        raise ValueError("No AWS credentials available for S3 filesystem")
    frozen = creds.get_frozen_credentials()
    return pa_fs.S3FileSystem(  # ty: ignore[possibly-missing-attribute]
        access_key=frozen.access_key,
        secret_key=frozen.secret_key,
        session_token=frozen.token,
        region=region,
    )


def find_parquet_key(bucket: str, prefix: str, *, client: Any = None) -> str:
    """Return the S3 key of the first ``.parquet`` file under *prefix*.

    Raises:
        FileNotFoundError: If there is no Parquet file under *prefix*.
    """
    paginator = _s3_client(client).get_paginator("list_objects_v2")
    normalized = _dir_prefix(prefix)
    for page in paginator.paginate(Bucket=bucket, Prefix=normalized):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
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


def sample_parquet_schema(bucket: str, prefix: str, *, client: Any = None) -> pa.Schema:
    """Return the union schema of one Parquet file per leaf directory under *prefix*.

    *client* lists the files. The files are read through pyarrow's own S3
    filesystem, which uses boto3's default credentials and the region from
    `get_region`, so it can't read with a client's credentials.

    Raises:
        FileNotFoundError: If there is no Parquet file under *prefix*.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    keys = _find_one_parquet_per_dir(bucket, prefix, _s3_client(client))
    fs = _build_s3_filesystem()
    schemas = [pq.read_schema(f"{bucket}/{key}", filesystem=fs) for key in keys]
    return pa.unify_schemas(schemas)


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

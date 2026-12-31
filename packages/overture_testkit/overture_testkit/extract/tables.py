"""Deterministic handling of extracted rows: ordering, digests, Parquet, diffs.

Engines return rows in no particular order and with engine-specific Arrow
types, so a fixture is made reproducible here: rows are sorted by the order
columns and then by their canonical JSON form, each part gets a content
digest over its schema and rows, and two versions of a part are compared row
by row, by ``id`` when there is one.
"""

from __future__ import annotations

import base64
import datetime
import decimal
import hashlib
import json
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from overture_testkit.errors import ExtractError

if TYPE_CHECKING:
    import pyarrow as pa

PARQUET_COMPRESSION = "zstd"
"""Compression of extracted Parquet files."""

KEPT_METADATA_KEYS = (b"geo",)
"""Schema metadata copied from the source: GeoParquet's ``geo``. Other keys,
such as Spark's stored schema, may not match the projected columns."""


def _json_default(value: object) -> object:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "base64:" + base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, datetime.timedelta):
        return value.total_seconds()
    return repr(value)


def canonical_json(row: object) -> str:
    """A row as compact JSON with sorted keys, for ordering and digests."""
    return json.dumps(row, sort_keys=True, separators=(",", ":"), default=_json_default)


def check_order_columns(schema: pa.Schema, columns: Sequence[str]) -> None:
    """Make sure rows can be ordered by these columns.

    Args:
        schema: The rows' schema.
        columns: The order columns.

    Raises:
        ExtractError: If a column is missing or nested.
    """
    import pyarrow as pa

    for name in columns:
        if name not in schema.names:
            raise ExtractError(f"order_by: column {name!r} is not in the source")
        if pa.types.is_nested(schema.field(name).type):
            raise ExtractError(
                f"order_by: column {name!r} is nested and cannot order rows"
            )


def sort_table(table: pa.Table, order_by: Sequence[str]) -> pa.Table:
    """Sort rows by the order columns, nulls last, then by their canonical JSON.

    Args:
        table: The rows.
        order_by: Columns to sort by first; each must be a scalar column.

    Returns:
        The sorted rows.
    """
    rows = table.to_pylist()
    texts = [canonical_json(row) for row in rows]

    def key(index: int) -> tuple[tuple[tuple[object, ...], ...], str]:
        row = rows[index]
        values = tuple((0, row[c]) if row[c] is not None else (1,) for c in order_by)
        return values, texts[index]

    import pyarrow as pa

    return table.take(pa.array(sorted(range(len(rows)), key=key), type=pa.int64()))


def content_digest(table: pa.Table) -> str:
    """A SHA-256 over a table's schema (without metadata) and rows, in order.

    Args:
        table: The rows.

    Returns:
        The hex digest.
    """
    digest = hashlib.sha256()
    schema = table.schema.remove_metadata()
    digest.update(schema.to_string(show_field_metadata=False).encode())
    for row in table.to_pylist():
        digest.update(b"\n")
        digest.update(canonical_json(row).encode())
    return digest.hexdigest()


def kept_metadata(schema: pa.Schema, columns: Sequence[str]) -> dict[bytes, bytes]:
    """The source schema metadata to keep for the extracted columns.

    GeoParquet ``geo`` metadata is kept for the geometry columns that remain,
    without their file-wide ``bbox`` (it describes the whole source file)
    and without a ``covering`` whose bbox column is gone. It is dropped when
    the primary geometry column is gone.

    Args:
        schema: The source file's schema.
        columns: The extracted columns.

    Returns:
        Schema metadata for the extracted file.
    """
    metadata = schema.metadata or {}
    raw = metadata.get(b"geo")
    if not raw:
        return {}
    try:
        document = json.loads(raw)
    except ValueError:
        return {}
    if not isinstance(document, dict):
        return {}
    geo_columns = document.get("columns")
    if (
        not isinstance(geo_columns, dict)
        or document.get("primary_column") not in columns
    ):
        return {}
    kept: dict[str, object] = {}
    for name, value in geo_columns.items():
        if name not in columns or not isinstance(value, dict):
            continue
        entry = {k: v for k, v in value.items() if k != "bbox"}
        if not _covering_present(entry.get("covering"), columns):
            entry.pop("covering", None)
        kept[name] = entry
    document["columns"] = kept
    return {b"geo": json.dumps(document, sort_keys=True).encode()}


def _covering_present(covering: object, columns: Sequence[str]) -> bool:
    if not isinstance(covering, dict):
        return False
    bbox = covering.get("bbox")
    if not isinstance(bbox, dict):
        return False
    for path in bbox.values():
        if not isinstance(path, list) or not path or path[0] not in columns:
            return False
    return True


def plain_table(table: pa.Table) -> pa.Table:
    """Drop engine-specific type annotations from a table's columns.

    Extension types (DuckDB exports GeoParquet geometry as ``geoarrow.wkb``)
    become their storage type and field metadata is dropped, so the written
    file holds plain Parquet types whichever engine and version read it.

    Args:
        table: The rows.

    Returns:
        The same rows with plain column types.
    """
    import pyarrow as pa

    columns = []
    fields = []
    for column, item in zip(table.columns, table.schema, strict=True):
        if isinstance(item.type, pa.ExtensionType):
            column = pa.chunked_array(
                [chunk.storage for chunk in column.chunks], type=item.type.storage_type
            )
        fields.append(pa.field(item.name, column.type, item.nullable))
        columns.append(column)
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def write_parquet(table: pa.Table, path: Path, metadata: dict[bytes, bytes]) -> None:
    """Write rows to one Parquet file.

    Args:
        table: The rows.
        path: The file to create, with its parent directories.
        metadata: Schema metadata to store.
    """
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        plain_table(table).replace_schema_metadata(metadata or None),
        path,
        compression=PARQUET_COMPRESSION,
    )


def read_parquet(path: Path) -> pa.Table:
    """Read one Parquet file."""
    import pyarrow.parquet as pq

    return pq.read_table(path)


def describe_difference(
    name: str, old: pa.Table | None, new: pa.Table | None
) -> str | None:
    """Describe how two versions of a fixture part differ.

    Args:
        name: The part, for the message.
        old: The committed rows, or ``None`` when the part was missing.
        new: The re-extracted rows, or ``None`` when the part is gone.

    Returns:
        ``None`` when schema and rows are the same, else one line.
    """
    if new is None:
        return (
            None if old is None else f"{name}: part is gone (had {old.num_rows} rows)"
        )
    if old is None:
        return f"{name}: new part with {new.num_rows} rows"
    if content_digest(old) == content_digest(new):
        return None
    notes: list[str] = []
    old_schema = old.schema.remove_metadata()
    new_schema = new.schema.remove_metadata()
    if not old_schema.equals(new_schema):
        added = [n for n in new_schema.names if n not in old_schema.names]
        removed = [n for n in old_schema.names if n not in new_schema.names]
        retyped = [
            n
            for n in new_schema.names
            if n in old_schema.names
            and not old_schema.field(n).type.equals(new_schema.field(n).type)
        ]
        notes.append(
            "schema changed ("
            + ", ".join(
                text
                for text in (
                    f"added {added}" if added else "",
                    f"removed {removed}" if removed else "",
                    f"retyped {retyped}" if retyped else "",
                )
                if text
            )
            + ")"
        )
    notes.append(_row_changes(old, new))
    return f"{name}: " + "; ".join(note for note in notes if note)


def _row_changes(old: pa.Table, new: pa.Table) -> str:
    counts = f"{old.num_rows} -> {new.num_rows} rows"
    if "id" in old.column_names and "id" in new.column_names:
        old_rows = {str(row.get("id")): canonical_json(row) for row in old.to_pylist()}
        new_rows = {str(row.get("id")): canonical_json(row) for row in new.to_pylist()}
        added = sorted(set(new_rows) - set(old_rows))
        removed = sorted(set(old_rows) - set(new_rows))
        changed = sorted(
            k for k in set(old_rows) & set(new_rows) if old_rows[k] != new_rows[k]
        )
        examples = (added + removed + changed)[:3]
        detail = f"{len(added)} added, {len(removed)} removed, {len(changed)} changed"
        if examples:
            detail += " (e.g. id " + ", ".join(examples) + ")"
        return f"{counts}: {detail}"
    old_counts = Counter(canonical_json(row) for row in old.to_pylist())
    new_counts = Counter(canonical_json(row) for row in new.to_pylist())
    added_rows = sum((new_counts - old_counts).values())
    removed_rows = sum((old_counts - new_counts).values())
    return f"{counts}: {added_rows} rows added, {removed_rows} removed"

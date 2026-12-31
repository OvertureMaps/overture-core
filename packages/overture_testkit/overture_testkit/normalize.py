"""Normalization of Spark output into canonical, comparable JSON.

Rows are normalized against the output's schema (Spark's
``StructType.jsonValue()``), so this module needs no JVM:

- column names are sorted, and so are map keys;
- floats are rounded, with NaN and infinities spelled out as strings;
- geometries (Sedona geometry values, WKB bytes or WKT) become WKT with a
  fixed number of decimal places;
- timestamps become ISO 8601 UTC with a ``Z`` suffix, dates ISO dates;
- other binary values become ``base64:`` strings, decimals strings;
- masked columns become ``<masked>`` and arrays can be sorted.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import TypeVar

import shapely

GEOMETRY_UDT_CLASSES = frozenset({"org.apache.spark.sql.sedona_sql.UDT.GeometryUDT"})
"""Spark UDT classes whose values are geometries."""

MASKED = "<masked>"
"""Replacement for the non-null values of masked columns."""

_SIMPLE_NAMES = {
    "integer": "int",
    "long": "bigint",
    "short": "smallint",
    "byte": "tinyint",
    "null": "void",
}
_Row = TypeVar("_Row", bound=Mapping[str, object])
_NEGATIVE_ZERO = re.compile(r"(?<=[\s(,])-0(?=[\s),]|$)")


@dataclass(frozen=True)
class NormalizeOptions:
    """Settings for normalizing one output.

    Attributes:
        float_precision: Decimal places floats are rounded to.
        wkt_precision: Decimal places of WKT coordinates.
        geometry: Top-level columns normalized to WKT.
        mask: Top-level columns whose non-null values are masked.
        sort_arrays: ``True`` to sort every array, or the top-level columns
            whose arrays, at any depth, are sorted.
    """

    float_precision: int = 6
    wkt_precision: int = 7
    geometry: frozenset[str] = frozenset()
    mask: frozenset[str] = frozenset()
    sort_arrays: bool | frozenset[str] = False

    def sorts(self, column: str) -> bool:
        """Whether arrays in *column* are sorted."""
        if isinstance(self.sort_arrays, bool):
            return self.sort_arrays
        return bool(column in self.sort_arrays)


def canonical_json(value: object) -> str:
    """Serialize a normalized value as compact JSON with sorted keys.

    Raises:
        ValueError: If the value holds NaN or an infinity; normalize first.
    """
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def fields_of(schema: Mapping[str, object] | None) -> dict[str, object]:
    """Map top-level column names to their Spark JSON data types."""
    if not schema:
        return {}
    fields = schema.get("fields")
    if not isinstance(fields, list):
        return {}
    result: dict[str, object] = {}
    for item in fields:
        if isinstance(item, Mapping) and isinstance(item.get("name"), str):
            result[str(item["name"])] = item.get("type")
    return result


def is_geometry_type(dtype: object) -> bool:
    """Whether a Spark JSON data type is Sedona's geometry type."""
    if not isinstance(dtype, Mapping):
        return False
    return bool(
        dtype.get("type") == "udt" and dtype.get("class") in GEOMETRY_UDT_CLASSES
    )


def detect_geometry_columns(schema: Mapping[str, object] | None) -> set[str]:
    """Top-level columns to normalize as geometry without being listed.

    Returns:
        Columns of Sedona's geometry type, plus a binary column named
        ``geometry``, which Overture data stores as WKB.
    """
    found: set[str] = set()
    for name, dtype in fields_of(schema).items():
        if is_geometry_type(dtype) or (name == "geometry" and dtype == "binary"):
            found.add(name)
    return found


def type_name(dtype: object) -> str:
    """Render a Spark JSON data type like Spark's ``simpleString``.

    Sedona's geometry type renders as ``geometry``.
    """
    if isinstance(dtype, str):
        return _SIMPLE_NAMES.get(dtype, dtype)
    if not isinstance(dtype, Mapping):
        return str(dtype)
    kind = dtype.get("type")
    if kind == "array":
        return f"array<{type_name(dtype.get('elementType'))}>"
    if kind == "map":
        return f"map<{type_name(dtype.get('keyType'))},{type_name(dtype.get('valueType'))}>"
    if kind == "struct":
        inner = ",".join(
            f"{name}:{type_name(field_type)}"
            for name, field_type in fields_of(dtype).items()
        )
        return f"struct<{inner}>"
    if kind == "udt":
        if is_geometry_type(dtype):
            return "geometry"
        return f"udt<{dtype.get('class')}>"
    return str(kind)


def schema_snapshot(schema: Mapping[str, object]) -> dict[str, object]:
    """Canonical schema snapshot of an output.

    Args:
        schema: Spark's ``StructType.jsonValue()`` for the output.

    Returns:
        ``{"columns": [{"name", "type", "nullable"}, ...]}`` sorted by name.
    """
    columns: list[dict[str, object]] = []
    fields = schema.get("fields")
    for item in fields if isinstance(fields, list) else []:
        if not isinstance(item, Mapping):
            continue
        columns.append(
            {
                "name": str(item.get("name")),
                "type": type_name(item.get("type")),
                "nullable": bool(item.get("nullable", True)),
            }
        )
    columns.sort(key=lambda column: str(column["name"]))
    return {"columns": columns}


def to_wkt(value: object, precision: int) -> str:
    """Render a geometry as WKT with a fixed number of decimal places.

    Args:
        value: A shapely geometry (as Sedona returns), WKB bytes, or WKT or
            hex WKB text.
        precision: Decimal places to round coordinates to.

    Returns:
        WKT with trailing zeros trimmed and ``-0`` written as ``0``.

    Raises:
        ValueError: If the value is not a geometry.
    """
    try:
        if isinstance(value, shapely.Geometry):
            geometry = value
        elif isinstance(value, (bytes, bytearray, memoryview)):
            geometry = shapely.from_wkb(bytes(value))
        elif isinstance(value, str):
            text = value.strip()
            if re.fullmatch(r"(?:[0-9a-fA-F]{2})+", text):
                geometry = shapely.from_wkb(text)
            else:
                geometry = shapely.from_wkt(text)
        else:
            raise ValueError(f"expected a geometry, got {type(value).__name__}")
    except shapely.errors.ShapelyError as exc:
        raise ValueError(f"not a valid geometry: {exc}") from exc
    # GEOS's trimmed WKT keeps tiny values such as -1e-08, so round first;
    # adding 0.0 turns -0.0 into 0.0.
    rounded = shapely.transform(
        geometry, lambda coords: coords.round(precision) + 0.0, include_z=True
    )
    text = str(shapely.to_wkt(rounded, rounding_precision=precision, trim=True))
    return _NEGATIVE_ZERO.sub("0", text)


def normalize_float(value: float, precision: int) -> float | str:
    """Round a float; spell NaN and infinities as strings; drop ``-0.0``."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    rounded = round(value, precision)
    return 0.0 if rounded == 0 else rounded


def _timestamp(value: dt.datetime) -> str:
    # PySpark collects TimestampType values as naive datetimes in the local
    # time zone; astimezone() reads naive values as local time.
    utc = value.astimezone(dt.timezone.utc)
    return utc.replace(tzinfo=None).isoformat() + "Z"


def _sorted(items: list[object]) -> list[object]:
    return sorted(items, key=canonical_json)


def normalize_value(
    value: object,
    dtype: object,
    options: NormalizeOptions,
    sort_arrays: bool = False,
) -> object:
    """Normalize one value of a given Spark JSON data type.

    Args:
        value: The collected value.
        dtype: The value's Spark JSON data type, or ``None`` if unknown.
        options: Precision settings.
        sort_arrays: Whether to sort arrays in this value.

    Returns:
        A JSON-serializable value.

    Raises:
        ValueError: If a geometry value is invalid.
    """
    if value is None:
        return None
    if isinstance(dtype, Mapping):
        kind = dtype.get("type")
        if is_geometry_type(dtype):
            return to_wkt(value, options.wkt_precision)
        if kind == "array" and isinstance(value, (list, tuple)):
            items = [
                normalize_value(item, dtype.get("elementType"), options, sort_arrays)
                for item in value
            ]
            return _sorted(items) if sort_arrays else items
        if kind == "map" and isinstance(value, Mapping):
            return _normalize_map(
                value,
                dtype.get("keyType"),
                dtype.get("valueType"),
                options,
                sort_arrays,
            )
        if kind == "struct":
            mapping = _as_mapping(value)
            if mapping is not None:
                types = fields_of(dtype)
                return {
                    str(name): normalize_value(
                        item, types.get(str(name)), options, sort_arrays
                    )
                    for name, item in mapping.items()
                }
    if isinstance(value, dt.datetime):
        if dtype == "timestamp" or value.tzinfo is not None:
            return _timestamp(value)
        return value.isoformat()
    return _normalize_generic(value, options, sort_arrays)


def _as_mapping(value: object) -> dict[object, object] | None:
    source: object = value
    if not isinstance(source, Mapping):
        as_dict = getattr(value, "asDict", None)
        if not callable(as_dict):
            return None
        source = as_dict(recursive=True)
        if not isinstance(source, Mapping):
            return None
    result: dict[object, object] = {}
    for key, item in source.items():
        result[key] = item
    return result


def _normalize_map(
    value: Mapping[object, object],
    key_type: object,
    value_type: object,
    options: NormalizeOptions,
    sort_arrays: bool,
) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, item in value.items():
        normalized_key = normalize_value(key, key_type, options, sort_arrays)
        name = (
            normalized_key
            if isinstance(normalized_key, str)
            else canonical_json(normalized_key)
        )
        result[name] = normalize_value(item, value_type, options, sort_arrays)
    return dict(sorted(result.items()))


def _normalize_generic(
    value: object, options: NormalizeOptions, sort_arrays: bool
) -> object:
    if isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return normalize_float(value, options.float_precision)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dt.datetime):
        return _timestamp(value) if value.tzinfo is not None else value.isoformat()
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, dt.timedelta):
        return value.total_seconds()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "base64:" + base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, shapely.Geometry):
        return to_wkt(value, options.wkt_precision)
    mapping = _as_mapping(value)
    if mapping is not None:
        return _normalize_map(mapping, None, None, options, sort_arrays)
    if isinstance(value, (set, frozenset)):
        return _sorted(
            [_normalize_generic(item, options, sort_arrays) for item in value]
        )
    if isinstance(value, (list, tuple)):
        items = [normalize_value(item, None, options, sort_arrays) for item in value]
        return _sorted(items) if sort_arrays else items
    return str(value)


def normalize_row(
    row: Mapping[str, object],
    schema: Mapping[str, object] | None,
    options: NormalizeOptions,
) -> dict[str, object]:
    """Normalize one collected row.

    Args:
        row: Column name to value, as ``Row.asDict(recursive=True)`` returns.
        schema: The output's Spark JSON schema, or ``None``.
        options: Normalization settings.

    Returns:
        The normalized row, with sorted column names.

    Raises:
        ValueError: If a geometry value is invalid; the message names the
            column.
    """
    types = fields_of(schema)
    result: dict[str, object] = {}
    for name in sorted(row):
        value = row[name]
        try:
            if value is not None and name in options.mask:
                result[name] = MASKED
            elif value is not None and name in options.geometry:
                result[name] = to_wkt(value, options.wkt_precision)
            else:
                result[name] = normalize_value(
                    value, types.get(name), options, options.sorts(name)
                )
        except ValueError as exc:
            raise ValueError(f"column {name!r}: {exc}") from exc
    return result


def normalize_rows(
    rows: Iterable[Mapping[str, object]],
    schema: Mapping[str, object] | None,
    options: NormalizeOptions,
) -> list[dict[str, object]]:
    """Normalize collected rows; see ``normalize_row``."""
    return [normalize_row(row, schema, options) for row in rows]


def _sort_part(value: object) -> tuple[int, object]:
    if value is None:
        return (0, 0)
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float)):
        return (2, value)
    if isinstance(value, str):
        return (3, value)
    return (4, canonical_json(value))


def row_key(row: Mapping[str, object], key: Iterable[str]) -> tuple[object, ...]:
    """The values of a row's key columns."""
    return tuple(row.get(column) for column in key)


def sort_rows(rows: Iterable[_Row], key: Iterable[str] = ()) -> list[_Row]:
    """Sort normalized rows by key columns, then by their canonical JSON."""
    key = tuple(key)
    return sorted(
        rows,
        key=lambda row: (
            tuple(_sort_part(part) for part in row_key(row, key)),
            canonical_json(row),
        ),
    )

import datetime as dt
import math
from decimal import Decimal

import pytest
import shapely

from overture_testkit.normalize import (
    MASKED,
    NormalizeOptions,
    canonical_json,
    detect_geometry_columns,
    normalize_float,
    normalize_row,
    normalize_rows,
    normalize_value,
    schema_snapshot,
    sort_rows,
    to_wkt,
    type_name,
)

GEOMETRY_UDT = {
    "type": "udt",
    "class": "org.apache.spark.sql.sedona_sql.UDT.GeometryUDT",
    "pyClass": "sedona.sql.types.GeometryType",
    "sqlType": "binary",
}
OPTIONS = NormalizeOptions()


def schema(**fields):
    return {
        "type": "struct",
        "fields": [
            {"name": name, "type": dtype, "nullable": True, "metadata": {}}
            for name, dtype in fields.items()
        ],
    }


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1.23456789, 1.234568),
        (-0.0000001, 0.0),
        (2.0, 2.0),
        (float("nan"), "NaN"),
        (float("inf"), "Infinity"),
        (float("-inf"), "-Infinity"),
    ],
)
def test_normalize_float(value, expected):
    assert normalize_float(value, 6) == expected


def test_float_precision_is_configurable():
    assert (
        normalize_value(0.123456, "double", NormalizeOptions(float_precision=2)) == 0.12
    )
    single = 0.10000000149011612  # a float32 0.1 read back as a double
    assert normalize_value(single, "float", OPTIONS) == 0.1


def test_scalars():
    assert normalize_value(True, "boolean", OPTIONS) is True
    assert normalize_value(7, "long", OPTIONS) == 7
    assert normalize_value("x", "string", OPTIONS) == "x"
    assert normalize_value(Decimal("1.50"), "decimal(10,2)", OPTIONS) == "1.50"
    assert normalize_value(dt.date(2026, 1, 2), "date", OPTIONS) == "2026-01-02"
    assert normalize_value(dt.time(1, 2), None, OPTIONS) == "01:02:00"
    assert normalize_value(dt.timedelta(minutes=1), None, OPTIONS) == 60.0
    assert normalize_value(b"\x00\x01", "binary", OPTIONS) == "base64:AAE="
    assert normalize_value(bytearray(b"\x02"), None, OPTIONS) == "base64:Ag=="
    assert str(normalize_value(object, None, OPTIONS)).startswith("<class")
    assert normalize_value(None, "string", OPTIONS) is None


def test_timestamps_become_utc(monkeypatch):
    aware = dt.datetime(
        2026, 1, 2, 3, 4, 5, 600, tzinfo=dt.timezone(dt.timedelta(hours=2))
    )
    assert normalize_value(aware, "timestamp", OPTIONS) == "2026-01-02T01:04:05.000600Z"
    local = aware.astimezone().replace(
        tzinfo=None
    )  # how PySpark collects TimestampType
    assert normalize_value(local, "timestamp", OPTIONS) == "2026-01-02T01:04:05.000600Z"
    naive = dt.datetime(2026, 1, 2, 3, 4, 5)
    assert normalize_value(naive, "timestamp_ntz", OPTIONS) == "2026-01-02T03:04:05"
    assert normalize_value(naive, None, OPTIONS) == "2026-01-02T03:04:05"
    assert normalize_value(aware, None, OPTIONS) == "2026-01-02T01:04:05.000600Z"


def test_nested_types():
    dtype = {
        "type": "struct",
        "fields": [
            {"name": "seen", "type": "timestamp", "nullable": True, "metadata": {}},
            {
                "name": "scores",
                "type": {
                    "type": "array",
                    "elementType": "double",
                    "containsNull": True,
                },
                "nullable": True,
                "metadata": {},
            },
            {
                "name": "counts",
                "type": {"type": "map", "keyType": "integer", "valueType": "double"},
                "nullable": True,
                "metadata": {},
            },
        ],
    }
    seen = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    value = {"seen": seen, "scores": [0.3333333333, 0.1], "counts": {2: 1.0, 1: 2.0}}
    assert normalize_value(value, dtype, OPTIONS) == {
        "seen": "2026-01-01T00:00:00Z",
        "scores": [0.333333, 0.1],
        "counts": {"1": 2.0, "2": 1.0},
    }
    sorted_value = normalize_value(value, dtype, OPTIONS, sort_arrays=True)
    assert isinstance(sorted_value, dict)
    assert sorted_value["scores"] == [0.1, 0.333333]


class RowLike(tuple[object, ...]):
    def __new__(cls, values):
        return super().__new__(cls, values.values())

    def __init__(self, values):
        self._values = values

    def asDict(self, recursive=False):
        return dict(self._values)


def test_row_like_values_and_untyped_containers():
    struct = {"type": "struct", "fields": [{"name": "a", "type": "double"}]}
    assert normalize_value(RowLike({"a": 1.23456789}), struct, OPTIONS) == {
        "a": 1.234568
    }
    assert normalize_value(RowLike({"b": 1}), None, OPTIONS) == {"b": 1}
    assert normalize_value({"z": 1, "a": [3, 1]}, None, OPTIONS, sort_arrays=True) == {
        "a": [1, 3],
        "z": 1,
    }
    assert normalize_value(("b", "a"), None, OPTIONS) == ["b", "a"]
    assert normalize_value({"b", "a"}, None, OPTIONS) == ["a", "b"]
    assert normalize_value({(1, 2): "x"}, None, OPTIONS) == {"[1,2]": "x"}
    bad_struct = {"type": "struct", "fields": []}
    assert normalize_value(3, bad_struct, OPTIONS) == 3


def test_geometry_inputs_become_fixed_precision_wkt():
    point = shapely.Point(1.123456789, -0.00000001)
    expected = "POINT (1.1234568 0)"
    assert to_wkt(point, 7) == expected
    assert to_wkt(shapely.to_wkb(point), 7) == expected
    assert to_wkt(bytearray(shapely.to_wkb(point)), 7) == expected
    assert to_wkt(shapely.to_wkb(point, hex=True), 7) == expected
    assert to_wkt("POINT (1.123456789 -0.00000001)", 7) == expected
    assert to_wkt("POINT (2 3)", 3) == "POINT (2 3)"
    assert to_wkt(shapely.Point(), 7) == "POINT EMPTY"
    assert to_wkt(shapely.Point(1, 2, -0.00000004), 7) == "POINT Z (1 2 0)"
    assert to_wkt(shapely.LineString([(0.5, 0.25), (-0.5, -0.125)]), 1) == (
        "LINESTRING (0.5 0.2, -0.5 -0.1)"
    )
    polygon = shapely.box(0, 0, 1, 1)
    assert (
        normalize_value(polygon, GEOMETRY_UDT, OPTIONS)
        == "POLYGON ((1 0, 1 1, 0 1, 0 0, 1 0))"
    )
    assert str(normalize_value(polygon, None, OPTIONS)).startswith("POLYGON")


@pytest.mark.parametrize("value", ["not wkt", b"\x00\x01", 12])
def test_invalid_geometry(value):
    with pytest.raises(ValueError):
        to_wkt(value, 7)


def test_normalize_row_masks_geometry_and_sorting():
    options = NormalizeOptions(
        geometry=frozenset({"geom"}),
        mask=frozenset({"run_id"}),
        sort_arrays=frozenset({"sources"}),
    )
    row = {
        "z": 1,
        "geom": shapely.to_wkb(shapely.Point(1, 2)),
        "run_id": "20260101",
        "sources": ["b", "a"],
        "other": ["b", "a"],
        "missing": None,
    }
    normalized = normalize_row(row, schema(z="integer", geom="binary"), options)
    assert list(normalized) == sorted(row)
    assert normalized["geom"] == "POINT (1 2)"
    assert normalized["run_id"] == MASKED
    assert normalized["sources"] == ["a", "b"]
    assert normalized["other"] == ["b", "a"]
    assert normalize_row({"run_id": None}, None, options) == {"run_id": None}
    assert normalize_rows([{"a": 1.0}], None, OPTIONS) == [{"a": 1.0}]
    with pytest.raises(ValueError, match="column 'geom'"):
        normalize_row({"geom": b"\x01"}, None, options)


def test_sort_arrays_everywhere():
    options = NormalizeOptions(sort_arrays=True)
    assert options.sorts("anything")
    assert not OPTIONS.sorts("anything")
    assert normalize_row({"a": [2, 1], "b": [[2], [1]]}, None, options) == {
        "a": [1, 2],
        "b": [[1], [2]],
    }


def test_type_names_and_schema_snapshot():
    snapshot_schema = schema(
        id="long",
        geometry=GEOMETRY_UDT,
        small="short",
        tiny="byte",
        n="integer",
        nothing="null",
        tags={"type": "array", "elementType": "string"},
        attrs={"type": "map", "keyType": "string", "valueType": "double"},
        nested={"type": "struct", "fields": [{"name": "x", "type": "decimal(10,2)"}]},
        other={"type": "udt", "class": "com.example.VectorUDT"},
    )
    columns = schema_snapshot(snapshot_schema)["columns"]
    assert isinstance(columns, list)
    assert [c["name"] for c in columns] == sorted(
        f["name"] for f in snapshot_schema["fields"]
    )
    types = {c["name"]: c["type"] for c in columns}
    assert types == {
        "attrs": "map<string,double>",
        "geometry": "geometry",
        "id": "bigint",
        "n": "int",
        "nested": "struct<x:decimal(10,2)>",
        "nothing": "void",
        "other": "udt<com.example.VectorUDT>",
        "small": "smallint",
        "tags": "array<string>",
        "tiny": "tinyint",
    }
    assert type_name(42) == "42"
    assert type_name({"type": "weird"}) == "weird"
    assert schema_snapshot(
        {"fields": [1, {"name": "a", "type": "string", "nullable": False}]}
    ) == {"columns": [{"name": "a", "nullable": False, "type": "string"}]}
    assert schema_snapshot({}) == {"columns": []}


def test_detect_geometry_columns():
    detected = detect_geometry_columns(
        schema(geometry="binary", shape=GEOMETRY_UDT, wkb="binary", name="string")
    )
    assert detected == {"geometry", "shape"}
    assert detect_geometry_columns(schema(geometry="string")) == set()
    assert detect_geometry_columns(None) == set()
    assert detect_geometry_columns({"fields": "nope"}) == set()


def test_sort_rows_by_key_then_row():
    rows: list[dict[str, object]] = [
        {"id": 10, "v": "b"},
        {"id": 9, "v": "z"},
        {"id": None, "v": "n"},
        {"id": 10, "v": "a"},
        {"id": "x", "v": 1},
        {"id": True, "v": 1},
        {"id": [1], "v": 1},
    ]
    ordered = sort_rows(rows, ["id"])
    assert [row["id"] for row in ordered] == [None, True, 9, 10, 10, "x", [1]]
    assert [row["v"] for row in ordered[3:5]] == ["a", "b"]
    assert sort_rows([{"b": 1}, {"a": 1}]) == [{"a": 1}, {"b": 1}]


def test_canonical_json():
    assert canonical_json({"b": 1, "a": "é"}) == '{"a":"é","b":1}'
    with pytest.raises(ValueError):
        canonical_json({"a": math.nan})

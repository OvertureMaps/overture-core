import datetime
import decimal
import json
import sys
import types
from dataclasses import replace

import pyarrow as pa
import pytest
import shapely

from overture_testkit.errors import ExtractError
from overture_testkit.extract import hooks as hooks_module
from overture_testkit.extract.area import ExtractArea, quote_identifier, quote_literal
from overture_testkit.extract.extractor import ExtractRequest
from overture_testkit.extract.hooks import (
    ClosureHook,
    ClosureInput,
    ClosureRequest,
    resolve_hook,
    resolve_hooks,
    transportation_connectors,
)
from overture_testkit.extract.licenses import (
    check_license,
    is_open_license,
    license_terms,
)
from overture_testkit.extract.source import (
    Location,
    bundle_layout,
    check_not_floating,
    detect_pin,
    require_pin,
)
from overture_testkit.extract.tables import (
    canonical_json,
    content_digest,
    describe_difference,
    kept_metadata,
    plain_table,
    sort_table,
)

from .extract_data import GEO, connectors, places, segments

# --- sources and pins -------------------------------------------------------


def test_location_parsing(tmp_path, monkeypatch):
    s3 = Location.parse("s3://bucket/a/b/")
    assert (s3.scheme, s3.bucket, s3.path, s3.uri) == (
        "s3",
        "bucket",
        "a/b",
        "s3://bucket/a/b",
    )
    assert s3.segments == ("a", "b")
    assert s3.prefix(1).uri == "s3://bucket/a"
    assert s3.child("c/./d").uri == "s3://bucket/a/b/c/d"
    assert s3.child("").uri == s3.uri
    assert s3.child("c").relative_to(s3) == "c"
    assert s3.relative_to(s3) == ""
    assert s3.relative_to(Location.parse("s3://other/a")) is None
    assert Location.parse("s3://bucket/x").relative_to(s3) is None
    monkeypatch.chdir(tmp_path)
    local = Location.parse("rel/dir")
    assert local.uri == (tmp_path.resolve() / "rel" / "dir").as_posix()
    assert Location.parse(f"file://{local.uri}") == local
    assert local.prefix(0).uri == "/"
    for bad in ("", "  ", "gs://bucket/x", "s3://"):
        with pytest.raises(ExtractError):
            Location.parse(bad)
    for bad in ("../up", "/abs"):
        with pytest.raises(ExtractError, match="relative to the data root"):
            s3.child(bad)


@pytest.mark.parametrize(
    "uri",
    [
        "s3://b/places/latest/data",
        "s3://b/places/version=latest/run=1/data",
        "s3://b/places/version=1/run=DEFAULT/data",
        "s3://b/places/version=1/run=*/data",
        "s3://b/release/current/theme=places",
    ],
)
def test_floating_references_are_rejected(uri):
    with pytest.raises(ExtractError, match="floating|glob"):
        check_not_floating(Location.parse(uri))
    with pytest.raises(ExtractError):
        require_pin(Location.parse(uri), object_versions=True)


def test_pins():
    bundle = Location.parse(
        "s3://b/places/version=2026-12-05/run=20261206T003500/data/"
    )
    assert require_pin(bundle, object_versions=False).to_dict() == {
        "kind": "partition",
        "version": "2026-12-05",
        "run": "20261206T003500",
    }
    release = Location.parse("s3://b/release/2026-12-17.0/theme=places/type=place/")
    assert require_pin(release, object_versions=False).to_dict() == {
        "kind": "release",
        "release": "2026-12-17.0",
    }
    assert detect_pin(Location.parse("s3://b/places/version=1/data")) is None
    assert detect_pin(Location.parse("s3://b/release/next/theme=places")) is None
    with pytest.raises(ExtractError, match="is not pinned"):
        require_pin(
            Location.parse("s3://b/places/version=1/data"), object_versions=False
        )
    plain = Location.parse("s3://b/places/data")
    assert require_pin(plain, object_versions=True).kind == "object-versions"
    with pytest.raises(ExtractError, match="need an s3:// source"):
        require_pin(Location.parse("/tmp/places"), object_versions=True)


def test_bundle_layout():
    pinned = "s3://b/x/version=1/run=2"
    source = Location.parse(f"{pinned}/data/theme=places/type=place")
    root, bundle = bundle_layout(source, detect_pin(source), is_file=False)
    assert (root.uri, bundle and bundle.uri) == (f"{pinned}/data", pinned)

    # A "data" directory above the pin is not the bundle's.
    release = Location.parse("s3://b/data/release/2026-12-17.0/theme=places/type=place")
    root, bundle = bundle_layout(release, detect_pin(release), is_file=False)
    assert (root.uri, bundle) == ("s3://b/data/release/2026-12-17.0", None)

    plain = Location.parse(f"{pinned}/theme=places")
    assert bundle_layout(plain, detect_pin(plain), is_file=False) == (plain, None)
    single = Location.parse(f"{pinned}/theme=places/part-0.parquet")
    root, bundle = bundle_layout(single, detect_pin(single), is_file=True)
    assert (root.uri, bundle) == (f"{pinned}/theme=places", None)


# --- licences ---------------------------------------------------------------


def test_license_guard():
    assert is_open_license("CDLA-Permissive-2.0")
    assert is_open_license("odbl-1.0")
    assert is_open_license("(ODbL-1.0 AND CDLA-Permissive-2.0)")
    assert not is_open_license("ODbL-1.0 AND LicenseRef-Proprietary")
    assert license_terms("MIT OR Apache-2.0") == ["MIT", "Apache-2.0"]
    assert check_license("CC0-1.0", acknowledged=False) is False
    with pytest.raises(ExtractError, match="--accept-restricted-license"):
        check_license("LicenseRef-Google", acknowledged=False)
    assert check_license("LicenseRef-Google", acknowledged=True) is True
    for bad in ("", "MIT; rm", "AND"):
        with pytest.raises(ExtractError):
            license_terms(bad)


# --- area -------------------------------------------------------------------


def test_area_bbox_and_buffer():
    area = ExtractArea.parse("10,20,11,21", 0.5)
    assert area.envelope == (9.5, 19.5, 11.5, 21.5)
    assert area.bbox_predicate("bbox") == (
        '"bbox"."xmin" <= 11.5 AND "bbox"."xmax" >= 9.5 AND '
        '"bbox"."ymin" <= 21.5 AND "bbox"."ymax" >= 19.5'
    )
    assert area.wkt.startswith("POLYGON")
    triangle = "POLYGON((0 0, 2 0, 0 2, 0 0))"
    plain = ExtractArea.parse(triangle)
    grown = ExtractArea.parse(triangle, 0.1)
    assert plain.envelope == (0.0, 0.0, 2.0, 2.0)
    assert grown.geometry.contains(plain.geometry)
    for bad_area in ("", "1,2,3", "POLYGON((0 0, 1 1, 0 1, 1 0, 0 0))"):
        with pytest.raises(ExtractError, match="area"):
            ExtractArea.parse(bad_area)
    for bad_buffer in (-1.0, float("inf"), float("nan")):
        with pytest.raises(ExtractError, match="buffer"):
            ExtractArea.parse("0,0,1,1", bad_buffer)


def test_area_keep_mask():
    area = ExtractArea.parse("POLYGON((0 0, 2 0, 0 2, 0 0))")
    bowtie = shapely.from_wkt("POLYGON((1.5 1.5, 3 3, 3 1.5, 1.5 3, 1.5 1.5))")
    assert not bowtie.is_valid
    values = [
        shapely.to_wkb(shapely.Point(0.5, 0.5)),  # inside
        shapely.to_wkb(
            shapely.Point(1.5, 1.5)
        ),  # in the envelope, outside the triangle
        "POINT (0.1 0.1)",  # WKT
        shapely.to_wkb(bowtie),  # invalid: kept when its envelope intersects
        None,
        shapely.to_wkb(shapely.Point()),  # empty
        shapely.to_wkb(shapely.Point(5, 5)),
    ]
    assert area.keep_mask(values, has_bbox=True) == [
        True,
        False,
        True,
        False,
        True,
        True,
        False,
    ]
    assert area.keep_mask([None], has_bbox=False) == [False]
    # DuckDB's own geometry format, say, must not be copied unchecked.
    for bad in (b"\x00\x00\x00\x00 internal", "not wkt", 3):
        with pytest.raises(ExtractError, match="neither WKB nor WKT"):
            area.keep_mask([bad], has_bbox=True)
    wide = ExtractArea.parse("POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))")
    assert wide.keep_mask([shapely.to_wkb(bowtie)], has_bbox=True) == [True]


def test_quoting():
    assert quote_identifier('we"ird') == '"we""ird"'
    assert quote_literal("o'k") == "'o''k'"
    assert quote_literal(7) == "7"
    assert quote_literal(True) == "TRUE"
    assert quote_literal(False) == "FALSE"
    with pytest.raises(ExtractError, match="strings, integers or booleans"):
        quote_literal(1.5)


# --- closure hooks ----------------------------------------------------------


def test_transportation_connectors_hook():
    rows = segments(
        [("s1", [(0, 0), (1, 1)], ["c2", "c1"]), ("s2", [(1, 1), (2, 2)], ["c1", "c3"])]
    )
    requests = transportation_connectors(
        ClosureInput("theme=transportation/type=segment", "uri", rows)
    )
    assert requests == [
        ClosureRequest(
            "theme=transportation/type=connector",
            "id",
            ("c1", "c2", "c3"),
            "connectors referenced by selected segments",
        )
    ]
    older = pa.table({"id": ["s"], "connector_ids": [["c9", None]]})
    assert transportation_connectors(ClosureInput("type=segment", "u", older))[
        0
    ].values == ("c9",)
    assert transportation_connectors(ClosureInput("type=connector", "u", rows)) == []
    assert transportation_connectors(ClosureInput("", "u", rows)) == []
    no_refs = pa.table({"id": ["s"], "connectors": [[]]})
    assert transportation_connectors(ClosureInput("type=segment", "u", no_refs)) == []


def _custom(closure_input):
    return [ClosureRequest("other", "id", ("x",))]


def test_resolve_hooks(monkeypatch):
    builtin = resolve_hook("transportation-connectors")
    assert builtin.required_columns == ("connectors", "connector_ids")

    module = types.SimpleNamespace(
        plain=_custom,
        named=ClosureHook("original", _custom, ("a",)),
        nested=types.SimpleNamespace(hook=_custom),
        value=3,
    )
    monkeypatch.setitem(sys.modules, "litmus_hooks_for_tests", module)

    plain = resolve_hook("litmus_hooks_for_tests:plain")
    assert plain.name == "litmus_hooks_for_tests:plain"
    assert plain(ClosureInput("", "u", pa.table({}))) == [
        ClosureRequest("other", "id", ("x",))
    ]
    named = resolve_hook("litmus_hooks_for_tests:named")
    assert (named.name, named.required_columns) == (
        "litmus_hooks_for_tests:named",
        ("a",),
    )
    assert resolve_hook("litmus_hooks_for_tests:nested.hook").expand is _custom

    entry = types.SimpleNamespace(name="from-entry-point", load=lambda: module.named)
    broken = types.SimpleNamespace(
        name="broken", load=lambda: __import__("no_such_module_x")
    )
    monkeypatch.setattr(hooks_module, "entry_points", lambda group: [entry, broken])
    assert resolve_hook("from-entry-point").name == "from-entry-point"
    with pytest.raises(ExtractError, match="cannot load entry point"):
        resolve_hook("broken")

    for bad, message in [
        ("unknown", "is unknown"),
        ("no_such_module_x:hook", "cannot import"),
        ("litmus_hooks_for_tests:missing", "cannot import"),
        ("litmus_hooks_for_tests:value", "not a ClosureHook or a callable"),
    ]:
        with pytest.raises(ExtractError, match=message):
            resolve_hook(bad)
    with pytest.raises(ExtractError, match="more than once"):
        resolve_hooks(["transportation-connectors", "transportation-connectors"])

    wrong = ClosureHook("wrong", lambda closure_input: ["not a request"])
    with pytest.raises(ExtractError, match="expected ClosureRequest"):
        wrong(ClosureInput("", "u", pa.table({})))
    nothing = ClosureHook("nothing", lambda closure_input: None)
    with pytest.raises(ExtractError, match="expected an iterable"):
        nothing(ClosureInput("", "u", pa.table({})))


# --- tables -----------------------------------------------------------------


def test_sort_and_digest():
    table = pa.table({"id": ["b", None, "a", "a"], "n": [1, 2, 4, 3]})
    ordered = sort_table(table, ["id"])
    assert ordered.to_pylist() == [
        {"id": "a", "n": 3},
        {"id": "a", "n": 4},
        {"id": "b", "n": 1},
        {"id": None, "n": 2},
    ]
    assert sort_table(table, []).column("n").to_pylist() == [3, 4, 1, 2]
    with_metadata = ordered.replace_schema_metadata({b"k": b"v"})
    assert content_digest(ordered) == content_digest(with_metadata)
    assert content_digest(ordered) != content_digest(table)


def test_canonical_json_types():
    row = {
        "b": b"\x00\x01",
        "t": datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc),
        "d": decimal.Decimal("1.50"),
        "delta": datetime.timedelta(seconds=90),
        "other": {1, 2},
    }
    assert json.loads(canonical_json(row)) == {
        "b": "base64:AAE=",
        "d": "1.50",
        "delta": 90.0,
        "other": "{1, 2}",
        "t": "2026-01-02T00:00:00+00:00",
    }


def test_kept_metadata():
    schema = places([]).schema
    kept = json.loads(kept_metadata(schema, schema.names)[b"geo"])
    assert "bbox" not in kept["columns"]["geometry"]
    assert kept["columns"]["geometry"]["covering"]["bbox"]["xmin"] == ["bbox", "xmin"]
    without_bbox = json.loads(kept_metadata(schema, ["id", "geometry"])[b"geo"])
    assert "covering" not in without_bbox["columns"]["geometry"]
    assert kept_metadata(schema, ["id", "bbox"]) == {}
    assert kept_metadata(pa.schema([("id", pa.string())]), ["id"]) == {}
    for raw in (b"not json", b"[]"):
        assert kept_metadata(schema.with_metadata({b"geo": raw}), schema.names) == {}
    odd = dict(GEO, columns={"geometry": {"covering": {"bbox": []}}, "other": 1})
    odd_schema = schema.with_metadata({b"geo": json.dumps(odd).encode()})
    assert json.loads(kept_metadata(odd_schema, [*schema.names, "other"])[b"geo"])[
        "columns"
    ] == {"geometry": {}}
    bad_path = dict(GEO, columns={"geometry": {"covering": {"bbox": {"xmin": "bbox"}}}})
    bad_schema = schema.with_metadata({b"geo": json.dumps(bad_path).encode()})
    assert json.loads(kept_metadata(bad_schema, schema.names)[b"geo"])["columns"] == {
        "geometry": {}
    }


def test_plain_table_unwraps_extension_types():
    class Wkb(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.binary(), "litmus.test.wkb")

        def __arrow_ext_serialize__(self):
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls()

    storage = pa.array([b"\x01"], pa.binary())
    table = pa.table(
        {"g": pa.ExtensionArray.from_storage(Wkb(), storage), "id": ["a"]}
    ).cast(
        pa.schema(
            [pa.field("g", Wkb(), metadata={"k": "v"}), pa.field("id", pa.string())]
        )
    )
    plain = plain_table(table)
    assert plain.schema.field("g").type == pa.binary()
    assert plain.schema.field("g").metadata is None
    assert plain.column("g").to_pylist() == [b"\x01"]


def test_describe_difference():
    old = connectors([("c1", 0, 0), ("c2", 1, 1), ("c3", 2, 2)])
    assert describe_difference("x", old, old) is None
    assert describe_difference("x", None, None) is None
    assert describe_difference("x", None, old) == "x: new part with 3 rows"
    assert describe_difference("x", old, None) == "x: part is gone (had 3 rows)"
    new = connectors([("c1", 0, 0), ("c2", 5, 5), ("c4", 3, 3)])
    assert describe_difference("x", old, new) == (
        "x: 3 -> 3 rows: 1 added, 1 removed, 1 changed (e.g. id c4, c3, c2)"
    )
    no_ids = pa.table({"n": [1, 2, 2]})
    assert describe_difference("y", no_ids, pa.table({"n": [1, 2, 3]})) == (
        "y: 3 -> 3 rows: 1 rows added, 1 removed"
    )
    widened = pa.table({"n": pa.array([1, 2, 2], pa.int32()), "extra": [1, 1, 1]})
    message = describe_difference("y", no_ids.drop_columns([]), widened)
    assert message is not None
    assert "schema changed (added ['extra'], retyped ['n'])" in message
    narrowed = describe_difference("y", widened, no_ids)
    assert narrowed is not None and "removed ['extra']" in narrowed


# --- requests ---------------------------------------------------------------


def test_request_validation_and_round_trip():
    base = {"source": "s", "area": "0,0,1,1", "license": "MIT"}
    minimal = ExtractRequest(source="s", area="0,0,1,1", license="MIT")
    for bad in ({"max_rows": 0}, {"max_scan_rows": 0}, {"max_bytes": 0}, {"limit": 0}):
        with pytest.raises(ExtractError, match="must be positive"):
            replace(minimal, **bad)
    with pytest.raises(ExtractError, match="at least one column"):
        replace(minimal, columns=())
    request = replace(
        minimal,
        columns=("id",),
        closure=("transportation-connectors",),
        buffer_degrees=1,
    )
    assert ExtractRequest.from_dict(request.to_dict(), "x") == request
    assert (
        ExtractRequest.from_dict(
            {**base, "buffer_degrees": 2, "limit": None}, "x"
        ).buffer_degrees
        == 2.0
    )
    for document, message in [
        ([], "must be an object"),
        ({**base, "typo": 1}, "unknown fields"),
        ({"area": "a", "license": "MIT"}, "source: is required"),
        ({**base, "max_rows": "10"}, "wrong type"),
        ({**base, "max_rows": True}, "wrong type"),
        ({**base, "columns": [1]}, "wrong type"),
        ({**base, "source": None}, "wrong type"),
        ({**base, "pin_object_versions": "yes"}, "wrong type"),
    ]:
        with pytest.raises(ExtractError, match=message):
            ExtractRequest.from_dict(document, "x")

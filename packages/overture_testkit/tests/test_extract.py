import hashlib
import json
import sys
import types
from dataclasses import replace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from overture_testkit import cli
from overture_testkit.errors import ExtractError, FixtureError, SourceChangedError
from overture_testkit.extract import (
    ClosureHook,
    ClosureRequest,
    EngineOptions,
    ExtractRequest,
    extract_fixture,
    refresh_fixture,
)
from overture_testkit.extract import extractor as extractor_module
from overture_testkit.fixtures import load_provenance, resolve_fixtures

from .extract_data import PLACES, bundle, connectors, places, segments, write_files

PLACE = "theme=places/type=place"


@pytest.fixture
def source(tmp_path):
    data = bundle(tmp_path / "src", {PLACE: places(PLACES)}, files=2)
    return data / PLACE


def ids(path):
    return pq.read_table(path).column("id").to_pylist()


def request(source, **overrides):
    base = ExtractRequest(
        source=str(source), area="10,20,11,21", license="CDLA-Permissive-2.0"
    )
    return replace(base, **overrides)


def doc(result):
    """The result's litmus.json document, as plain JSON."""
    return json.loads(json.dumps(result.provenance))


def test_extract_writes_fixture_and_provenance(tmp_path, source, monkeypatch):
    monkeypatch.setattr(extractor_module, "_now", lambda: "2026-12-31T00:00:00Z")
    out = tmp_path / "scenario" / "fixtures" / "places"
    result = extract_fixture(request(source, description="tiny", creator="tests"), out)

    data_file = out / "data" / PLACE / "part-00000.parquet"
    assert ids(data_file) == ["p1", "p2", "p3", "p5"]
    assert sorted(
        p.relative_to(out).as_posix() for p in out.rglob("*") if p.is_file()
    ) == [
        f"data/{PLACE}/part-00000.parquet",
        "litmus.json",
        "metadata.json",
        "success",
    ]
    assert json.loads((out / "metadata.json").read_text())["status"] == "success"
    assert result.rows == 4 and result.parts[0].role == "area"
    assert "extracted 4 rows" in result.summary() and "WARNING" not in result.summary()
    assert not list(out.parent.glob(".litmus-*"))

    document = json.loads((out / "litmus.json").read_text())
    assert document == doc(result)
    assert document["synthetic"] is False
    assert document["source"] == source.resolve().as_posix()
    assert document["license"] == "CDLA-Permissive-2.0"
    assert document["tool"] == "litmus fixture extract"
    assert document["tool_version"]
    assert (document["creator"], document["description"]) == ("tests", "tiny")
    assert document["created"] == "2026-12-31T00:00:00Z"
    assert document["license_restricted"] is False
    extract = document["extract"]
    assert extract["request"]["source"] == source.resolve().as_posix()
    assert extract["pin"] == {
        "kind": "partition",
        "version": "2026-12-01",
        "run": "20261201T000000",
    }
    assert extract["bundle_files"] == ["metadata.json", "success"]
    assert extract["area"]["envelope"] == [10.0, 20.0, 11.0, 21.0]
    assert extract["columns"] == {
        "bbox": "bbox",
        "geometry": "geometry",
        "selected": ["id", "version", "bbox", "geometry", "names", "confidence"],
        "order_by": ["id"],
    }
    assert extract["engine"]["name"] == "duckdb"
    (part,) = extract["parts"]
    assert (part["dataset"], part["role"], part["rows"]) == (PLACE, "area", 4)
    assert part["objects"]["count"] == 2
    assert '"bbox"."xmin" <= 11.0' in part["queries"][0]
    assert extract["rows"] == 4
    for entry in extract["files"]:
        content = (out / entry["path"]).read_bytes()
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        assert entry["bytes"] == len(content)

    provenance = load_provenance(out)
    assert provenance.synthetic is False and provenance.tool == "litmus fixture extract"
    fixtures = resolve_fixtures(tmp_path / "scenario", ["fixtures/places/data"])
    assert fixtures["fixtures/places/data"].root == out.resolve()
    geo = json.loads(pq.read_schema(data_file).metadata[b"geo"])
    assert "bbox" not in geo["columns"]["geometry"]


def test_buffer_polygon_and_columns(tmp_path, source):
    small = extract_fixture(request(source, area="10,20,10.5,20.5"), tmp_path / "a")
    assert small.rows == 2
    grown = extract_fixture(
        request(source, area="10,20,10.5,20.5", buffer_degrees=0.1), tmp_path / "b"
    )
    assert ids(tmp_path / "b" / "data" / PLACE / "part-00000.parquet") == [
        "p1",
        "p2",
        "p5",
    ]
    assert doc(grown)["extract"]["area"]["buffer_degrees"] == 0.1

    # The triangle's envelope holds p3, but the triangle does not.
    triangle = "POLYGON((10 20, 11 20, 10 21, 10 20))"
    extract_fixture(request(source, area=triangle), tmp_path / "c")
    assert ids(tmp_path / "c" / "data" / PLACE / "part-00000.parquet") == ["p1", "p2"]

    narrow = extract_fixture(request(source, columns=("names", "id")), tmp_path / "d")
    table = pq.read_table(tmp_path / "d" / "data" / PLACE / "part-00000.parquet")
    assert table.column_names == ["id", "names"]
    assert table.schema.metadata is None
    assert doc(narrow)["extract"]["columns"]["selected"] == ["id", "names"]


def test_column_detection(tmp_path):
    pinned = tmp_path / "version=1" / "run=2"
    rows = places(PLACES)
    write_files(pinned / "geometry_only", rows.drop_columns(["bbox"]))
    result = extract_fixture(request(pinned / "geometry_only"), tmp_path / "geom")
    assert result.rows == 4
    assert doc(result)["extract"]["columns"]["bbox"] is None
    assert "WHERE" not in doc(result)["extract"]["parts"][0]["queries"][0]
    with pytest.raises(ExtractError, match="without a bbox column"):
        extract_fixture(
            request(pinned / "geometry_only", max_scan_rows=3), tmp_path / "x"
        )

    write_files(pinned / "bbox_only", rows.drop_columns(["geometry"]))
    assert extract_fixture(request(pinned / "bbox_only"), tmp_path / "bbox").rows == 4

    write_files(pinned / "neither", rows.drop_columns(["geometry", "bbox"]))
    with pytest.raises(ExtractError, match="no bbox struct or geometry"):
        extract_fixture(request(pinned / "neither"), tmp_path / "x")
    for overrides, message in [
        ({"bbox_column": "names"}, "bbox_column"),
        ({"geometry_column": "missing"}, "geometry_column"),
        ({"columns": ("nope",)}, "columns"),
        ({"order_by": ("names",)}, "nested"),
        ({"order_by": ("nope",)}, "not in the source"),
    ]:
        with pytest.raises(ExtractError, match=message):
            extract_fixture(request(pinned / "bbox_only", **overrides), tmp_path / "x")
    renamed = rows.rename_columns(
        ["key", "version", "box", "shape", "names", "confidence"]
    )
    write_files(pinned / "renamed", renamed)
    result = extract_fixture(
        request(
            pinned / "renamed",
            bbox_column="box",
            geometry_column="shape",
            order_by=("confidence", "key"),
        ),
        tmp_path / "renamed",
    )
    assert result.rows == 4
    assert doc(result)["extract"]["columns"]["order_by"] == ["confidence", "key"]


def test_limits(tmp_path, source):
    with pytest.raises(ExtractError, match="above --max-rows 3"):
        extract_fixture(request(source, max_rows=3), tmp_path / "x")
    with pytest.raises(ExtractError, match="more than 2 rows before the geometry test"):
        extract_fixture(request(source, max_scan_rows=2), tmp_path / "x")
    with pytest.raises(FixtureError, match="above the 1000-byte limit"):
        extract_fixture(request(source, max_bytes=1000), tmp_path / "x")
    assert not (tmp_path / "x").exists()
    assert not list(tmp_path.glob(".litmus-*"))
    extract_fixture(request(source, limit=2, max_rows=2), tmp_path / "limited")
    assert ids(tmp_path / "limited" / "data" / PLACE / "part-00000.parquet") == [
        "p1",
        "p2",
    ]


def test_output_directory_rules(tmp_path, source):
    out = tmp_path / "out"
    extract_fixture(request(source, area="10,20,10.5,20.5"), out)
    with pytest.raises(ExtractError, match="pass --force"):
        extract_fixture(request(source), out)
    (out / "notes.md").write_text("kept")
    extract_fixture(request(source), out, force=True)
    assert len(ids(out / "data" / PLACE / "part-00000.parquet")) == 4
    assert (out / "notes.md").read_text() == "kept"

    other = tmp_path / "other"
    other.mkdir()
    (other / "file.txt").write_text("x")
    with pytest.raises(ExtractError, match="only replaces an existing fixture"):
        extract_fixture(request(source), other, force=True)
    with pytest.raises(ExtractError, match="not a directory"):
        extract_fixture(request(source), other / "file.txt")
    empty = tmp_path / "empty"
    empty.mkdir()
    assert extract_fixture(request(source), empty).rows == 4


def test_layouts(tmp_path, source):
    data_root = source.parent
    result = extract_fixture(
        request(source, data_root=str(data_root)), tmp_path / "rooted"
    )
    assert result.parts[0].file == "data/type=place/part-00000.parquet"
    assert not (tmp_path / "rooted" / "metadata.json").exists()
    assert (
        doc(result)["extract"]["request"]["data_root"] == data_root.resolve().as_posix()
    )
    with pytest.raises(ExtractError, match="does not hold the source"):
        extract_fixture(
            request(source, data_root=str(tmp_path / "elsewhere")), tmp_path / "x"
        )

    single = sorted(source.glob("*.parquet"))[0]
    result = extract_fixture(request(single), tmp_path / "single")
    assert result.parts[0].file == f"data/{PLACE}/part-00000.parquet"
    assert doc(result)["extract"]["parts"][0]["objects"]["count"] == 1

    release = (
        tmp_path / "mirror" / "release" / "2026-12-17.0" / "theme=places" / "type=place"
    )
    write_files(release, places(PLACES))
    result = extract_fixture(request(release), tmp_path / "release")
    assert result.parts[0].file == f"data/{PLACE}/part-00000.parquet"
    assert doc(result)["extract"]["pin"] == {
        "kind": "release",
        "release": "2026-12-17.0",
    }
    assert doc(result)["extract"]["bundle_root"] is None

    empty = tmp_path / "version=1" / "run=2" / "empty"
    empty.mkdir(parents=True)
    (empty / "_SUCCESS").write_text("")
    with pytest.raises(ExtractError, match="has no Parquet files"):
        extract_fixture(request(empty), tmp_path / "x")
    with pytest.raises(ExtractError, match="does not exist"):
        extract_fixture(
            request(tmp_path / "version=1" / "run=2" / "missing"), tmp_path / "x"
        )
    with pytest.raises(ExtractError, match="is not pinned"):
        extract_fixture(request(tmp_path / "mirror"), tmp_path / "x")
    with pytest.raises(ExtractError, match="athena engine reads S3"):
        extract_fixture(request(source), tmp_path / "x", EngineOptions(engine="athena"))


@pytest.fixture
def roads(tmp_path):
    data = bundle(
        tmp_path / "roads",
        {
            "theme=transportation/type=segment": segments(
                [
                    ("s1", [(10.1, 20.1), (10.2, 20.2)], ["c1", "c2"]),
                    ("s2", [(10.2, 20.2), (12.0, 22.0)], ["c2", "c3"]),
                    ("s3", [(15.0, 25.0), (16.0, 26.0)], ["c4"]),
                ]
            ),
            "theme=transportation/type=connector": connectors(
                [
                    ("c1", 10.1, 20.1),
                    ("c2", 10.2, 20.2),
                    ("c3", 12.0, 22.0),
                    ("c4", 15.0, 25.0),
                ]
            ),
        },
    )
    return data


def test_transportation_closure(tmp_path, roads):
    source = roads / "theme=transportation/type=segment"
    result = extract_fixture(
        request(
            source,
            area="10,20,10.5,20.5",
            license="ODbL-1.0",
            columns=("id", "geometry"),
            closure=("transportation-connectors",),
        ),
        tmp_path / "roads-fixture",
    )
    out = tmp_path / "roads-fixture" / "data" / "theme=transportation"
    segments_table = pq.read_table(out / "type=segment" / "part-00000.parquet")
    assert segments_table.column_names == ["id", "geometry"]
    assert segments_table.column("id").to_pylist() == ["s1", "s2"]
    # c3 lies outside the area but s2 references it.
    assert ids(out / "type=connector" / "part-00000.parquet") == ["c1", "c2", "c3"]
    parts = doc(result)["extract"]["parts"]
    assert [(p["dataset"], p["role"], p["rows"]) for p in parts] == [
        ("theme=transportation/type=segment", "area", 2),
        ("theme=transportation/type=connector", "closure", 3),
    ]
    assert parts[1]["reasons"] == [
        "transportation-connectors: connectors referenced by selected segments"
    ]
    assert parts[1]["queries"][0].endswith('WHERE "id" IN (<3 values>) LIMIT 1001')
    assert doc(result)["extract"]["closure"] == ["transportation-connectors"]
    with pytest.raises(ExtractError, match="above --max-rows 4"):
        extract_fixture(
            request(source, closure=("transportation-connectors",), max_rows=4),
            tmp_path / "x",
        )


def test_custom_closure_hooks(tmp_path, roads, monkeypatch):
    source = roads / "theme=transportation/type=connector"
    calls = []

    def neighbours(closure_input):
        calls.append((closure_input.dataset, closure_input.rows.num_rows))
        wanted = {"c1": ("c4", "c1"), "c4": ("c3",)}
        values = [
            v
            for i in closure_input.rows.column("id").to_pylist()
            for v in wanted.get(i, ())
        ]
        return [
            ClosureRequest(closure_input.dataset, "id", tuple(values), "neighbours")
        ]

    module = types.SimpleNamespace(
        neighbours=neighbours,
        empty=lambda closure_input: [ClosureRequest("x", "id", ())],
        bad_column=lambda closure_input: [
            ClosureRequest("theme=transportation/type=segment", "nope", ("a",))
        ],
        missing=lambda closure_input: [ClosureRequest("theme=other", "id", ("a",))],
        unhashable=lambda closure_input: [ClosureRequest("x", "id", ({"a": 1},))],
        hook=ClosureHook("hook", neighbours),
    )
    monkeypatch.setitem(sys.modules, "litmus_closure_tests", module)

    result = extract_fixture(
        request(
            source,
            area="10,20,10.15,20.15",
            closure=("litmus_closure_tests:neighbours", "litmus_closure_tests:empty"),
        ),
        tmp_path / "hooks",
    )
    # c1 pulls in c4, c4 pulls in c3, and c3 asks for nothing.
    assert ids(
        tmp_path
        / "hooks"
        / "data"
        / "theme=transportation/type=connector"
        / "part-00000.parquet"
    ) == [
        "c1",
        "c3",
        "c4",
    ]
    assert calls == [
        ("theme=transportation/type=connector", 1),
        ("theme=transportation/type=connector", 1),
        ("theme=transportation/type=connector", 1),
    ]
    (part,) = doc(result)["extract"]["parts"]
    assert part["reasons"] == ["litmus_closure_tests:neighbours: neighbours"]
    assert len(part["queries"]) == 3
    for hook, message in [
        ("bad_column", "does not have"),
        ("missing", "does not exist"),
        ("unhashable", "strings, integers or booleans"),
    ]:
        with pytest.raises(ExtractError, match=message):
            extract_fixture(
                request(source, closure=(f"litmus_closure_tests:{hook}",)),
                tmp_path / "x",
            )


def test_license_guard(tmp_path, source):
    with pytest.raises(ExtractError, match="not on the open allowlist"):
        extract_fixture(request(source, license="LicenseRef-Partner"), tmp_path / "x")
    assert not (tmp_path / "x").exists()
    result = extract_fixture(
        request(source, license="LicenseRef-Partner", accept_restricted_license=True),
        tmp_path / "private",
    )
    assert result.restricted_license
    assert doc(result)["license_restricted"] is True
    assert "keep this fixture out of public repositories" in result.summary()


def test_refresh_and_check(tmp_path, source):
    out = tmp_path / "fixture"
    extract_fixture(request(source), out)
    original = (out / "litmus.json").read_text()

    assert refresh_fixture(out).status == "unchanged"
    assert (out / "litmus.json").read_text() == original
    checked = refresh_fixture(out, check=True)
    assert (checked.status, checked.ok) == ("matches", True)
    assert "matches a fresh extraction" in checked.summary()

    # Damage the committed fixture: the check reports it, a refresh repairs it.
    data_file = out / "data" / PLACE / "part-00000.parquet"
    table = pq.read_table(data_file)
    pq.write_table(table.slice(0, 3), data_file)
    (out / "metadata.json").unlink()
    checked = refresh_fixture(out, check=True)
    assert not checked.ok
    assert checked.differences == (
        f"data/{PLACE}: 3 -> 4 rows: 1 added, 0 removed, 0 changed (e.g. id p5)",
        "metadata.json: differs from the source bundle's",
    )
    assert len(ids(data_file)) == 3

    document = json.loads(original)
    document["notes"] = "kept by refresh"
    document["description"] = "edited by hand"
    (out / "litmus.json").write_text(json.dumps(document))
    refreshed = refresh_fixture(out)
    assert refreshed.status == "updated"
    assert "re-extracted and rewrote" in refreshed.summary()
    assert len(ids(data_file)) == 4 and (out / "metadata.json").is_file()
    rewritten = json.loads((out / "litmus.json").read_text())
    assert rewritten["notes"] == "kept by refresh"
    assert rewritten["description"] == "edited by hand"
    assert rewritten["extract"]["request"]["description"] == "edited by hand"


def test_refresh_detects_source_changes(tmp_path, source):
    out = tmp_path / "fixture"
    extract_fixture(request(source), out)
    path = sorted(source.glob("*.parquet"))[0]
    moved = places([*PLACES[:2], ("p6", 10.7, 20.7)])
    pq.write_table(moved, path)
    with pytest.raises(SourceChangedError, match="source changed"):
        refresh_fixture(out, check=True)
    result = refresh_fixture(out, check=True, accept_source_change=True)
    # The first source file held p1, p2 and p3; it now holds p1, p2 and p6.
    assert result.differences == (
        f"data/{PLACE}: 4 -> 4 rows: 1 added, 1 removed, 0 changed (e.g. id p6, p3)",
    )
    assert refresh_fixture(out, accept_source_change=True).status == "updated"
    assert ids(out / "data" / PLACE / "part-00000.parquet") == ["p1", "p2", "p5", "p6"]


def test_refresh_rejects_other_fixtures(tmp_path, source):
    out = tmp_path / "fixture"
    with pytest.raises(ExtractError, match="cannot read JSON"):
        refresh_fixture(out)
    out.mkdir()
    (out / "litmus.json").write_text(json.dumps({"synthetic": True, "license": "MIT"}))
    with pytest.raises(ExtractError, match="not an extracted fixture"):
        refresh_fixture(out)
    extract_fixture(request(source), tmp_path / "real")
    document = json.loads((tmp_path / "real" / "litmus.json").read_text())
    for change, message in [
        (lambda d: d["extract"].update(format=99), "is not supported"),
        (lambda d: d.update(extract=[]), "extract: must be an object"),
        (lambda d: d["extract"].update(parts={}), "parts: must be a list"),
        (lambda d: d["extract"]["parts"][0].update(file=1), "file: must be a string"),
        (lambda d: d["extract"]["request"].update(area=1), "wrong type"),
    ]:
        broken = json.loads(json.dumps(document))
        change(broken)
        (out / "litmus.json").write_text(json.dumps(broken))
        with pytest.raises(ExtractError, match=message):
            refresh_fixture(out)


# --- command line -----------------------------------------------------------


def test_cli_extract_and_refresh(tmp_path, source, capsys):
    out = tmp_path / "fixture"
    arguments = [
        "fixture",
        "extract",
        str(source),
        str(out),
        "--area",
        "10,20,10.5,20.5",
        "--license",
        "CDLA-Permissive-2.0",
        "--buffer-degrees",
        "0.1",
        "--columns",
        "id, names",
        "--order-by",
        "id",
        "--limit",
        "3",
        "--max-rows",
        "10",
        "--max-scan-rows",
        "100",
        "--max-bytes",
        "100000",
        "--description",
        "cli",
        "--creator",
        "tests",
        "--athena-table",
        "s3://bucket/x/version=1/run=2=db.table",
    ]
    assert cli.main(arguments) == 0
    assert "extracted 3 rows" in capsys.readouterr().out
    request_record = json.loads((out / "litmus.json").read_text())["extract"]["request"]
    assert request_record["columns"] == ["id", "names"]
    assert request_record["limit"] == 3
    assert cli.main([*arguments, "--force"]) == 0
    assert cli.main(arguments) == 2
    assert "pass --force" in capsys.readouterr().err

    assert cli.main(["fixture", "refresh", str(out), "--check"]) == 0
    assert "matches" in capsys.readouterr().out
    assert cli.main(["fixture", "refresh", str(out)]) == 0
    data_file = out / "data" / PLACE / "part-00000.parquet"
    pq.write_table(pq.read_table(data_file).slice(0, 1), data_file)
    assert cli.main(["fixture", "refresh", str(out), "--check"]) == 1
    assert "differs" in capsys.readouterr().out
    pq.write_table(places([("p9", 10.01, 20.01)]), sorted(source.glob("*.parquet"))[0])
    assert cli.main(["fixture", "refresh", str(out)]) == 1
    assert "source changed" in capsys.readouterr().err
    assert cli.main(["fixture", "refresh", str(out), "--accept-source-change"]) == 0


def test_cli_exit_codes(tmp_path, source, capsys):
    base = ["fixture", "extract", str(source), str(tmp_path / "x"), "--license", "MIT"]
    for extra, message in [
        (["--area", "1,2,3"], "area"),
        (["--area", "10,20,11,21", "--license", "LicenseRef-X"], "allowlist"),
        (["--area", "10,20,11,21", "--engine", "athena"], "athena engine reads S3"),
        (
            ["--area", "10,20,11,21", "--athena-table", "no-equals"],
            "URI=DATABASE.TABLE",
        ),
        (["--area", "10,20,11,21", "--max-rows", "0"], "must be positive"),
    ]:
        assert cli.main([*base, *extra]) == 2
        assert message in capsys.readouterr().err
    unpinned = ["fixture", "extract", str(tmp_path), str(tmp_path / "x")]
    assert cli.main([*unpinned, "--area", "0,0,1,1", "--license", "MIT"]) == 2
    assert "is not pinned" in capsys.readouterr().err
    s3 = [
        "fixture",
        "extract",
        "s3://bucket/a/version=1/run=2/data",
        str(tmp_path / "x"),
    ]
    profile = [
        "--area",
        "0,0,1,1",
        "--license",
        "MIT",
        "--profile",
        "litmus-no-such-profile",
    ]
    assert cli.main([*s3, *profile]) == 3
    assert "litmus-no-such-profile" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        cli.main(
            [
                *s3,
                "--area",
                "0,0,1,1",
                "--license",
                "MIT",
                "--anonymous",
                "--profile",
                "p",
            ]
        )
    with pytest.raises(SystemExit):
        cli.main([*s3, "--area", "0,0,1,1", "--license", "MIT", "--columns", ","])
    with pytest.raises(SystemExit):
        cli.main(["fixture"])
    assert cli.main(["fixture", "refresh", str(tmp_path / "missing")]) == 2


def test_engine_option_validation(tmp_path):
    s3_request = request("s3://bucket/a/version=1/run=2/data")
    with pytest.raises(ExtractError, match="exclude each other"):
        extract_fixture(
            s3_request, tmp_path / "x", EngineOptions(anonymous=True, profile="p")
        )
    with pytest.raises(ExtractError, match="needs credentials"):
        extract_fixture(
            s3_request, tmp_path / "x", EngineOptions(engine="athena", anonymous=True)
        )


def test_duckdb_engine_errors(tmp_path, source, monkeypatch):
    from overture_testkit.errors import EngineError

    broken = source / "part-zzz.parquet"
    broken.write_bytes(b"PAR1 not really parquet PAR1")
    with pytest.raises(EngineError, match="duckdb query"):
        extract_fixture(request(source), tmp_path / "x")
    broken.unlink()
    pinned = tmp_path / "version=1" / "run=2"
    pinned.mkdir(parents=True)
    (pinned / "bad.parquet").write_bytes(b"nope")
    with pytest.raises(EngineError, match="Parquet footer"):
        extract_fixture(request(pinned), tmp_path / "x")

    import builtins

    real_import = builtins.__import__

    def no_duckdb(name, *args, **kwargs):
        if name == "duckdb":
            raise ImportError("no duckdb")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_duckdb)
    with pytest.raises(EngineError, match=r"overture-testkit\[extract\]"):
        extract_fixture(request(source), tmp_path / "x")


def test_types_survive(tmp_path):
    pinned = tmp_path / "version=1" / "run=2" / "typed"
    table = places(PLACES[:1]).append_column(
        "updated", pa.array([1767225600000000], pa.timestamp("us", tz="UTC"))
    )
    write_files(pinned, table)
    extract_fixture(request(pinned), tmp_path / "typed")
    written = pq.read_table(tmp_path / "typed" / "data" / "part-00000.parquet")
    assert written.schema.field("updated").type == pa.timestamp("us", tz="UTC")
    assert written.schema.field("bbox").type == table.schema.field("bbox").type

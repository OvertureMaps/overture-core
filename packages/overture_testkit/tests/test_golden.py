import json

import pytest

from overture_testkit.errors import GoldenError
from overture_testkit.golden import (
    ABSENT,
    PATHS_PER_ROW,
    GoldenDiff,
    PathChange,
    RowChange,
    check_unique_keys,
    compare_output,
    diff_schema,
    golden_paths,
    leaf_changes,
    read_golden,
    render_rows,
    write_golden,
)

SCHEMA = {
    "columns": [
        {"name": "id", "type": "int", "nullable": True},
        {"name": "name", "type": "string", "nullable": True},
    ]
}


def test_write_and_read_round_trip(tmp_path):
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "é"}]
    assert write_golden(tmp_path / "goldens", "out", SCHEMA, rows) is True
    rows_path, schema_path = golden_paths(tmp_path / "goldens", "out")
    assert rows_path.read_text() == '{"id":1,"name":"a"}\n{"id":2,"name":"é"}\n'
    assert json.loads(schema_path.read_text()) == SCHEMA
    assert read_golden(tmp_path / "goldens", "out") == (SCHEMA, rows)
    assert write_golden(tmp_path / "goldens", "out", SCHEMA, rows) is False
    assert write_golden(tmp_path / "goldens", "out", SCHEMA, rows[:1]) is True


def test_line_separator_characters_round_trip(tmp_path):
    rows: list[dict[str, object]] = [{"name": "Caf\u00e9 \u0085 \u2028 \u2029 Bar"}]
    write_golden(tmp_path, "out", SCHEMA, rows)
    assert read_golden(tmp_path, "out") == (SCHEMA, rows)


def test_read_golden_errors(tmp_path):
    with pytest.raises(GoldenError, match="litmus update"):
        read_golden(tmp_path, "out")
    rows_path, schema_path = golden_paths(tmp_path, "out")
    schema_path.write_text("{bad")
    rows_path.write_text("")
    with pytest.raises(GoldenError, match="invalid JSON"):
        read_golden(tmp_path, "out")
    schema_path.write_text("[]")
    with pytest.raises(GoldenError, match="must be a JSON object"):
        read_golden(tmp_path, "out")
    schema_path.write_text("{}")
    rows_path.write_text('{"id": 1}\n\nnot json\n')
    with pytest.raises(GoldenError, match="out.jsonl:3: invalid JSON"):
        read_golden(tmp_path, "out")
    rows_path.write_text("[1]\n")
    with pytest.raises(GoldenError, match="out.jsonl:1: must be a JSON object"):
        read_golden(tmp_path, "out")


def test_diff_schema():
    actual = {
        "columns": [
            {"name": "id", "type": "bigint", "nullable": False},
            {"name": "extra", "type": "double", "nullable": True},
        ]
    }
    assert diff_schema(SCHEMA, actual) == [
        "column 'extra' added (double)",
        "column 'id' type int -> bigint",
        "column 'id' nullable True -> False",
        "column 'name' removed (was string)",
    ]
    assert diff_schema(SCHEMA, SCHEMA) == []
    assert diff_schema({"columns": "x"}, {}) == []


def test_keyed_diff():
    golden = [
        {"id": 1, "name": "a", "score": 1.0},
        {"id": 2, "name": "b", "score": 2.0},
        {"id": 3, "name": "c", "score": 3.0},
    ]
    actual = [
        {"id": 1, "name": "a", "score": 1.0},
        {"id": 2, "name": "B", "score": 2.5},
        {"id": 4, "name": "d", "score": 4.0},
    ]
    diff = compare_output("out", SCHEMA, golden, SCHEMA, actual, ["id"])
    assert not diff.matches
    assert diff.added == [{"id": 4, "name": "d", "score": 4.0}]
    assert diff.removed == [{"id": 3, "name": "c", "score": 3.0}]
    assert diff.changed == [
        RowChange(key={"id": 2}, columns={"name": ("b", "B"), "score": (2.0, 2.5)})
    ]
    summary = diff.summary()
    assert summary.splitlines()[0] == (
        "output 'out': 1 added, 1 removed, 1 changed (golden 3 rows, actual 3 rows)"
    )
    assert '  + {"id":4,"name":"d","score":4.0}' in summary
    assert '  - {"id":3,"name":"c","score":3.0}' in summary
    assert '  ~ id=2: name: "b" -> "B"; score: 2.0 -> 2.5' in summary
    report = diff.to_dict()
    assert report["counts"] == {"added": 1, "removed": 1, "changed": 1}
    assert report["changed"] == [
        {
            "key": {"id": 2},
            "columns": {
                "name": {"golden": "b", "actual": "B"},
                "score": {"golden": 2.0, "actual": 2.5},
            },
            "paths": [
                {"path": "name", "golden": "b", "actual": "B"},
                {"path": "score", "golden": 2.0, "actual": 2.5},
            ],
            "path_count": 2,
        }
    ]


def test_nested_changes_report_leaf_paths():
    long_text = "x" * 400
    golden: list[dict[str, object]] = [
        {
            "id": 1,
            "sources": [
                {"dataset": "meta", "resource": "places", "note": long_text},
                {"dataset": "meta", "resource": "operating_status_signal"},
            ],
            "names": {"primary": "Cafe", "rules": [{"value": "A"}]},
            "attrs": {"opening hours": "9-5", "1": "x"},
            "tags": ["a", "b"],
            "point": {"x": 1.0},
        }
    ]
    actual: list[dict[str, object]] = [
        {
            "id": 1,
            "sources": [
                {"dataset": "meta", "resource": "places", "note": long_text},
                {"dataset": "meta", "resource": "operating_status_feed"},
                {"dataset": "osm", "resource": "nodes"},
            ],
            "names": {"primary": "Café", "rules": [{"value": "A"}], "common": None},
            "attrs": {"opening hours": "9-6", "1": "x"},
            "tags": ["a"],
            "point": 3,
        }
    ]
    diff = compare_output("out", SCHEMA, golden, SCHEMA, actual, ["id"])
    (change,) = diff.changed
    assert [(p.path, p.golden, p.actual) for p in change.paths] == [
        ('attrs["opening hours"]', "9-5", "9-6"),
        ("names.common", ABSENT, None),
        ("names.primary", "Cafe", "Café"),
        ("point", {"x": 1.0}, 3),
        ("sources[1].resource", "operating_status_signal", "operating_status_feed"),
        ("sources[2]", ABSENT, {"dataset": "osm", "resource": "nodes"}),
        ("tags[1]", "b", ABSENT),
    ]
    line = diff.summary().splitlines()[1]
    assert line.startswith('  ~ id=1: attrs["opening hours"]: "9-5" -> "9-6"; ')
    assert (
        'sources[1].resource: "operating_status_signal" -> "operating_status_feed"'
        in line
    )
    assert "names.common: <absent> -> null" in line
    assert 'tags[1]: "b" -> <absent>' in line
    assert "sources[0]" not in line and long_text not in line
    report = diff.to_dict()["changed"]
    assert isinstance(report, list)
    assert report[0]["path_count"] == 7
    assert report[0]["paths"][1] == {"path": "names.common", "actual": None}
    assert report[0]["paths"][6] == {"path": "tags[1]", "golden": "b"}


def test_leaf_paths_per_row_are_bounded():
    golden: list[dict[str, object]] = [{"id": 1, "values": list(range(20))}]
    actual: list[dict[str, object]] = [{"id": 1, "values": [v + 1 for v in range(20)]}]
    diff = compare_output("out", SCHEMA, golden, SCHEMA, actual, ["id"])
    line = diff.summary().splitlines()[1]
    assert line.count("values[") == PATHS_PER_ROW
    assert line.endswith(f"; ... and {20 - PATHS_PER_ROW} more paths")
    report = diff.to_dict(limit=5)["changed"]
    assert isinstance(report, list)
    assert len(report[0]["paths"]) == 5 and report[0]["path_count"] == 20


def test_leaf_changes_of_equal_values():
    assert leaf_changes({"a": [1, {"b": 2}]}, {"a": [1, {"b": 2}]}, "col") == []
    assert repr(ABSENT) == "<absent>"
    assert PathChange("c", ABSENT, 1).to_dict() == {"path": "c", "actual": 1}


def test_sub_path_goldens_live_in_a_subdirectory(tmp_path):
    rows = [{"id": 1}]
    write_golden(tmp_path / "goldens", "bundle", SCHEMA, rows)
    write_golden(tmp_path / "goldens", "bundle/data", SCHEMA, rows)
    assert (tmp_path / "goldens" / "bundle.jsonl").is_file()
    assert (tmp_path / "goldens" / "bundle" / "data.jsonl").is_file()
    assert (tmp_path / "goldens" / "bundle" / "data.schema.json").is_file()
    assert read_golden(tmp_path / "goldens", "bundle/data") == (SCHEMA, rows)


def test_matching_outputs():
    rows = [{"id": 1}]
    diff = compare_output("out", SCHEMA, rows, SCHEMA, rows, ["id"])
    assert diff.matches
    assert diff.summary() == "output 'out': matches golden (1 rows)"
    assert compare_output("out", SCHEMA, rows, SCHEMA, rows).matches


def test_unkeyed_diff_is_a_multiset():
    golden = [{"v": 1}, {"v": 1}, {"v": 2}]
    actual = [{"v": 1}, {"v": 3}, {"v": 3}]
    diff = compare_output("out", SCHEMA, golden, SCHEMA, actual)
    assert diff.added == [{"v": 3}, {"v": 3}]
    assert diff.removed == [{"v": 1}, {"v": 2}]
    assert diff.changed == []


def test_schema_only_change():
    other = {
        "columns": [
            {"name": "id", "type": "bigint", "nullable": True},
            {"name": "name", "type": "string", "nullable": True},
        ]
    }
    diff = compare_output("out", SCHEMA, [], other, [], ["id"])
    assert not diff.matches
    assert "1 schema changes" in diff.headline()
    assert "  schema: column 'id' type int -> bigint" in diff.summary()


def test_duplicate_keys_are_errors():
    rows = [{"id": 1, "v": 1}, {"id": 1, "v": 2}]
    with pytest.raises(GoldenError, match=r"key columns \['id'\] are not unique"):
        compare_output("out", SCHEMA, rows, SCHEMA, [], ["id"])
    with pytest.raises(GoldenError, match="output 'out'"):
        compare_output("out", SCHEMA, [], SCHEMA, rows, ["id"])
    check_unique_keys(rows, [], "no key")


def test_summary_is_bounded():
    diff = GoldenDiff(
        output="out",
        expected_rows=0,
        actual_rows=25,
        schema_changes=[f"change {i}" for i in range(12)],
        added=[{"id": i, "text": "x" * 500} for i in range(25)],
        removed=[{"id": -i} for i in range(11)],
        changed=[RowChange({"id": i}, {"v": (i, i + 1)}) for i in range(13)],
    )
    summary = diff.summary(limit=10)
    assert "  ... and 15 more added rows" in summary
    assert "  ... and 1 more removed rows" in summary
    assert "  ... and 3 more changed rows" in summary
    assert "  ... and 2 more schema changes" in summary
    assert max(len(line) for line in summary.splitlines()) < 200
    added = diff.to_dict(limit=5)["added"]
    assert isinstance(added, list) and len(added) == 5


def test_render_rows_empty():
    assert render_rows([]) == ""

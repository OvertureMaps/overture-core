import json

import pytest

from overture_testkit.errors import GoldenError
from overture_testkit.golden import (
    GoldenDiff,
    RowChange,
    check_unique_keys,
    compare_output,
    diff_schema,
    golden_paths,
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
        }
    ]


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

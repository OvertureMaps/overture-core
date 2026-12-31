import json

import pytest

from overture_testkit.errors import FixtureError
from overture_testkit.fixtures import (
    LEGACY_PROVENANCE_FILE,
    PROVENANCE_FILE,
    check_size,
    directory_size,
    find_fixture_root,
    load_provenance,
    resolve_fixtures,
    stage_fixture,
)

from .helpers import SYNTHETIC, write_fixture


def test_find_fixture_root_walks_up_to_litmus_json(tmp_path):
    root = write_fixture(
        tmp_path, "fixtures/points", files={"type=a/part-0.parquet": "x"}
    )
    assert find_fixture_root(tmp_path, "fixtures/points") == root.resolve()
    assert find_fixture_root(tmp_path, "fixtures/points/type=a") == root.resolve()
    assert (
        find_fixture_root(tmp_path, "fixtures/points/type=a/part-0.parquet")
        == root.resolve()
    )


def test_find_fixture_root_errors(tmp_path):
    write_fixture(tmp_path, "fixtures/bare", provenance=False)
    with pytest.raises(FixtureError, match="has no litmus.json"):
        find_fixture_root(tmp_path, "fixtures/bare")
    with pytest.raises(FixtureError, match="does not exist"):
        find_fixture_root(tmp_path, "fixtures/missing")
    outside = tmp_path.parent / f"{tmp_path.name}-outside"
    outside.mkdir()
    with pytest.raises(FixtureError, match="is outside"):
        find_fixture_root(tmp_path, f"../{outside.name}")


def test_legacy_metadata_json_gets_a_migration_error(tmp_path):
    root = write_fixture(tmp_path, "fixtures/old", provenance=False)
    (root / LEGACY_PROVENANCE_FILE).write_text(json.dumps(SYNTHETIC))
    with pytest.raises(FixtureError, match="rename it to litmus.json") as info:
        find_fixture_root(tmp_path, "fixtures/old/part-0.json")
    assert str(root / LEGACY_PROVENANCE_FILE) in str(info.value)


def test_bundle_metadata_json_is_not_provenance(tmp_path):
    root = write_fixture(tmp_path, "fixtures/bundle", provenance=False)
    (root / LEGACY_PROVENANCE_FILE).write_text('{"status": "success"}')
    with pytest.raises(FixtureError, match="has no litmus.json") as info:
        find_fixture_root(tmp_path, "fixtures/bundle")
    assert "staged as data" in str(info.value)
    (root / LEGACY_PROVENANCE_FILE).write_text("not json")
    with pytest.raises(FixtureError, match="has no litmus.json"):
        find_fixture_root(tmp_path, "fixtures/bundle")
    (root / PROVENANCE_FILE).write_text(json.dumps(SYNTHETIC))
    assert find_fixture_root(tmp_path, "fixtures/bundle") == root.resolve()


def test_scenario_directory_itself_can_be_the_fixture(tmp_path):
    (tmp_path / PROVENANCE_FILE).write_text(
        json.dumps(
            {
                "synthetic": False,
                "source": "osm",
                "license": "ODbL-1.0",
                "creator": "me",
            }
        )
    )
    (tmp_path / "data.csv").write_text("a\n")
    assert find_fixture_root(tmp_path, "data.csv") == tmp_path.resolve()


def test_load_provenance_valid(tmp_path):
    root = write_fixture(
        tmp_path,
        provenance={
            "synthetic": False,
            "source": "Overture 2026-12-17 places",
            "license": "CDLA-Permissive-2.0",
            "creator": "Overture",
            "tool": "extract.py",
            "notes": "tiny",
        },
    )
    provenance = load_provenance(root)
    assert provenance.synthetic is False
    assert provenance.source == "Overture 2026-12-17 places"
    assert provenance.license == "CDLA-Permissive-2.0"
    assert provenance.creator == "Overture" and provenance.tool == "extract.py"
    assert provenance.extra == {"notes": "tiny"}


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"license": "CC0-1.0", "tool": "t"}, "synthetic: is required"),
        (
            {"synthetic": "yes", "license": "CC0-1.0", "tool": "t"},
            "synthetic: is required",
        ),
        (
            {"synthetic": False, "license": "CC0-1.0", "tool": "t"},
            "source: is required",
        ),
        ({"synthetic": True, "tool": "t"}, "license: is required"),
        (
            {"synthetic": True, "license": "", "tool": "t"},
            "license: must be a non-empty string",
        ),
        ({"synthetic": True, "license": "CC0-1.0"}, "creator or tool"),
        ({"synthetic": True, "license": "CC0-1.0", "tool": 3}, "tool: must be"),
    ],
)
def test_load_provenance_errors(tmp_path, document, message):
    root = write_fixture(tmp_path, provenance=document)
    with pytest.raises(FixtureError, match=message) as info:
        load_provenance(root)
    assert str(root / PROVENANCE_FILE) in str(info.value)


def test_load_provenance_unreadable(tmp_path):
    root = tmp_path / "f"
    root.mkdir()
    (root / PROVENANCE_FILE).write_text("{not json")
    with pytest.raises(FixtureError, match="cannot read JSON"):
        load_provenance(root)
    (root / PROVENANCE_FILE).write_text("[1]")
    with pytest.raises(FixtureError, match="must be a JSON object"):
        load_provenance(root)


def test_resolve_fixtures_shares_one_fixture_per_root(tmp_path):
    write_fixture(tmp_path, "fixtures/points", files={"a.json": "{}", "b.json": "{}"})
    resolved = resolve_fixtures(
        tmp_path, ["fixtures/points/a.json", "fixtures/points/b.json"]
    )
    first, second = resolved.values()
    assert first is second
    assert first.relative_root == "fixtures/points"


def test_size_limit(tmp_path):
    write_fixture(tmp_path, files={"big.bin": b"x" * 2048, ".hidden": b"x" * 10_000})
    (tmp_path / "__pycache__").mkdir()
    (tmp_path / "__pycache__" / "skip.pyc").write_bytes(b"x" * 10_000)
    total, largest = directory_size(tmp_path)
    assert 2048 < total < 3000
    assert largest[0][1].name == "big.bin"
    assert check_size(tmp_path, 4096) == total
    with pytest.raises(FixtureError, match="above the 0.00 MB limit") as info:
        check_size(tmp_path, 1024)
    assert "big.bin" in str(info.value)
    assert "--max-bytes" in str(info.value)


def test_stage_fixture_keeps_metadata_json_and_skips_provenance(tmp_path):
    root = write_fixture(
        tmp_path,
        files={
            "_SUCCESS": "",
            "success": "",
            "metadata.json": "{}",
            "part-0.parquet": "p",
            ".part-0.parquet.crc": "c",
            "type=a/part-1.parquet": "q",
            "__pycache__/x.pyc": "z",
        },
    )
    target = tmp_path / "staged"
    copied = stage_fixture(root, target)
    names = sorted(p.relative_to(target).as_posix() for p in copied)
    assert names == [
        "_SUCCESS",
        "metadata.json",
        "part-0.parquet",
        "success",
        "type=a/part-1.parquet",
    ]
    assert not (target / PROVENANCE_FILE).exists()

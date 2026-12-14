"""Tests for engine-neutral Violation Store contracts."""

import pytest

from overture_core.entity_violations import (
    RowCheck,
    ViolatingEntityIdentifier,
    identify_by_first_source,
)
from overture_core.iceberg.tables import table_spec


def test_feature_violation_table_spec_preserves_fields_and_nullability():
    spec = table_spec("entity_violations")
    assert tuple(field["name"] for field in spec.fields) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "severity",
        "geometry",
        "context",
        "counterpart",
    )
    assert tuple(field["nullable"] for field in spec.fields) == (
        False,
        False,
        False,
        True,
        False,
        False,
        True,
        True,
    )
    assert spec.partition_by == (
        "violation_name",
        "bucket(20, dataset)",
    )
    assert spec.properties == (
        ("vacuum_max_snapshot_age_seconds", "2592000"),
        ("format", "parquet"),
        ("write_compression", "zstd"),
    )
    assert spec.fields[-1]["fields"] == (
        {"name": "dataset", "type": "string", "nullable": True},
        {"name": "id", "type": "string", "nullable": True},
        {"name": "version", "type": "string", "nullable": True},
    )


def test_fast_forward_table_spec_preserves_fields():
    spec = table_spec("entity_fast_forward")
    assert tuple(field["name"] for field in spec.fields) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "status",
        "created_by",
        "created_date",
    )
    assert spec.partition_by == ("violation_name",)


def test_entity_violations_contract_matches_legacy_omf_schema():
    spec = table_spec("entity_violations")
    assert [
        (field["name"], field["type"], field["nullable"]) for field in spec.fields
    ] == [
        ("dataset", "string", False),
        ("violation_name", "string", False),
        ("id", "string", False),
        ("version", "string", True),
        ("severity", "integer", False),
        ("geometry", "binary", False),
        ("context", "string", True),
        ("counterpart", "struct", True),
    ]
    assert spec.fields[-1]["fields"] == (
        {"name": "dataset", "type": "string", "nullable": True},
        {"name": "id", "type": "string", "nullable": True},
        {"name": "version", "type": "string", "nullable": True},
    )
    assert spec.partition_by == (
        "violation_name",
        "bucket(20, dataset)",
    )


def test_row_check_fails_unless():
    check = RowCheck.fails_unless(
        "must_pass",
        "ok",
        severity=-1,
        context="map('id', CAST(id AS STRING))",
    )
    assert check.name == "must_pass"
    assert check.fails_when == "NOT COALESCE(ok, false)"
    assert check.severity == -1


@pytest.mark.parametrize("passes_when", ["", "  ", "true; DROP TABLE t"])
def test_fails_unless_rejects_empty_or_untrusted_expression(passes_when):
    with pytest.raises(ValueError, match="passes_when"):
        RowCheck.fails_unless("must_pass", passes_when)


@pytest.mark.parametrize(
    ("name", "expression"),
    [
        ("", "true"),
        ("Bad", "true"),
        ("a/b", "true"),
        ("x", ""),
        ("x", "true; DROP TABLE t"),
    ],
)
def test_row_check_validates_names_and_expressions(name, expression):
    with pytest.raises(ValueError):
        RowCheck(name, expression)


def test_identifier_reads_first_source():
    identifier = identify_by_first_source()
    assert identifier.dataset == "sources[0].dataset"
    assert identifier.id == "id"
    assert identifier.version == "sources[0].update_time"


def test_identifier_validates_expressions():
    with pytest.raises(ValueError, match="ViolatingEntityIdentifier.id"):
        ViolatingEntityIdentifier(dataset="'d'", id="true; DROP TABLE t", version="0")

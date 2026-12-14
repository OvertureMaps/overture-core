"""Tests for engine-neutral Violation Store contracts."""

import pytest

from overture_core.entity_violations import (
    ENTITY_FAST_FORWARD_FIELDS,
    FEATURE_VIOLATIONS_CONTRACT,
    FEATURE_VIOLATIONS_FIELDS,
    get_entity_fast_forward_contract,
    get_feature_violations_contract,
    parse_csv_list,
)
from overture_core.entity_violations import (
    RowCheck,
    ViolatingEntityIdentifier,
    identify_by_first_source,
)


def test_feature_violation_contract_preserves_fields_and_nullability():
    contract = get_feature_violations_contract()
    assert tuple(field["name"] for field in contract["fields"]) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "severity",
        "geometry",
        "context",
        "counterpart",
    )
    assert tuple(field["nullable"] for field in contract["fields"]) == (
        False,
        False,
        False,
        True,
        False,
        False,
        True,
        True,
    )
    assert contract["partition_by"] == (
        "violation_name",
        "bucket(20, dataset)",
    )
    assert contract["properties"] == (
        ("vacuum_max_snapshot_age_seconds", "2592000"),
        ("format", "parquet"),
        ("write_compression", "zstd"),
    )
    assert contract["merge_key"] == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "counterpart",
    )
    assert contract["fields"] == FEATURE_VIOLATIONS_FIELDS
    assert contract == FEATURE_VIOLATIONS_CONTRACT


def test_fast_forward_contract_preserves_fields():
    contract = get_entity_fast_forward_contract()
    assert tuple(field["name"] for field in contract["fields"]) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "status",
        "created_by",
        "created_date",
    )
    assert contract["partition_by"] == ("violation_name",)
    assert contract["fields"] == ENTITY_FAST_FORWARD_FIELDS
    assert contract["merge_key"] == ()
    assert contract["update_columns"] == ()


def test_parse_csv_list():
    assert parse_csv_list("a, 'b', c", drop_empty=True) == ["a", "b", "c"]
    values = ["a", "b"]
    assert parse_csv_list(values) is values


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

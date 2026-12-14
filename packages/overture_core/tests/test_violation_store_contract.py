"""Tests for engine-neutral Violation Store contracts."""

import pytest

from overture_core.entity_violations import (
    ENTITY_FAST_FORWARD_FIELDS,
    FEATURE_VIOLATIONS_FIELDS,
    FeatureViolation,
    ViolationCounterpart,
    get_entity_fast_forward_contract,
    get_feature_violations_contract,
    parse_csv_list,
)
from overture_core.entity_violations import (
    RowCheck,
    ViolatingEntityIdentifier,
    identify_by_first_source,
    invalid_geometry_check,
)


def test_feature_violation_contract_preserves_fields_and_nullability():
    contract = get_feature_violations_contract()
    assert tuple(field.name for field in contract) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "severity",
        "geometry",
        "context",
        "counterpart",
    )
    assert tuple(field.nullable for field in contract) == (
        False,
        False,
        False,
        True,
        False,
        False,
        True,
        True,
    )
    assert contract[-1].fields == FEATURE_VIOLATIONS_FIELDS[-1].fields


def test_fast_forward_contract_preserves_fields():
    assert tuple(field.name for field in get_entity_fast_forward_contract()) == (
        "dataset",
        "violation_name",
        "id",
        "version",
        "status",
        "created_by",
        "created_date",
    )
    assert get_entity_fast_forward_contract() == ENTITY_FAST_FORWARD_FIELDS


def test_feature_violation_and_counterpart_are_frozen_values():
    counterpart = ViolationCounterpart("OpenStreetMap", "123", "1")
    row = FeatureViolation(
        "OpenStreetMap",
        "invalid",
        "123",
        "1",
        1,
        b"\x01",
        '{"reason":"bad"}',
        counterpart,
    )
    assert row.counterpart == counterpart
    with pytest.raises(AttributeError):
        row.severity = 2  # ty: ignore[invalid-assignment]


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


def test_identifier_and_geometry_checks():
    identifier = identify_by_first_source()
    assert identifier.dataset == "sources[0].dataset"
    assert identifier.id == "id"
    assert identifier.version == "sources[0].update_time"

    check = invalid_geometry_check(
        "invalid",
        precision=7,
        context={"row": "CAST(id AS STRING)"},
    )
    assert "ST_ReducePrecision" in check.fails_when
    assert "'row', CAST(id AS STRING)" in check.context


def test_identifier_validates_expressions():
    with pytest.raises(ValueError, match="ViolatingEntityIdentifier.id"):
        ViolatingEntityIdentifier(dataset="'d'", id="true; DROP TABLE t", version="0")

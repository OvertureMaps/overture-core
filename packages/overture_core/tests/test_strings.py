"""Tests for generic Python string helpers."""

from overture_core.strings import parse_csv_list


def test_parse_csv_list():
    assert parse_csv_list("a, 'b', c", drop_empty=True) == ["a", "b", "c"]
    values = ["a", "b"]
    assert parse_csv_list(values) is values

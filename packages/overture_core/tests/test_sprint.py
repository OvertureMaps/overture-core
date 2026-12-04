"""Tests for the sprint-date helpers.

The history DAG run for day D tags the snapshot as of OSC day D-1, so the
sprint-reset snapshot day is the reset Sunday minus one for every day of the
sprint.
"""

import datetime

import pytest

from overture_core.sprint import (
    get_current_sprint_ds,
    get_last_sprint_day_ds,
    get_latest_sprint_ds,
    get_next_sprint_ds,
    get_sprint_reset_snapshot_ds,
    is_last_sprint_day,
    is_sprint_reset,
)


@pytest.mark.parametrize(
    "date_str, sprint_ds",
    [
        ("2026-09-13", "2026-09-13"),  # Sunday: the reset day itself
        ("2026-09-14", "2026-09-13"),  # Monday
        ("2026-09-16", "2026-09-13"),  # Wednesday
        ("2026-09-19", "2026-09-13"),  # Saturday: last day of the sprint
        ("2026-09-20", "2026-09-20"),  # next Sunday: new sprint
    ],
)
def test_current_sprint_ds_is_the_sunday_of_the_week(date_str, sprint_ds):
    assert get_current_sprint_ds(date_str) == sprint_ds
    assert is_sprint_reset(date_str) == (date_str == sprint_ds)


@pytest.mark.parametrize(
    "date_str, next_sprint_ds, last_day",
    [
        ("2026-09-13", "2026-09-20", "2026-09-19"),  # reset Sunday
        ("2026-09-18", "2026-09-20", "2026-09-19"),  # Friday
        ("2026-09-19", "2026-09-20", "2026-09-19"),  # Saturday: last day
        ("2026-09-20", "2026-09-27", "2026-09-26"),  # next reset
        ("2026-12-29", "2027-01-03", "2027-01-02"),  # year boundary
    ],
)
def test_next_sprint_and_last_sprint_day(date_str, next_sprint_ds, last_day):
    assert get_next_sprint_ds(date_str) == next_sprint_ds
    assert get_last_sprint_day_ds(date_str) == last_day
    assert is_last_sprint_day(date_str) == (date_str == last_day)


@pytest.mark.parametrize(
    "date_str, snapshot_ds",
    [
        ("2026-09-13", "2026-09-12"),
        ("2026-09-14", "2026-09-12"),
        ("2026-09-19", "2026-09-12"),
        ("2026-09-20", "2026-09-19"),
        # Month and year boundaries: reset Sunday 2026-03-01 / 2026-11-01,
        # snapshot the last day of the previous month
        ("2026-03-04", "2026-02-28"),
        ("2026-11-01", "2026-10-31"),
        # Reset Sunday 2027-01-03 has its snapshot in the same year; the reset
        # covering 2027-01-01 (Friday) is Sunday 2026-12-27
        ("2027-01-01", "2026-12-26"),
    ],
)
def test_sprint_reset_snapshot_ds_is_the_day_before_the_reset(date_str, snapshot_ds):
    assert get_sprint_reset_snapshot_ds(date_str) == snapshot_ds


def test_sprint_reset_snapshot_ds_is_stable_across_the_sprint():
    days = [f"2026-09-{d:02d}" for d in range(13, 20)]
    assert {get_sprint_reset_snapshot_ds(d) for d in days} == {"2026-09-12"}


@pytest.mark.parametrize(
    "today, expected",
    [
        ("2026-09-19", "2026-09-12"),  # Saturday: the previous Saturday
        ("2026-09-20", "2026-09-19"),  # Sunday
        ("2026-09-25", "2026-09-19"),  # Friday
    ],
)
def test_latest_sprint_ds_is_the_previous_saturday(today, expected):
    assert get_latest_sprint_ds(datetime.date.fromisoformat(today)) == expected


def test_latest_sprint_ds_defaults_to_today(monkeypatch):
    class FrozenDate(datetime.date):
        @classmethod
        def today(cls):
            return cls(2026, 9, 20)

    monkeypatch.setattr("overture_core.sprint.datetime.date", FrozenDate)
    assert get_latest_sprint_ds() == "2026-09-19"

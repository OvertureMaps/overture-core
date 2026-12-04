"""Sprint calendar date helpers.

A sprint starts on a Sunday (the sprint-reset day) and ends the following
Saturday. All dates are ``YYYY-MM-DD`` strings.
"""

import datetime


def get_current_sprint_ds(date_str: str) -> str:
    """Return the sprint-reset day (the Sunday of the week) for the given date.

    >>> get_current_sprint_ds("2026-09-16")
    '2026-09-13'
    """
    date_obj = datetime.datetime.strptime(date_str, "%Y-%m-%d").date()
    offset_to_sunday = (date_obj.weekday() + 1) % 7
    session = date_obj - datetime.timedelta(days=offset_to_sunday)
    return session.strftime("%Y-%m-%d")


def is_sprint_reset(date_str: str) -> bool:
    """Return True if the given date is a sprint-reset day (a Sunday)."""
    return date_str == get_current_sprint_ds(date_str)


def get_next_sprint_ds(date_str: str) -> str:
    """Return the sprint-reset day that starts the sprint after the given date's."""
    sprint_ds = datetime.date.fromisoformat(get_current_sprint_ds(date_str))
    return (sprint_ds + datetime.timedelta(weeks=1)).isoformat()


def get_last_sprint_day_ds(date_str: str) -> str:
    """Return the last day of the given date's sprint, the day before the next reset."""
    next_sprint_ds = datetime.date.fromisoformat(get_next_sprint_ds(date_str))
    return (next_sprint_ds - datetime.timedelta(days=1)).isoformat()


def is_last_sprint_day(date_str: str) -> bool:
    """Return True if the given date is the last day of its sprint (a Saturday)."""
    return date_str == get_last_sprint_day_ds(date_str)


def get_sprint_reset_snapshot_ds(date_str: str) -> str:
    """Return the history-table tag day holding the sprint-reset OSM snapshot.

    This is the day before the given date's sprint-reset day.

    >>> get_sprint_reset_snapshot_ds("2026-09-16")
    '2026-09-12'
    """
    sprint_ds = datetime.datetime.strptime(
        get_current_sprint_ds(date_str), "%Y-%m-%d"
    ).date()
    return (sprint_ds - datetime.timedelta(days=1)).strftime("%Y-%m-%d")


def get_latest_sprint_ds(today: datetime.date | None = None) -> str:
    """Return the previous Saturday relative to *today* (default: now), as a date string.

    When *today* is a Saturday, the result is the Saturday a week earlier.

    >>> get_latest_sprint_ds(datetime.date(2026, 9, 16))
    '2026-09-12'
    """
    today = today or datetime.date.today()
    # Saturday is weekday 5 (Monday=0, Sunday=6)
    days_to_subtract = (today.weekday() + 2) % 7
    if days_to_subtract == 0:
        days_to_subtract = 7

    previous_saturday = today - datetime.timedelta(days=days_to_subtract)
    return previous_saturday.strftime("%Y-%m-%d")

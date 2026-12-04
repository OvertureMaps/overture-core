"""Tags on the OSM full-history Iceberg table.

The history table is tagged ``ds-<YYYY-MM-DD>`` for the OSC day its state runs
through. Consumers read a day with ``VERSION AS OF`` that tag.
"""

from collections.abc import Iterable
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyiceberg.table import Table

HISTORY_TAG_PREFIX = "ds-"


class MissingHistoryTags(LookupError):
    """A history table lacks tags a run is about to read.

    Attributes:
        missing: The absent tags, sorted.
        latest: Up to the three newest ``ds-`` tags present, oldest first.
    """

    def __init__(self, missing: list[str], latest: list[str]) -> None:
        super().__init__(f"history table has no tag(s) {missing}")
        self.missing = missing
        self.latest = latest


def history_tag_name(ds: str) -> str:
    """Tag naming the table state through OSC day *ds* (``YYYY-MM-DD``).

    Raises:
        ValueError: *ds* is not a zero-padded ``YYYY-MM-DD`` date.
    """
    if datetime.strptime(ds, "%Y-%m-%d").strftime("%Y-%m-%d") != ds:
        raise ValueError("ds must use YYYY-MM-DD format")
    return f"{HISTORY_TAG_PREFIX}{ds}"


def resolve_history_tags(table: "Table", days: Iterable[str]) -> dict[str, str]:
    """Map the tag for each OSC day to its snapshot ID.

    Args:
        table: The loaded history table.
        days: OSC days (``YYYY-MM-DD``) a run will read.

    Returns:
        ``{tag: snapshot_id}`` for the requested days.

    Raises:
        MissingHistoryTags: One or more tags are absent.
    """
    refs = table.refs()
    wanted = [history_tag_name(ds) for ds in days]
    missing = sorted(tag for tag in wanted if tag not in refs)
    if missing:
        present = sorted(ref for ref in refs if ref.startswith(HISTORY_TAG_PREFIX))
        raise MissingHistoryTags(missing, present[-3:])
    return {tag: str(refs[tag].snapshot_id) for tag in wanted}

"""Unit tests for the OSM history table tag helpers."""

from unittest import mock

import pytest

from overture_core.iceberg.osm_history import (
    HISTORY_TAG_PREFIX,
    MissingHistoryTags,
    history_tag_name,
    resolve_history_tags,
)


def _table(**tag_snapshot_ids: int):
    table = mock.Mock()
    table.refs.return_value = {
        tag.replace("_", "-"): mock.Mock(snapshot_id=snapshot_id)
        for tag, snapshot_id in tag_snapshot_ids.items()
    }
    return table


class TestHistoryTagName:
    def test_prefixes_the_day(self):
        assert history_tag_name("2026-09-15") == f"{HISTORY_TAG_PREFIX}2026-09-15"

    @pytest.mark.parametrize("ds", ["2026-9-15", "20260915", "2026-02-30", ""])
    def test_rejects_malformed_days(self, ds):
        with pytest.raises(ValueError):
            history_tag_name(ds)


class TestResolveHistoryTags:
    def test_maps_tags_to_snapshot_ids(self):
        table = _table(ds_2026_09_14=1, ds_2026_09_15=2)
        assert resolve_history_tags(table, ["2026-09-15", "2026-09-14"]) == {
            "ds-2026-09-15": "2",
            "ds-2026-09-14": "1",
        }

    def test_reports_missing_tags_and_the_newest_present(self):
        table = _table(
            ds_2026_09_11=1, ds_2026_09_12=2, ds_2026_09_13=3, ds_2026_09_14=4
        )
        with pytest.raises(MissingHistoryTags) as excinfo:
            resolve_history_tags(table, ["2026-09-16", "2026-09-15"])
        assert excinfo.value.missing == ["ds-2026-09-15", "ds-2026-09-16"]
        assert excinfo.value.latest == [
            "ds-2026-09-12",
            "ds-2026-09-13",
            "ds-2026-09-14",
        ]

    def test_ignores_non_history_refs_when_listing_latest(self):
        table = mock.Mock()
        table.refs.return_value = {"main": mock.Mock(snapshot_id=9)}
        with pytest.raises(MissingHistoryTags) as excinfo:
            resolve_history_tags(table, ["2026-09-15"])
        assert excinfo.value.latest == []

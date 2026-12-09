"""Tests for `pairs_needing_processing`."""

import pytest

from overture_core.bundle import selection
from overture_core.bundle.bundle import SourceIngestBundle
from overture_core.bundle.store import InMemoryBundleStore
from overture_core.cloud.aws.object import parse_s3_uri

_PROVIDER = "openaddresses"


def _ingest(resource: str, run: str, store: InMemoryBundleStore) -> SourceIngestBundle:
    return SourceIngestBundle(
        provider=_PROVIDER,
        resource=resource,
        bucket="feeds-bucket",
        version="7",
        run=run,
        store=store,
    )


@pytest.fixture
def store() -> InMemoryBundleStore:
    """Version 7 has a successful run for one resource in this run (r2) and one in an earlier run (r1)."""
    store = InMemoryBundleStore()
    store.write(*parse_s3_uri(_ingest("same_run_done", "r2", store).success_uri))
    store.write(*parse_s3_uri(_ingest("earlier_run_done", "r1", store).success_uri))
    return store


def _pairs(
    store: InMemoryBundleStore,
) -> list[tuple[SourceIngestBundle, dict[str, str]]]:
    return [
        (_ingest(resource, "r2", store), {"resource": resource})
        for resource in ("same_run_done", "earlier_run_done", "not_done")
    ]


def test_keeps_only_pairs_without_a_successful_run(store):
    pairs = _pairs(store)
    assert selection.pairs_needing_processing(pairs, force=False, store=store) == [
        (pairs[2][0], {"resource": "not_done"})
    ]


def test_force_keeps_every_pair(store):
    pairs = _pairs(store)
    assert selection.pairs_needing_processing(pairs, force=True, store=store) == pairs


def test_empty_pairs_return_empty_list(store):
    assert selection.pairs_needing_processing([], force=False, store=store) == []


def test_store_defaults_to_s3_bundle_store(store, monkeypatch):
    monkeypatch.setattr(selection, "S3BundleStore", lambda: store)
    pairs = _pairs(store)
    assert [p[1] for p in selection.pairs_needing_processing(pairs, force=False)] == [
        {"resource": "not_done"}
    ]

"""Tests for SourceRawBundle latest-version/earliest-run lookup and freshness."""

from __future__ import annotations

import datetime
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from typing import Any

import boto3
import pytest

from overture_core.bundle.bundle import (
    ProviderResourceIndex,
    SourceRawBundle,
    parse_partition_date,
)
from overture_core.bundle.freshness import (
    SourceFreshness,
    SourceSpec,
    check_freshness,
    received_date,
    summarize,
)
from overture_core.bundle.store import InMemoryBundleStore

BUCKET = "bkt"
TODAY = datetime.date(2026, 11, 4)


def _spec(
    provider: str,
    resource: str | None = None,
    frequency: str = "Monthly",
    max_age_days: int | None = 39,
) -> SourceSpec:
    return SourceSpec(
        provider=provider,
        resource=resource or provider,
        frequency=frequency,
        max_age_days=max_age_days,
    )


def _put_run(
    store: InMemoryBundleStore,
    provider: str,
    resource: str,
    version: str,
    run: str,
    *,
    success: bool = True,
    root: str = "datasets",
    bucket: str = BUCKET,
    markers: tuple[str, ...] = ("success",),
) -> None:
    prefix = (
        f"{root}/provider={provider}/resource={resource}/version={version}/run={run}"
    )
    store.write(bucket, f"{prefix}/data/part-0.parquet", b"x")
    if success:
        for marker in markers:
            store.write(bucket, f"{prefix}/{marker}")


def _check(
    store: InMemoryBundleStore,
    specs: list[SourceSpec],
    *,
    today: datetime.date = TODAY,
) -> dict[str, SourceFreshness]:
    return {r.label: r for r in check_freshness(specs, BUCKET, today, store=store)}


class TestParsePartitionDate:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("20261102T110000", datetime.date(2026, 11, 2)),
            ("2026-10-12", datetime.date(2026, 10, 12)),
            ("20260930", datetime.date(2026, 9, 30)),
            ("2000-01-01", datetime.date(2000, 1, 1)),
        ],
    )
    def test_dates(self, value: str, expected: datetime.date) -> None:
        assert parse_partition_date(value) == expected

    @pytest.mark.parametrize(
        "value",
        [
            "2021",
            "2645",
            "947872",
            "10000000",
            "19991231",
            "1999-12-31",
            "20261340",
            "20260230T000000",
            "latest",
            "",
        ],
    )
    def test_non_dates(self, value: str) -> None:
        assert parse_partition_date(value) is None


class TestReceivedDate:
    def test_earlier_of_both_or_single_valid_side(self) -> None:
        assert received_date("2026-04-14", "20261001T000000") == datetime.date(
            2026, 4, 14
        )
        assert received_date("2026-10-12", "20261010T000000") == datetime.date(
            2026, 10, 10
        )
        assert received_date("947872", "20260808T000000") == datetime.date(2026, 8, 8)
        assert received_date("2026-10-12", "manual") == datetime.date(2026, 10, 12)
        assert received_date("2021", "manual") is None


class TestLatestVersionEarliestRun:
    def test_natural_order_and_earliest_successful_run(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "oa", "at", "947872", "20260801T000000")
        _put_run(store, "oa", "at", "1000001", "20261101T000000", success=False)
        _put_run(store, "oa", "at", "1000001", "20261102T120000")
        _put_run(store, "oa", "at", "1000001", "20261102T060000")
        _put_run(store, "oa", "at", "1000001", "20261103T000000")

        bundle = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.version == "1000001"
        assert bundle.run == "20261102T060000"
        assert bundle.store is store
        assert bundle.is_successful()

    def test_dated_runs_precede_undated_and_undated_sort_by_name(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "esa", "wc", "v1", "alpha")
        _put_run(store, "esa", "wc", "v1", "20261001T000000")
        dated = SourceRawBundle.latest_version_earliest_run(
            "esa", "wc", BUCKET, store=store
        )
        assert dated is not None and dated.run == "20261001T000000"

        _put_run(store, "esa", "wc2", "v1", "run-b")
        _put_run(store, "esa", "wc2", "v1", "run-a")
        undated = SourceRawBundle.latest_version_earliest_run(
            "esa", "wc2", BUCKET, store=store
        )
        assert undated is not None and undated.run == "run-a"

    def test_skips_unsuccessful_versions_and_returns_none_when_absent(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "dac", "dac", "2026-08-10", "20260811T000000")
        _put_run(store, "dac", "dac", "2026-11-01", "20261102T000000", success=False)
        bundle = SourceRawBundle.latest_version_earliest_run(
            "dac", "dac", BUCKET, store=store
        )
        assert bundle is not None and bundle.version == "2026-08-10"

        _put_run(store, "fail", "fail", "2026-11-01", "20261102T000000", success=False)
        assert (
            SourceRawBundle.latest_version_earliest_run(
                "fail", "fail", BUCKET, store=store
            )
            is None
        )
        assert (
            SourceRawBundle.latest_version_earliest_run(
                "missing", "missing", BUCKET, store=store
            )
            is None
        )

    def test_case_variants_merge_versions_and_preserve_s3_casing(
        self, store: InMemoryBundleStore
    ) -> None:
        # Older recollect under lowercase must not hide newer version under mixed case.
        _put_run(store, "geoBoundaries", "AGO_ADM2", "v2", "20260310T000000")
        _put_run(store, "geoboundaries", "ago_adm2", "v1", "20261001T000000")
        bundle = SourceRawBundle.latest_version_earliest_run(
            "geoboundaries", "ago_adm2", BUCKET, store=store
        )
        assert bundle is not None
        assert (bundle.provider, bundle.resource, bundle.version, bundle.run) == (
            "geoBoundaries",
            "AGO_ADM2",
            "v2",
            "20260310T000000",
        )
        assert bundle.is_successful()

        # Same version across variants chooses the earliest run across all of them.
        _put_run(store, "oa", "AT", "947872", "20260808T000000")
        _put_run(store, "OA", "at", "947872", "20261101T000000")
        merged = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, store=store
        )
        assert merged is not None
        assert (merged.provider, merged.resource, merged.version, merged.run) == (
            "oa",
            "AT",
            "947872",
            "20260808T000000",
        )

    def test_ignores_empty_partition_values(self, store: InMemoryBundleStore) -> None:
        store.write(BUCKET, "datasets/provider=/resource=r/version=1/run=1/success")
        store.write(BUCKET, "datasets/provider=p/resource=/version=1/run=1/success")
        store.write(BUCKET, "datasets/provider=p/resource=r/version=/run=1/success")
        store.write(BUCKET, "datasets/provider=p/resource=r/version=1/run=/success")
        assert (
            SourceRawBundle.latest_version_earliest_run("p", "r", BUCKET, store=store)
            is None
        )

    def test_namespace_custom_root_and_markers(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(
            store,
            "meta",
            "meta",
            "2026-10-12",
            "20261013T000000",
            root="dev/raw",
            markers=("success", "ready"),
        )
        _put_run(
            store,
            "meta",
            "meta",
            "2026-11-01",
            "20261102T000000",
            root="dev/raw",
            markers=("success",),
        )
        _put_run(
            store,
            "meta",
            "meta",
            "2026-11-03",
            "20261104T000000",
            root="dev/raw",
            success=False,
        )

        bundle = SourceRawBundle.latest_version_earliest_run(
            "meta",
            "meta",
            BUCKET,
            namespace="dev",
            root_path="raw",
            store=store,
            required_markers=("success", "ready"),
        )
        assert bundle is not None
        assert bundle.version == "2026-10-12"
        assert bundle.root_prefix == "dev/raw"

        any_leaf = SourceRawBundle.latest_version_earliest_run(
            "meta",
            "meta",
            BUCKET,
            namespace="dev",
            root_path="raw",
            store=store,
            required_markers=(),
        )
        assert any_leaf is not None and any_leaf.version == "2026-11-03"

    def test_shared_index_caches_listings_and_is_thread_safe(
        self, store: InMemoryBundleStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for i in range(6):
            _put_run(store, f"p{i % 2}", f"r{i}", f"v{i}", "20261001T000000")

        listed: list[str] = []
        orig_list_children = store.list_children

        def recording_list(bucket: str, prefix: str) -> list[str]:
            listed.append(prefix)
            return orig_list_children(bucket, prefix)

        monkeypatch.setattr(store, "list_children", recording_list)

        index = SourceRawBundle.index(BUCKET, store=store)
        with ThreadPoolExecutor(max_workers=6) as pool:
            bundles = list(
                pool.map(
                    lambda i: SourceRawBundle.latest_version_earliest_run(
                        f"P{i % 2}", f"R{i}", BUCKET, index=index
                    ),
                    range(6),
                )
            )
        assert [b.version if b else None for b in bundles] == [
            f"v{i}" for i in range(6)
        ]
        assert all(b is not None and b.store is store for b in bundles)
        assert listed.count("datasets/") == 1
        assert listed.count("datasets/provider=p0/") == 1
        assert listed.count("datasets/provider=p1/") == 1

    def test_mismatched_index_raises(self, store: InMemoryBundleStore) -> None:
        for index in (
            ProviderResourceIndex("other", "datasets", store=store),
            SourceRawBundle.index(BUCKET, namespace="dev", store=store),
        ):
            with pytest.raises(ValueError, match="index targets"):
                SourceRawBundle.latest_version_earliest_run(
                    "meta", "meta", BUCKET, index=index
                )

        shared = SourceRawBundle.index(BUCKET, store=store)
        with pytest.raises(ValueError, match="not both"):
            SourceRawBundle.latest_version_earliest_run(
                "meta", "meta", BUCKET, index=shared, store=store
            )
        with pytest.raises(ValueError, match="not both"):
            SourceRawBundle.latest_version_earliest_run(
                "meta", "meta", BUCKET, index=shared, required_markers=("ready",)
            )

    def test_namespace_with_empty_root_matches_index(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "meta", "meta", "v1", "20261001T000000", root="ns")
        bundle = SourceRawBundle.latest_version_earliest_run(
            "meta", "meta", BUCKET, namespace="ns", root_path="", store=store
        )
        assert bundle is not None
        assert bundle.base_uri == (
            f"s3://{BUCKET}/ns/provider=meta/resource=meta/version=v1/run=20261001T000000"
        )
        assert bundle.is_successful()

    def test_default_store_not_attached_to_returned_bundle(
        self, counted_s3: tuple[Any, list[tuple[Any, ...]]]
    ) -> None:
        s3_client, calls = counted_s3
        s3_client.put_object(
            Bucket=BUCKET,
            Key="datasets/provider=meta/resource=meta/version=2026-10-12/run=20261013T000000/success",
            Body=b"",
        )
        bundle = SourceRawBundle.latest_version_earliest_run("meta", "meta", BUCKET)
        assert bundle is not None
        assert bundle.version == "2026-10-12"
        assert bundle.store is None
        assert len(calls) == 1


class TestCheckFreshness:
    def test_freshness_classification_and_boundaries(
        self, store: InMemoryBundleStore
    ) -> None:
        # Old version date re-collected recently -> version date wins, late.
        _put_run(store, "foursquare", "foursquare", "2026-04-14", "20261101T000000")
        # Exact boundary: 39 days is fresh, 40 days is late.
        _put_run(store, "edge", "ok", "2026-09-26", "20260926T000000")
        _put_run(store, "edge", "late", "2026-09-25", "20260925T000000")
        # Non-date version uses earliest successful run date.
        _put_run(store, "oa", "at", "947872", "20260801T000000", success=False)
        _put_run(store, "oa", "at", "947872", "20260808T000000")
        _put_run(store, "oa", "at", "947872", "20261101T000000")
        # Undated source has no age and is never late.
        _put_run(store, "esa", "worldcover", "2021", "manual")

        results = _check(
            store,
            [
                _spec("foursquare"),
                _spec("edge", "ok"),
                _spec("edge", "late"),
                _spec("oa", "at"),
                _spec("esa", "worldcover"),
                _spec("krick"),
            ],
        )

        fsq = results["foursquare/foursquare"]
        assert (fsq.version, fsq.received, fsq.age_days, fsq.found, fsq.late) == (
            "2026-04-14",
            "2026-04-14",
            204,
            True,
            True,
        )
        assert results["edge/ok"].age_days == 39 and not results["edge/ok"].late
        assert results["edge/late"].age_days == 40 and results["edge/late"].late
        assert results["oa/at"].received == "2026-08-08" and results["oa/at"].late
        esa = results["esa/worldcover"]
        assert (
            esa.found and esa.received is None and esa.age_days is None and not esa.late
        )
        assert not results["krick/krick"].found and not results["krick/krick"].late
        assert fsq.matched == "foursquare/foursquare"
        assert results["krick/krick"].matched is None

    def test_reports_s3_casing_of_matched_source(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "geoBoundaries", "AGO_ADM2", "v2", "20261101T000000")
        _put_run(store, "geoboundaries", "ago_adm2", "v1", "20260101T000000")
        result = _check(store, [_spec("geoboundaries", "ago_adm2")])[
            "geoboundaries/ago_adm2"
        ]
        assert (result.version, result.matched) == ("v2", "geoBoundaries/AGO_ADM2")

    def test_skips_unscheduled_and_empty_does_not_open_s3(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "blank", "blank", "2020-01-01", "20200102T000000")
        results = _check(
            store,
            [
                _spec("blank", frequency="", max_age_days=None),
                _spec("gurs", frequency="Weekly", max_age_days=14),
            ],
        )
        assert list(results) == ["gurs/gurs"]

        # _no_aws fixture fails if boto3.client is called.
        assert check_freshness([], BUCKET, TODAY) == []
        assert check_freshness([_spec("ibge", max_age_days=None)], BUCKET, TODAY) == []

    def test_preserves_order_with_shared_index_and_namespace(
        self, store: InMemoryBundleStore
    ) -> None:
        specs = [_spec(f"p{i}", f"r{i}") for i in range(4)]
        for i, spec in enumerate(specs):
            _put_run(
                store,
                spec.provider,
                spec.resource,
                f"2026-10-{10 + i:02d}",
                "20261020T000000",
                root="ns/datasets",
            )
        index = SourceRawBundle.index(BUCKET, namespace="ns", store=store)
        results = check_freshness(
            specs, BUCKET, TODAY, namespace="ns", index=index, max_workers=4
        )
        assert [r.label for r in results] == [f"p{i}/r{i}" for i in range(4)]
        assert all(r.found and not r.late for r in results)

    def test_default_store_sizes_connection_pool(
        self, monkeypatch: pytest.MonkeyPatch, s3_client: Any
    ) -> None:
        s3_client.put_object(
            Bucket=BUCKET,
            Key="datasets/provider=meta/resource=meta/version=2026-10-12/run=20261013T000000/success",
            Body=b"",
        )
        configs: list[Any] = []

        def fake_client(service: str, **kwargs: Any) -> Any:
            assert service == "s3"
            configs.append(kwargs.get("config"))
            return s3_client

        monkeypatch.setattr(boto3, "client", fake_client)
        results = check_freshness([_spec("meta")], BUCKET, TODAY, max_workers=8)
        assert len(results) == 1 and results[0].version == "2026-10-12"
        assert len(configs) == 1 and configs[0].max_pool_connections == 8

    def test_rejects_invalid_max_workers_and_mismatched_index(
        self, store: InMemoryBundleStore
    ) -> None:
        with pytest.raises(ValueError, match="max_workers"):
            check_freshness([_spec("meta")], BUCKET, TODAY, store=store, max_workers=0)

        wrong_index = SourceRawBundle.index("other", store=store)
        with pytest.raises(ValueError, match="index targets"):
            check_freshness([_spec("meta")], BUCKET, TODAY, index=wrong_index)

        with pytest.raises(ValueError, match="not both"):
            check_freshness(
                [_spec("meta")],
                BUCKET,
                TODAY,
                store=store,
                index=SourceRawBundle.index(BUCKET, store=store),
            )


class TestSummarize:
    def test_summarize_collects_late_and_missing(self) -> None:
        fresh = SourceFreshness(
            "meta", "meta", "Monthly", 39, "2026-10-12", "2026-10-12", 23
        )
        late = SourceFreshness(
            "foursquare", "foursquare", "Monthly", 39, "2026-04-14", "2026-04-14", 204
        )
        missing = SourceFreshness("krick", "krick", "Monthly", 39)
        undated = SourceFreshness("esa", "worldcover", "Monthly", 39, "2021")

        assert summarize([fresh, late, missing, undated]) == {
            "checked": 4,
            "late": [asdict(late)],
            "missing": ["krick/krick"],
        }

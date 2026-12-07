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
    VersionRun,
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
            ("2026-06-09", datetime.date(2026, 6, 9)),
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
    def test_uses_earlier_of_version_and_run_dates(self) -> None:
        assert received_date("2026-04-14", "20261001T000000") == datetime.date(
            2026, 4, 14
        )
        assert received_date("2026-10-12", "20261010T000000") == datetime.date(
            2026, 10, 10
        )

    def test_uses_whichever_side_parses(self) -> None:
        assert received_date("947872", "20260808T000000") == datetime.date(2026, 8, 8)
        assert received_date("2026-10-12", "manual") == datetime.date(2026, 10, 12)

    def test_returns_none_when_neither_parses(self) -> None:
        assert received_date("2021", "manual") is None


class TestLatestVersionEarliestRun:
    def test_numeric_versions_sort_naturally(self, store: InMemoryBundleStore) -> None:
        _put_run(store, "oa", "at", "947872", "20260801T000000")
        _put_run(store, "oa", "at", "1000001", "20261101T000000")

        bundle = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.version == "1000001"
        assert bundle.run == "20261101T000000"
        assert bundle.store is store
        assert bundle.is_successful()

    def test_picks_earliest_successful_run_of_newest_version(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "oa", "at", "947872", "20260801T000000", success=False)
        _put_run(store, "oa", "at", "947872", "20260808T120000")
        _put_run(store, "oa", "at", "947872", "20260808T060000")
        _put_run(store, "oa", "at", "947872", "20261101T000000")

        bundle = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.version == "947872"
        assert bundle.run == "20260808T060000"

    def test_dated_runs_precede_undated_runs_and_undated_sort_by_name(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "esa", "wc", "v1", "alpha")
        _put_run(store, "esa", "wc", "v1", "20261001T000000")
        bundle = SourceRawBundle.latest_version_earliest_run(
            "esa", "wc", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.run == "20261001T000000"

        _put_run(store, "esa", "wc2", "v1", "run-b")
        _put_run(store, "esa", "wc2", "v1", "run-a")
        undated = SourceRawBundle.latest_version_earliest_run(
            "esa", "wc2", BUCKET, store=store
        )
        assert undated is not None
        assert undated.run == "run-a"

    def test_skips_versions_without_successful_run(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "dac", "dac", "2026-08-10", "20260811T000000")
        _put_run(store, "dac", "dac", "2026-11-01", "20261102T000000", success=False)

        bundle = SourceRawBundle.latest_version_earliest_run(
            "dac", "dac", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.version == "2026-08-10"
        assert bundle.run == "20260811T000000"

    def test_case_variants_preserve_actual_path_and_merge_versions(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "geoBoundaries", "AGO_ADM2", "v2", "20260310T000000")
        _put_run(store, "geoboundaries", "ago_adm2", "v1", "20261001T000000")

        bundle = SourceRawBundle.latest_version_earliest_run(
            "geoboundaries", "ago_adm2", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.provider == "geoBoundaries"
        assert bundle.resource == "AGO_ADM2"
        assert bundle.version == "v2"
        assert bundle.run == "20260310T000000"
        assert bundle.base_uri == (
            f"s3://{BUCKET}/datasets/provider=geoBoundaries/"
            "resource=AGO_ADM2/version=v2/run=20260310T000000"
        )
        assert bundle.is_successful()

    def test_case_variants_same_version_uses_earliest_run_across_variants(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "oa", "AT", "947872", "20260808T000000")
        _put_run(store, "OA", "at", "947872", "20261101T000000")

        bundle = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, store=store
        )
        assert bundle is not None
        assert bundle.provider == "oa"
        assert bundle.resource == "AT"
        assert bundle.version == "947872"
        assert bundle.run == "20260808T000000"

    def test_returns_none_when_missing_or_no_successful_run(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "dac", "dac", "2026-11-01", "20261102T000000", success=False)
        assert (
            SourceRawBundle.latest_version_earliest_run(
                "dac", "dac", BUCKET, store=store
            )
            is None
        )
        assert (
            SourceRawBundle.latest_version_earliest_run(
                "missing", "missing", BUCKET, store=store
            )
            is None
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

        # Empty required_markers accepts any existing run prefix.
        _put_run(
            store,
            "meta",
            "meta",
            "2026-11-03",
            "20261104T000000",
            root="dev/raw",
            success=False,
        )
        any_leaf = SourceRawBundle.latest_version_earliest_run(
            "meta",
            "meta",
            BUCKET,
            namespace="dev",
            root_path="raw",
            store=store,
            required_markers=(),
        )
        assert any_leaf is not None
        assert any_leaf.version == "2026-11-03"

    def test_shared_index_caches_provider_and_resource_listings(
        self, store: InMemoryBundleStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _put_run(store, "oa", "at", "100", "20261001T000000")
        _put_run(store, "oa", "de", "200", "20261002T000000")

        listed: list[str] = []
        orig_list_children = store.list_children

        def recording_list(bucket: str, prefix: str) -> list[str]:
            listed.append(prefix)
            return orig_list_children(bucket, prefix)

        monkeypatch.setattr(store, "list_children", recording_list)

        index = SourceRawBundle.index(BUCKET, store=store)
        b_at = SourceRawBundle.latest_version_earliest_run(
            "oa", "at", BUCKET, index=index
        )
        b_de = SourceRawBundle.latest_version_earliest_run(
            "oa", "de", BUCKET, index=index
        )
        assert b_at is not None and b_at.version == "100" and b_at.store is store
        assert b_de is not None and b_de.version == "200" and b_de.store is store
        assert index.resource_prefixes("OA", "at") == [
            "datasets/provider=oa/resource=at/"
        ]
        assert listed.count("datasets/") == 1
        assert listed.count("datasets/provider=oa/") == 1

    def test_index_is_thread_safe(self, store: InMemoryBundleStore) -> None:
        for i in range(12):
            _put_run(store, f"p{i % 3}", f"r{i}", f"v{i}", "20261001T000000")

        index = ProviderResourceIndex(BUCKET, "datasets", store=store)
        with ThreadPoolExecutor(max_workers=8) as pool:
            matches = list(
                pool.map(
                    lambda i: index.latest_version_earliest_run(f"P{i % 3}", f"R{i}"),
                    range(12),
                )
            )
        assert matches == [
            VersionRun(
                provider=f"p{i % 3}",
                resource=f"r{i}",
                version=f"v{i}",
                run="20261001T000000",
            )
            for i in range(12)
        ]

    def test_mismatched_index_raises(self, store: InMemoryBundleStore) -> None:
        index = SourceRawBundle.index("other", store=store)
        with pytest.raises(ValueError, match="index targets"):
            SourceRawBundle.latest_version_earliest_run(
                "meta", "meta", BUCKET, index=index
            )

        ns_index = SourceRawBundle.index(BUCKET, namespace="dev", store=store)
        with pytest.raises(ValueError, match="index targets"):
            SourceRawBundle.latest_version_earliest_run(
                "meta", "meta", BUCKET, index=ns_index
            )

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
    def test_late_when_version_date_is_old(self, store: InMemoryBundleStore) -> None:
        # Weekly re-collects of an unchanged version: the version date counts.
        _put_run(store, "foursquare", "foursquare", "2026-04-14", "20261001T000000")
        _put_run(store, "foursquare", "foursquare", "2026-04-14", "20261101T000000")
        result = _check(store, [_spec("foursquare")])["foursquare/foursquare"]
        assert result.version == "2026-04-14"
        assert result.received == "2026-04-14"
        assert result.age_days == 204
        assert result.found
        assert result.late

    def test_fresh_within_limit_and_exact_boundary(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "meta", "meta", "2026-09-01", "20260902T000000")
        _put_run(store, "meta", "meta", "2026-10-12", "20261013T000117")
        _put_run(store, "edge", "ok", "2026-09-26", "20260926T000000")
        _put_run(store, "edge", "late", "2026-09-25", "20260925T000000")

        results = _check(
            store,
            [
                _spec("meta", frequency="Monthly", max_age_days=39),
                _spec("edge", "ok", frequency="Monthly", max_age_days=39),
                _spec("edge", "late", frequency="Monthly", max_age_days=39),
            ],
        )
        assert results["meta/meta"].version == "2026-10-12"
        assert results["meta/meta"].age_days == 23
        assert not results["meta/meta"].late
        assert results["edge/ok"].age_days == 39
        assert not results["edge/ok"].late
        assert results["edge/late"].age_days == 40
        assert results["edge/late"].late

    def test_non_date_version_uses_earliest_successful_run(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "oa", "at", "947872", "20260801T000000", success=False)
        _put_run(store, "oa", "at", "947872", "20260808T000000")
        _put_run(store, "oa", "at", "947872", "20261101T000000")
        result = _check(store, [_spec("oa", "at")])["oa/at"]
        assert result.received == "2026-08-08"
        assert result.late

    def test_numeric_versions_sort_naturally(self, store: InMemoryBundleStore) -> None:
        # Lexically "947872" > "1000001"; overture-core orders them as numbers.
        _put_run(store, "oa", "at", "947872", "20260801T000000")
        _put_run(store, "oa", "at", "1000001", "20261101T000000")
        result = _check(store, [_spec("oa", "at")])["oa/at"]
        assert result.version == "1000001"
        assert not result.late

    def test_unsuccessful_newest_version_falls_back(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "dac", "dac", "2026-08-10", "20260811T000000")
        _put_run(store, "dac", "dac", "2026-11-01", "20261102T000000", success=False)
        result = _check(store, [_spec("dac")])["dac/dac"]
        assert result.version == "2026-08-10"
        assert result.late

    def test_case_variants_newer_version_wins(self, store: InMemoryBundleStore) -> None:
        _put_run(store, "geoBoundaries", "AGO_ADM2", "20231212", "2025-01-01")
        _put_run(store, "geoboundaries", "ago_adm2", "20261020", "20261021T000000")
        result = _check(store, [_spec("geoboundaries", "ago_adm2")])[
            "geoboundaries/ago_adm2"
        ]
        assert result.version == "20261020"
        assert not result.late

    def test_case_variants_recollect_of_older_version_does_not_hide_newer(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "geoBoundaries", "ago_adm2", "v2", "20260310T000000")
        _put_run(store, "geoboundaries", "ago_adm2", "v1", "20261001T000000")
        result = _check(store, [_spec("geoboundaries", "ago_adm2")])[
            "geoboundaries/ago_adm2"
        ]
        assert result.version == "v2"
        assert result.received == "2026-03-10"
        assert result.late

    def test_case_variants_same_version_uses_earliest_run(
        self, store: InMemoryBundleStore
    ) -> None:
        _put_run(store, "oa", "AT", "947872", "20260808T000000")
        _put_run(store, "OA", "at", "947872", "20261101T000000")
        result = _check(store, [_spec("oa", "at")])["oa/at"]
        assert result.version == "947872"
        assert result.received == "2026-08-08"
        assert result.age_days == 88
        assert result.late

    def test_undated_source_is_never_late(self, store: InMemoryBundleStore) -> None:
        _put_run(store, "esa", "worldcover", "2021", "manual")
        result = _check(store, [_spec("esa", "worldcover")])["esa/worldcover"]
        assert result.found
        assert result.received is None
        assert result.age_days is None
        assert not result.late

    def test_missing_source(self, store: InMemoryBundleStore) -> None:
        result = _check(store, [_spec("krick")])["krick/krick"]
        assert not result.found
        assert not result.late

    def test_skips_unscheduled_specs(self, store: InMemoryBundleStore) -> None:
        _put_run(store, "blank", "blank", "2020-01-01", "20200102T000000")
        results = _check(
            store,
            [
                _spec("blank", frequency="", max_age_days=None),
                _spec("static", frequency="None", max_age_days=None),
                _spec("ibge", frequency="Infrequent", max_age_days=None),
                _spec("gurs", frequency="Weekly", max_age_days=14),
            ],
        )
        assert list(results) == ["gurs/gurs"]

    def test_empty_or_all_unscheduled_does_not_open_s3(self) -> None:
        # _no_aws fixture would fail if boto3.client were called.
        assert check_freshness([], BUCKET, TODAY) == []
        assert (
            check_freshness(
                [_spec("ibge", frequency="Infrequent", max_age_days=None)],
                BUCKET,
                TODAY,
            )
            == []
        )

    def test_preserves_order_with_shared_index_and_namespace(
        self, store: InMemoryBundleStore
    ) -> None:
        specs = [_spec(f"p{i}", f"r{i}") for i in range(6)]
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
        assert [r.label for r in results] == [f"p{i}/r{i}" for i in range(6)]
        assert all(r.found and not r.late for r in results)

    def test_default_store_sizes_connection_pool(
        self,
        monkeypatch: pytest.MonkeyPatch,
        s3_client: Any,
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
        assert len(results) == 1
        assert results[0].version == "2026-10-12"
        assert len(configs) == 1
        assert configs[0].max_pool_connections == 8

    def test_rejects_invalid_max_workers_and_mismatched_index(
        self, store: InMemoryBundleStore
    ) -> None:
        with pytest.raises(ValueError, match="max_workers"):
            check_freshness([_spec("meta")], BUCKET, TODAY, store=store, max_workers=0)

        wrong_index = SourceRawBundle.index("other", store=store)
        with pytest.raises(ValueError, match="index targets"):
            check_freshness([_spec("meta")], BUCKET, TODAY, index=wrong_index)


class TestSummarize:
    def test_to_dict_matches_asdict(self) -> None:
        result = SourceFreshness(
            provider="foursquare",
            resource="foursquare",
            frequency="Monthly",
            max_age_days=39,
            version="2026-04-14",
            received="2026-04-14",
            age_days=204,
        )
        assert result.to_dict() == asdict(result)

    def test_summarize_collects_late_and_missing(self) -> None:
        fresh = SourceFreshness(
            provider="meta",
            resource="meta",
            frequency="Monthly",
            max_age_days=39,
            version="2026-10-12",
            received="2026-10-12",
            age_days=23,
        )
        late = SourceFreshness(
            provider="foursquare",
            resource="foursquare",
            frequency="Monthly",
            max_age_days=39,
            version="2026-04-14",
            received="2026-04-14",
            age_days=204,
        )
        missing = SourceFreshness(
            provider="krick",
            resource="krick",
            frequency="Monthly",
            max_age_days=39,
        )
        undated = SourceFreshness(
            provider="esa",
            resource="worldcover",
            frequency="Monthly",
            max_age_days=39,
            version="2021",
        )

        summary = summarize("places", [fresh, late, missing, undated])
        assert summary == {
            "theme": "places",
            "checked": 4,
            "late": [asdict(late)],
            "missing": ["krick/krick"],
        }

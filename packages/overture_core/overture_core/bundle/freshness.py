"""Freshness checks for raw source bundles against caller-supplied schedules."""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass

import boto3
from botocore.config import Config

from overture_core.bundle.bundle_types import SourceRawBundle
from overture_core.bundle.partitions import ProviderResourceIndex, parse_partition_date
from overture_core.bundle.store import BundleStore, S3BundleStore

MAX_S3_WORKERS = 16


@dataclass(frozen=True)
class SourceSpec:
    """Source resource and freshness limit; ``max_age_days=None`` is skipped."""

    provider: str
    resource: str
    frequency: str = ""
    max_age_days: int | None = None


@dataclass
class SourceFreshness:
    """Freshness result for one source resource.

    *matched* is the ``provider/resource`` as cased in S3. The lookup ignores
    case, so it can differ from the spec's labels when the data sits under a
    folder whose casing ingest may not read.
    """

    provider: str
    resource: str
    frequency: str
    max_age_days: int
    version: str | None = None
    received: str | None = None
    age_days: int | None = None
    matched: str | None = None

    @property
    def found(self) -> bool:
        """Whether a version of the resource was found."""
        return self.version is not None

    @property
    def late(self) -> bool:
        """Whether the age exceeds ``max_age_days``; ``False`` if the age is unknown."""
        return self.age_days is not None and self.age_days > self.max_age_days

    @property
    def label(self) -> str:
        """``provider/resource`` as given in the source spec."""
        return f"{self.provider}/{self.resource}"


def received_date(version: str, run: str) -> datetime.date | None:
    """When *version* first landed: the earlier of its *run* and *version* dates.

    The version date counts because bundle cleanup can delete older runs of
    an unchanged version, so the run alone could hide staleness. A version
    that isn't a date (``v2024``, a job ID) is dated by its run alone, so a
    collector that keeps re-collecting it looks fresh; for those sources the
    check only catches a collector that has stopped. ``None`` if neither
    parses.
    """
    dates = [d for d in (parse_partition_date(run), parse_partition_date(version)) if d]
    return min(dates) if dates else None


def check_freshness(
    sources: Iterable[SourceSpec],
    bucket: str,
    today: datetime.date,
    *,
    namespace: str = "",
    root_path: str | None = None,
    store: BundleStore | None = None,
    index: ProviderResourceIndex | None = None,
    max_workers: int = MAX_S3_WORKERS,
) -> list[SourceFreshness]:
    """Check freshness of scheduled sources in *sources* against *today*.

    Skips specs with ``max_age_days=None``. Pass *store* to customize S3
    lookups, or a shared *index* (not both) to reuse cached listings.
    """
    if max_workers < 1:
        raise ValueError(f"max_workers must be >= 1, got {max_workers}")
    if store is not None and index is not None:
        raise ValueError("Pass store or index, not both")

    results = [
        SourceFreshness(
            provider=spec.provider,
            resource=spec.resource,
            frequency=spec.frequency,
            max_age_days=spec.max_age_days,
        )
        for spec in sources
        if spec.max_age_days is not None
    ]
    if not results:
        return []

    if index is None and store is None:
        store = S3BundleStore(
            client=boto3.client("s3", config=Config(max_pool_connections=max_workers))
        )
    raw_index = (
        index
        if index is not None
        else SourceRawBundle.index(bucket, namespace, root_path, store=store)
    )

    def lookup(result: SourceFreshness) -> SourceRawBundle | None:
        return SourceRawBundle.latest_version_earliest_run(
            result.provider,
            result.resource,
            bucket,
            namespace,
            root_path,
            index=raw_index,
        )

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        bundles = list(pool.map(lookup, results))

    for result, bundle in zip(results, bundles, strict=True):
        if bundle is None:
            continue
        result.version = bundle.version
        result.matched = f"{bundle.provider}/{bundle.resource}"
        received = received_date(bundle.version, bundle.run)
        if received is not None:
            result.received = received.isoformat()
            result.age_days = (today - received).days

    return results


def summarize(results: Sequence[SourceFreshness]) -> dict[str, object]:
    """Summarize freshness results into checked count, late entries, and missing labels."""
    return {
        "checked": len(results),
        "late": [asdict(r) for r in results if r.late],
        "missing": [r.label for r in results if not r.found],
    }


__all__ = [
    "MAX_S3_WORKERS",
    "SourceFreshness",
    "SourceSpec",
    "check_freshness",
    "received_date",
    "summarize",
]

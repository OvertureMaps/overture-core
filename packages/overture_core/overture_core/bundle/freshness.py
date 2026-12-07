"""Freshness checks for raw source bundles against caller-supplied schedules.

A source's *received* date is when its newest successful version first landed
in the source-data bucket: the earlier of its earliest successful run date and
its version date (when the version parses as a date with year >= 2000).
Versions that aren't dates (e.g. ``v2024``, job IDs) are dated by their runs
alone; a source where neither parses has no age and is never flagged late.

This module does not read dataset configs or format Slack posts: callers supply
each source's provider, resource, frequency label, and ``max_age_days`` limit
via `SourceSpec`, and pass the summary from `summarize` to their notifier.
"""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TypedDict

import boto3
from botocore.config import Config

from overture_core.bundle.bundle_types import SourceRawBundle
from overture_core.bundle.partitions import (
    ProviderResourceIndex,
    _compose_root,
    parse_partition_date,
)
from overture_core.bundle.store import BundleStore, S3BundleStore

# Concurrent S3 lookups; boto3 clients are thread-safe.
MAX_S3_WORKERS = 16


@dataclass(frozen=True)
class SourceSpec:
    """One dataset resource and its freshness threshold.

    Specs with ``max_age_days=None`` represent unscheduled sources and are
    skipped by `check_freshness`.
    """

    provider: str
    resource: str
    frequency: str = ""
    max_age_days: int | None = None


class SourceFreshnessDict(TypedDict):
    """JSON/XCom-friendly dict form of `SourceFreshness`."""

    provider: str
    resource: str
    frequency: str
    max_age_days: int
    version: str | None
    received: str | None
    age_days: int | None


class FreshnessSummary(TypedDict):
    """JSON/XCom-friendly summary returned by `summarize`."""

    theme: str
    checked: int
    late: list[SourceFreshnessDict]
    missing: list[str]


@dataclass
class SourceFreshness:
    """Freshness of one dataset resource's newest raw data."""

    provider: str
    resource: str
    frequency: str
    max_age_days: int
    version: str | None = None
    received: str | None = None
    age_days: int | None = None

    @property
    def found(self) -> bool:
        return self.version is not None

    @property
    def late(self) -> bool:
        return self.age_days is not None and self.age_days > self.max_age_days

    @property
    def label(self) -> str:
        return f"{self.provider}/{self.resource}"

    def to_dict(self) -> SourceFreshnessDict:
        """Serializable representation matching `dataclasses.asdict`."""
        return {
            "provider": self.provider,
            "resource": self.resource,
            "frequency": self.frequency,
            "max_age_days": self.max_age_days,
            "version": self.version,
            "received": self.received,
            "age_days": self.age_days,
        }


def received_date(version: str, run: str) -> datetime.date | None:
    """When *version* first landed, from its earliest successful *run* and *version*.

    Returns the earlier of ``parse_partition_date(run)`` and
    ``parse_partition_date(version)``, or ``None`` if neither parses as a date.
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
    """Check freshness of every scheduled source in *sources*.

    Raw bundles are read from ``datasets/`` (or *root_path*/*namespace*) in
    *bucket* using `SourceRawBundle.latest_version_earliest_run`.  *store*
    defaults to an `S3BundleStore` with one client sized for *max_workers*;
    pass a shared *index* (from `SourceRawBundle.index`) to reuse cached
    directory listings across calls.

    Specs with ``max_age_days=None`` are skipped.  A source with no successful
    raw bundle is returned with ``found`` ``False``; one whose dates can't be
    parsed (e.g. job-ID version and non-date run) has ``age_days=None`` and is
    never late.
    """
    if max_workers < 1:
        raise ValueError(f"max_workers must be >= 1, got {max_workers}")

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

    effective_root = SourceRawBundle.ROOT_PATH if root_path is None else root_path
    scan_root = _compose_root(effective_root, namespace)
    if index is None:
        active_store = (
            store
            if store is not None
            else S3BundleStore(
                client=boto3.client(
                    "s3", config=Config(max_pool_connections=max_workers)
                )
            )
        )
        active_index = SourceRawBundle.index(
            bucket=bucket,
            namespace=namespace,
            root_path=effective_root,
            store=active_store,
        )
    else:
        if index.bucket != bucket or index.root_path != scan_root:
            raise ValueError(
                f"index targets s3://{index.bucket}/{index.root_path}, "
                f"expected s3://{bucket}/{scan_root}"
            )
        active_index = index

    def _lookup(item: SourceFreshness) -> SourceRawBundle | None:
        return SourceRawBundle.latest_version_earliest_run(
            provider=item.provider,
            resource=item.resource,
            bucket=bucket,
            namespace=namespace,
            root_path=effective_root,
            index=active_index,
        )

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        bundles = list(pool.map(_lookup, results))

    for result, bundle in zip(results, bundles, strict=True):
        if bundle is None:
            continue
        result.version = bundle.version
        received = received_date(bundle.version, bundle.run)
        if received is not None:
            result.received = received.isoformat()
            result.age_days = (today - received).days

    return results


def summarize(theme: str, results: Sequence[SourceFreshness]) -> FreshnessSummary:
    """XCom-friendly summary: late and missing sources, plus the checked count."""
    return {
        "theme": theme,
        "checked": len(results),
        "late": [r.to_dict() for r in results if r.late],
        "missing": [r.label for r in results if not r.found],
    }


__all__ = [
    "MAX_S3_WORKERS",
    "FreshnessSummary",
    "SourceFreshness",
    "SourceFreshnessDict",
    "SourceSpec",
    "check_freshness",
    "parse_partition_date",
    "received_date",
    "summarize",
]

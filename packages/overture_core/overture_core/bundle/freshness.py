"""Freshness checks for raw source bundles against caller-supplied schedules."""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass

import boto3
from botocore.config import Config

from overture_core.bundle.bundle_types import SourceRawBundle
from overture_core.bundle.partitions import (
    ProviderResourceIndex,
    _compose_root,
    parse_partition_date,
)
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
    """Freshness result for one source resource."""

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


def received_date(version: str, run: str) -> datetime.date | None:
    """Earlier of the parsed *run* and *version* dates, or ``None`` if neither parses."""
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

    Skips specs with ``max_age_days=None``. Pass *store* or a shared *index*
    to customize or reuse S3 lookups.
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
        index._check_target(bucket, scan_root)
        active_index = index

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        matches = list(
            pool.map(
                lambda r: active_index.latest_version_earliest_run(
                    r.provider, r.resource
                ),
                results,
            )
        )

    for result, match in zip(results, matches, strict=True):
        if match is None:
            continue
        _, _, version, run = match
        result.version = version
        received = received_date(version, run)
        if received is not None:
            result.received = received.isoformat()
            result.age_days = (today - received).days

    return results


def summarize(theme: str, results: Sequence[SourceFreshness]) -> dict[str, object]:
    """Summarize freshness results into checked count, late entries, and missing labels."""
    return {
        "theme": theme,
        "checked": len(results),
        "late": [asdict(r) for r in results if r.late],
        "missing": [r.label for r in results if not r.found],
    }


__all__ = [
    "MAX_S3_WORKERS",
    "SourceFreshness",
    "SourceSpec",
    "check_freshness",
    "parse_partition_date",
    "received_date",
    "summarize",
]

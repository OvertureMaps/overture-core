"""Hive-style partition paths: composing, ordering, resolving and walking them."""

from __future__ import annotations

import datetime
import logging
import re
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from overture_core.bundle.store import BundleStore, _store_or_default
from overture_core.cloud.cloud import Partition

log = logging.getLogger(__name__)


class PartitionResolutionError(Exception):
    """No viable partition path was found during S3 partition resolution."""


def _compose_root(root_path: str, namespace: str = "") -> str:
    """Join an optional *namespace* and *root_path* into a bundle root prefix."""
    root = root_path.strip("/")
    namespace = (namespace or "").strip("/")
    return f"{namespace}/{root}" if namespace else root


def _dir_prefix(path: str) -> str:
    """*path* as a key prefix ending in ``/``; ``""`` for the bucket root."""
    path = path.rstrip("/")
    return f"{path}/" if path else ""


_DIGIT_RUNS = re.compile(r"(\d+)", re.ASCII)

_DATE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\d{8}T\d{6}", re.ASCII), "%Y%m%dT%H%M%S"),
    (re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII), "%Y-%m-%d"),
    (re.compile(r"\d{8}", re.ASCII), "%Y%m%d"),
)
# Rejects numeric version IDs that happen to parse as dates (e.g. OpenAddresses
# job IDs).
_MIN_PLAUSIBLE_YEAR = 2000


def parse_partition_date(value: str) -> datetime.date | None:
    """Date of a run or version partition value, or ``None`` if not a date.

    Accepts run IDs (``20261102T110000``) and date versions (``2026-10-12``,
    ``20260930``); year-only, year-week and job-ID versions return ``None``.
    """
    for pattern, fmt in _DATE_PATTERNS:
        if pattern.fullmatch(value):
            try:
                parsed = datetime.datetime.strptime(value, fmt).date()
            except ValueError:
                return None
            return parsed if parsed.year >= _MIN_PLAUSIBLE_YEAR else None
    return None


# The leading int tags the part type, so int and str are never compared.
_NaturalKey = tuple[tuple[tuple[int, Any], ...], str]


def _natural_key(value: str) -> _NaturalKey:
    """Sort key ordering embedded integers numerically: ``v1.9.0 < v1.16.0``.

    Used wherever partition values are ordered.  Fixed-width values (dates,
    ``ts_nodash`` run ids) keep their plain-string order; the raw value breaks
    ties (``"01"`` vs ``"1"``).
    """
    tokens = tuple(
        (0, int(part)) if i % 2 else (1, part)
        for i, part in enumerate(_DIGIT_RUNS.split(value))
        if part
    )
    return tokens, value


def _split_run_uri(s3_uri: str) -> tuple[str, str, str | None]:
    """Split a rendered bundle URI into ``(bucket, parent_prefix, run)``.

    *parent_prefix* is the key prefix holding the ``run=`` directories, with
    a trailing ``/``; everything from the first ``run=`` segment on is
    dropped.  *run* is that segment's value, or ``None`` when the URI has no
    ``run=`` segment.
    """
    run_match = re.search(r"/run=([^/]+)", s3_uri)
    parsed = urlparse(re.sub(r"/run=[^/]*(?:/.*)?$", "", s3_uri))
    parent = parsed.path.strip("/")
    return (
        parsed.netloc,
        _dir_prefix(parent),
        run_match.group(1) if run_match else None,
    )


def _resolve_partitions(
    bucket: str,
    root_path: str,
    partition_keys: list[str],
    overrides: dict[str, str] | None = None,
    required_markers: tuple[str, ...] = ("success",),
    *,
    store: BundleStore | None = None,
) -> dict[str, str]:
    """Resolve partition values by scanning S3 directories under *root_path*.

    Keys in *partition_keys* are resolved in order.  An *overrides* value is
    used as-is; a missing or ``"latest"`` value picks the newest
    ``key=<value>`` directory, backtracking to older candidates when one has
    no viable deeper path.

    *required_markers* must all exist at the resolved leaf; ``()`` requires
    only that it has content.  *store* defaults to one fresh
    `S3BundleStore` for the walk.

    Returns a dict mapping each partition key to its resolved value.  Raises
    `PartitionResolutionError`, naming where the search stopped, when no
    viable path exists.
    """
    # Natively rendered templates can pass non-string values such as ints.
    overrides = {k: v if v is None else str(v) for k, v in (overrides or {}).items()}
    store = _store_or_default(store)

    log.info(
        "Resolving partitions %s under s3://%s/%s (overrides=%s, required_markers=%s)",
        partition_keys,
        bucket,
        root_path,
        overrides,
        required_markers,
    )

    def _list_subdirs(prefix: str) -> list[str]:
        """Return immediate subdirectory names under *prefix*."""
        dirs = store.list_children(bucket, prefix)
        log.debug(
            "Listed %d subdirs under s3://%s/%s: %s", len(dirs), bucket, prefix, dirs
        )
        return dirs

    def _is_valid_leaf(prefix: str) -> bool:
        """True if *prefix* has every required marker, or any content if none."""
        for marker in required_markers:
            if not store.exists(bucket, f"{prefix}{marker}"):
                log.debug("Marker %r not found at s3://%s/%s", marker, bucket, prefix)
                return False
        if not required_markers:
            exists = store.prefix_exists(bucket, prefix)
            log.debug("Directory exists at s3://%s/%s: %s", bucket, prefix, exists)
            return exists
        return True

    def _resolve(prefix: str, keys: list[str]) -> dict[str, str] | None:
        """Recursively resolve *keys* under *prefix*.

        Returns the resolved values, or ``None`` with *failure* set to where
        the search stopped: the deepest explicit value without a valid leaf,
        or the outermost ``latest`` level that ran out of candidates.
        """
        nonlocal failure
        if not keys:
            valid = _is_valid_leaf(prefix)
            log.debug("Leaf s3://%s/%s valid=%s", bucket, prefix, valid)
            if not valid:
                failure = (
                    f"No bundle with required markers [{markers_desc}] at "
                    f"s3://{bucket}/{prefix}"
                )
            return {} if valid else None

        key = keys[0]
        remaining = keys[1:]
        is_last = len(remaining) == 0
        override = overrides.get(key, "latest")

        if override and override.lower() != "latest":
            child_prefix = f"{prefix}{key}={override}/"
            log.info(
                "Using override %s='%s', descending into s3://%s/%s",
                key,
                override,
                bucket,
                child_prefix,
            )
            if is_last:
                if not _is_valid_leaf(child_prefix):
                    log.warning(
                        "Override path s3://%s/%s has no valid leaf",
                        bucket,
                        child_prefix,
                    )
                    failure = (
                        f"Override {key}='{override}' missing required markers "
                        f"[{markers_desc}] at s3://{bucket}/{child_prefix}"
                    )
                    return None
                return {key: override}
            deeper = _resolve(child_prefix, remaining)
            if deeper is None:
                log.warning(
                    "Override path s3://%s/%s led to no viable deeper path",
                    bucket,
                    child_prefix,
                )
                return None
            return {key: override, **deeper}

        # "latest": newest first; an empty value (``key=``) can't form a bundle path.
        candidates = [
            d
            for d in _list_subdirs(prefix)
            if d.startswith(f"{key}=") and len(d) > len(key) + 1
        ]
        log.info(
            "Scanning %d candidate(s) for %s= under s3://%s/%s",
            len(candidates),
            key,
            bucket,
            prefix,
        )
        for cand in sorted(
            candidates, key=lambda c: _natural_key(c.split("=", 1)[1]), reverse=True
        ):
            val = cand.split("=", 1)[1]
            child_prefix = f"{prefix}{cand}/"
            log.debug("Trying candidate %s='%s'", key, val)
            if is_last:
                if _is_valid_leaf(child_prefix):
                    log.info("Selected %s='%s'", key, val)
                    return {key: val}
            else:
                deeper = _resolve(child_prefix, remaining)
                if deeper is not None:
                    log.info("Selected %s='%s'", key, val)
                    return {key: val, **deeper}
            log.debug("Candidate %s='%s' skipped (no valid leaf)", key, val)

        log.warning(
            "No valid candidate found for %s= under s3://%s/%s", key, bucket, prefix
        )
        failure = (
            f"No {key}= directory with required markers [{markers_desc}] found "
            f"under s3://{bucket}/{prefix} ({len(candidates)} candidate(s) checked)"
        )
        return None

    markers_desc = ", ".join(repr(m) for m in required_markers) or "none"
    failure = ""
    base_prefix = _dir_prefix(root_path)
    result = _resolve(base_prefix, list(partition_keys))

    if result is None:
        raise PartitionResolutionError(failure)

    for key, val in result.items():
        log.info("Resolved %s='%s'", key, val)

    partition_suffix = "/".join(
        Partition(key=k, delimiter="=", value=v).build() for k, v in result.items()
    )
    path_uri = f"s3://{bucket}/{base_prefix}{partition_suffix}"
    log.info("Resolved bundle base path: %s", path_uri)

    return result


def _walk_partitions(
    bucket: str,
    root_prefix: str,
    partition_keys: list[str],
    *,
    store: BundleStore | None = None,
) -> Iterator[dict[str, str]]:
    """Yield every ``{key: value}`` combination present under *root_prefix*.

    Walks Hive-style ``key=value`` directories in *partition_keys* order and
    yields each full match whatever markers it has; `is_deletable` checks
    success.  *store* defaults to one fresh `S3BundleStore` for the walk.
    """
    store = _store_or_default(store)

    def _walk(prefix: str, remaining: list[str], acc: dict[str, str]):
        if not remaining:
            yield dict(acc)
            return
        key = remaining[0]
        rest = remaining[1:]
        for name in store.list_children(bucket, prefix):
            if not name.startswith(f"{key}="):
                continue
            value = name.split("=", 1)[1]
            if not value:
                continue
            child_prefix = f"{prefix}{name}/"
            acc[key] = value
            yield from _walk(child_prefix, rest, acc)
            acc.pop(key, None)

    yield from _walk(_dir_prefix(root_prefix), partition_keys, {})


@dataclass(frozen=True)
class VersionRun:
    """Resolved partition values for a provider/resource version and run."""

    provider: str
    resource: str
    version: str
    run: str


class ProviderResourceIndex:
    """Case-insensitive index of ``provider=/resource=`` raw bundles in a bucket.

    Some providers were collected under differently cased labels (e.g.
    ``provider=geoBoundaries/resource=AGO_ADM2`` for config labels
    ``geoboundaries``/``ago_adm2``).  This index caches ``provider=`` and
    per-provider ``resource=`` directory listings so batch lookups across a
    bucket reuse them, and merges ``version=`` directories across every case
    variant before choosing the newest successful version and its earliest
    successful run.

    Safe to share across threads.
    """

    def __init__(
        self,
        bucket: str,
        root_path: str,
        *,
        store: BundleStore | None = None,
        required_markers: tuple[str, ...] = ("success",),
    ) -> None:
        self.bucket = bucket
        self.root_path = root_path.strip("/")
        self._base_prefix = _dir_prefix(self.root_path)
        self._explicit_store = store
        self.store = _store_or_default(store)
        self.required_markers = required_markers
        self._lock = threading.Lock()
        self._provider_locks: dict[str, threading.Lock] = {}
        self._providers: dict[str, list[str]] | None = None
        self._resources: dict[str, dict[str, list[str]]] = {}

    @property
    def explicit_store(self) -> BundleStore | None:
        """The caller-supplied store, or ``None`` if a default store was opened."""
        return self._explicit_store

    def _subdirs(self, prefix: str, key: str) -> list[str]:
        """Non-empty ``key=value`` directory names directly under *prefix*."""
        tag = f"{key}="
        return [
            name
            for name in self.store.list_children(self.bucket, prefix)
            if name.startswith(tag) and len(name) > len(tag)
        ]

    @staticmethod
    def _by_label(names: list[str]) -> dict[str, list[str]]:
        by_label: dict[str, list[str]] = {}
        for name in names:
            by_label.setdefault(name.split("=", 1)[1].lower(), []).append(name)
        return by_label

    def _is_valid_leaf(self, run_prefix: str) -> bool:
        if not self.required_markers:
            return self.store.prefix_exists(self.bucket, run_prefix)
        return all(
            self.store.exists(self.bucket, f"{run_prefix}{marker}")
            for marker in self.required_markers
        )

    def _resource_entries(
        self, provider: str, resource: str
    ) -> list[tuple[str, str, str]]:
        """``(provider_val, resource_val, prefix)`` for every case variant."""
        with self._lock:
            if self._providers is None:
                self._providers = self._by_label(
                    self._subdirs(self._base_prefix, "provider")
                )
            provider_dirs = list(self._providers.get(provider.lower(), ()))

        resource_key = resource.lower()
        entries: list[tuple[str, str, str]] = []
        for provider_dir in provider_dirs:
            with self._lock:
                provider_lock = self._provider_locks.setdefault(
                    provider_dir, threading.Lock()
                )
            with provider_lock:
                resources_by_label = self._resources.get(provider_dir)
                if resources_by_label is None:
                    resources_by_label = self._by_label(
                        self._subdirs(f"{self._base_prefix}{provider_dir}/", "resource")
                    )
                    self._resources[provider_dir] = resources_by_label
            provider_val = provider_dir.split("=", 1)[1]
            for resource_dir in resources_by_label.get(resource_key, ()):
                resource_val = resource_dir.split("=", 1)[1]
                entries.append(
                    (
                        provider_val,
                        resource_val,
                        f"{self._base_prefix}{provider_dir}/{resource_dir}/",
                    )
                )
        return entries

    def resource_prefixes(self, provider: str, resource: str) -> list[str]:
        """Prefixes of every case variant of ``provider/resource``."""
        return [prefix for _, _, prefix in self._resource_entries(provider, resource)]

    def latest_version_earliest_run(
        self, provider: str, resource: str
    ) -> VersionRun | None:
        """Newest successful version and its earliest successful run, or ``None``.

        Versions from every case variant of ``provider/resource`` are merged
        before sorting by `_natural_key`, so a re-collect of an older version
        under one spelling cannot hide a newer version under another.  Within
        each candidate version, runs are tried earliest dated run first, then
        undated runs by name; versions with no run containing all
        ``required_markers`` are skipped.
        """
        version_entries: dict[str, list[tuple[str, str, str]]] = {}
        for provider_val, resource_val, prefix in self._resource_entries(
            provider, resource
        ):
            for version_dir in self._subdirs(prefix, "version"):
                version_val = version_dir.split("=", 1)[1]
                version_entries.setdefault(version_val, []).append(
                    (provider_val, resource_val, f"{prefix}{version_dir}/")
                )

        for version in sorted(version_entries, key=_natural_key, reverse=True):
            runs = [
                (
                    run_dir.split("=", 1)[1],
                    provider_val,
                    resource_val,
                    f"{version_prefix}{run_dir}/",
                )
                for provider_val, resource_val, version_prefix in version_entries[
                    version
                ]
                for run_dir in self._subdirs(version_prefix, "run")
            ]
            # Earliest first: dated runs by date, then undated ones by name.
            runs.sort(
                key=lambda item: (
                    parse_partition_date(item[0]) or datetime.date.max,
                    item[0],
                    item[1],
                    item[2],
                )
            )
            for run, provider_val, resource_val, run_prefix in runs:
                if self._is_valid_leaf(run_prefix):
                    return VersionRun(
                        provider=provider_val,
                        resource=resource_val,
                        version=version,
                        run=run,
                    )
        return None

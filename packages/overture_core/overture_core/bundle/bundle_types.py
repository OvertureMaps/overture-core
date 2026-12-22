"""Concrete bundle types, one per pipeline stage."""

from __future__ import annotations

import datetime
import json
import re
from collections.abc import Collection
from typing import Self

from overture_core.bundle.base import Bundle, _with_store
from overture_core.bundle.components import (
    ATTRIBUTION,
    BRIDGEFILES,
    CHANGELOG,
    CHANGELOG_INTERNAL,
    DIFF_REPORT,
    LICENSE,
    METRICS,
    METRICS_SUMMARY,
    PARTITION_BBOXES,
    PMTILES,
    PROPAGATE,
    REGISTRY,
    RELEASED,
    SUMMARY,
    VALIDATION,
    ComponentKind,
)
from overture_core.bundle.partitions import (
    ProviderResourceIndex,
    _compose_root,
    _resolve_partitions,
)
from overture_core.bundle.store import BundleStore
from overture_core.cloud.aws.object import parse_s3_uri


class _ProviderResourceBundle(Bundle):
    """Source data partitioned by provider, resource, version and run.

    Path structure: ``{ROOT_PATH}/provider={provider}/resource={resource}/version={version}/run={run}``

    Parameters
    ----------
    provider : str
        Data provider name (e.g. ``"esri"``, ``"microsoft"``).
    resource : str
        Resource type (e.g. ``"building"``).
    bucket : str
        S3 bucket name.
    version : str
        Snapshot datestamp (e.g. ``"2026-01-01"``). May be set later.
    run : str
        Run identifier. May be set later.
    namespace : str
        Optional prefix prepended to the root path.
    root_path : str | None
        Override for the root path (defaults to ``ROOT_PATH``).
    """

    PARTITION_KEYS = ("provider", "resource", "version", "run")

    def __init__(
        self,
        provider: str,
        resource: str,
        bucket: str,
        version: str = "",
        run: str = "",
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> None:
        partitions = {
            "provider": provider,
            "resource": resource,
            "version": version,
            "run": run,
        }
        super().__init__(
            bucket=bucket,
            root_path=self.ROOT_PATH if root_path is None else root_path,
            partitions=partitions,
            namespace=namespace,
            store=store,
        )
        self.provider = provider
        self.resource = resource


class _MetricsBundle(Bundle):
    """A bundle with a changelog and metrics."""

    COMPONENTS = (*Bundle.COMPONENTS, CHANGELOG, METRICS, METRICS_SUMMARY)

    @property
    def changelog_uri(self) -> str:
        return self.component_uri(CHANGELOG.name)

    @property
    def changelog_prefix(self) -> str:
        return self.component_prefix(CHANGELOG.name)

    @property
    def metrics_uri(self) -> str:
        return self.component_uri(METRICS.name)

    @property
    def metrics_prefix(self) -> str:
        return self.component_prefix(METRICS.name)

    @property
    def metrics_summary_uri(self) -> str:
        return self.component_uri(METRICS_SUMMARY.name)

    @property
    def metrics_summary_prefix(self) -> str:
        return self.component_prefix(METRICS_SUMMARY.name)


class _PublishingBundle(_MetricsBundle):
    """A bundle with the artifacts written for publishing."""

    COMPONENTS = (
        *_MetricsBundle.COMPONENTS,
        BRIDGEFILES,
        PMTILES,
        PARTITION_BBOXES,
        PROPAGATE,
        LICENSE,
        ATTRIBUTION,
        DIFF_REPORT,
    )

    @property
    def bridgefiles_uri(self) -> str:
        return self.component_uri(BRIDGEFILES.name)

    @property
    def bridgefiles_prefix(self) -> str:
        return self.component_prefix(BRIDGEFILES.name)

    @property
    def pmtiles_uri(self) -> str:
        return self.component_uri(PMTILES.name)

    @property
    def pmtiles_prefix(self) -> str:
        return self.component_prefix(PMTILES.name)

    @property
    def partition_bboxes_uri(self) -> str:
        return self.component_uri(PARTITION_BBOXES.name)

    @property
    def partition_bboxes_prefix(self) -> str:
        return self.component_prefix(PARTITION_BBOXES.name)


class SourceRawBundle(_ProviderResourceBundle):
    """Raw provider data, rooted at ``datasets`` and partitioned by its identifiers.

    The platform's guiding convention places raw data in a shared source-data
    location. Provider-dropped inputs may be complete with a ``success`` marker
    and no ``metadata.json``.
    """

    BUNDLE_TYPE = "source_raw"
    ROOT_PATH = "datasets"

    @classmethod
    def index(
        cls,
        bucket: str,
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
        required_markers: tuple[str, ...] = ("success",),
    ) -> ProviderResourceIndex:
        """Build a reusable case-insensitive index of raw bundles in *bucket*."""
        effective_root = cls.ROOT_PATH if root_path is None else root_path
        return ProviderResourceIndex(
            bucket=bucket,
            root_path=_compose_root(effective_root, namespace),
            store=store,
            required_markers=required_markers,
        )

    @classmethod
    def latest_version_earliest_run(
        cls,
        provider: str,
        resource: str,
        bucket: str,
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
        index: ProviderResourceIndex | None = None,
        required_markers: tuple[str, ...] | None = None,
    ) -> Self | None:
        """Return the earliest successful run of the newest successful version, or ``None``.

        Matches ``provider`` and ``resource`` case-insensitively across variants
        and sorts versions naturally. *required_markers* defaults to
        ``("success",)``. Pass *index* (from `SourceRawBundle.index`) instead of
        *store* and *required_markers* to share cached directory listings
        across lookups; the result carries the index's store and the lookup
        uses its markers.
        """
        effective_root = cls.ROOT_PATH if root_path is None else root_path
        if index is None:
            index = cls.index(
                bucket,
                namespace,
                effective_root,
                store=store,
                required_markers=(
                    ("success",) if required_markers is None else required_markers
                ),
            )
        elif store is not None or required_markers is not None:
            raise ValueError("Pass store and required_markers, or index, not both")
        else:
            index.check_target(bucket, _compose_root(effective_root, namespace))

        match = index.latest_version_earliest_run(provider, resource)
        if match is None:
            return None
        resolved_provider, resolved_resource, version, run = match
        bundle = cls(
            provider=resolved_provider,
            resource=resolved_resource,
            bucket=bucket,
            version=version,
            run=run,
            namespace=namespace,
            root_path=effective_root,
        )
        return _with_store(bundle, index.store)


class SourceIngestBundle(_MetricsBundle, _ProviderResourceBundle):
    """Ingested / normalised source output, rooted at ``feeds``."""

    BUNDLE_TYPE = "source_ingest"
    ROOT_PATH = "feeds"

    @classmethod
    def from_path(
        cls,
        base_path: str,
        partitions: dict[str, str] | None = None,
        *,
        provider: str = "",
        resource: str = "",
        version: str = "",
        run: str = "",
        store: BundleStore | None = None,
    ) -> Self:
        """Create from a bundle-root ``s3://`` URI plus source identifiers.

        The URI path is the bundle root; unlike `Bundle.from_path`, an empty
        path falls back to ``ROOT_PATH``.  Non-empty identifier keywords
        override the same keys in *partitions*.
        """
        values = dict(partitions or {})
        identifiers = {
            "provider": provider,
            "resource": resource,
            "version": version,
            "run": run,
        }
        values.update({key: value for key, value in identifiers.items() if value})
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", base_path) is None:
            root = base_path.strip("/") or cls.ROOT_PATH
            return cls._from_root("", root, values, store=store)
        bucket, root_path = parse_s3_uri(base_path)
        root = root_path.strip("/") or cls.ROOT_PATH
        return cls._from_root(bucket, root, values, store=store)


class ThemeAssembleBundle(_MetricsBundle):
    """Assembled theme data from multiple corpus sources."""

    BUNDLE_TYPE = "theme_assemble"
    ROOT_PATH = "theme_stage"
    PARTITION_KEYS = ("theme", "run")
    COMPONENTS = (*_MetricsBundle.COMPONENTS, SUMMARY, DIFF_REPORT)

    def __init__(
        self,
        theme: str,
        bucket: str,
        run: str = "",
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> None:
        partitions = {"theme": theme, "run": run}
        super().__init__(
            bucket=bucket,
            root_path=self.ROOT_PATH if root_path is None else root_path,
            partitions=partitions,
            namespace=namespace,
            store=store,
        )


class ThemePromoteBundle(_PublishingBundle):
    """Promoted theme with supplemental artifacts."""

    BUNDLE_TYPE = "theme_promote"
    ROOT_PATH = "theme_promote"
    PARTITION_KEYS = ("theme", "schema", "run")
    COMPONENTS = (*_PublishingBundle.COMPONENTS, CHANGELOG_INTERNAL, VALIDATION)

    def __init__(
        self,
        theme: str,
        bucket: str,
        schema: str = "",
        run: str = "",
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> None:
        partitions = {"theme": theme, "schema": schema, "run": run}
        super().__init__(
            bucket=bucket,
            root_path=self.ROOT_PATH if root_path is None else root_path,
            partitions=partitions,
            namespace=namespace,
            store=store,
        )

    @property
    def changelog_internal_uri(self) -> str:
        """URI of the ``changelog_internal`` component."""
        return self.component_uri(CHANGELOG_INTERNAL.name)

    @property
    def changelog_internal_prefix(self) -> str:
        """Key prefix of the ``changelog_internal`` component, without the bucket."""
        return self.component_prefix(CHANGELOG_INTERNAL.name)

    @property
    def validation_uri(self) -> str:
        """URI of the ``validation`` component."""
        return self.component_uri(VALIDATION.name)

    @property
    def validation_prefix(self) -> str:
        """Key prefix of the ``validation`` component, without the bucket."""
        return self.component_prefix(VALIDATION.name)


class ReleaseCandidateBundle(_PublishingBundle):
    """Release candidate with supplemental artifacts.

    A published release is represented by its candidate, which then has a
    ``released`` marker (see `is_released`).
    """

    BUNDLE_TYPE = "release_candidate"
    ROOT_PATH = "release_candidate"
    PARTITION_KEYS = ("release", "run")
    COMPONENTS = (*_PublishingBundle.COMPONENTS, RELEASED, REGISTRY)
    # A published candidate has every marker.
    RELEASED_MARKERS = tuple(
        c.name for c in COMPONENTS if c.kind is ComponentKind.MARKER
    )

    def __init__(
        self,
        bucket: str,
        release: str = "",
        run: str = "",
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> None:
        partitions = {"release": release, "run": run}
        super().__init__(
            bucket=bucket,
            root_path=self.ROOT_PATH if root_path is None else root_path,
            partitions=partitions,
            namespace=namespace,
            store=store,
        )

    @classmethod
    def resolve_latest_released(
        cls,
        release: str,
        bucket: str,
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> ReleaseCandidateBundle:
        """Return the latest released run for *release*.

        Scans S3 for ``run=`` partitions under ``release={release}``,
        filtering to those that have both a ``success`` and a ``released``
        marker file.  Raises `PartitionResolutionError` when none is found.
        An explicit *store* is used for the scan and attached to the result.
        """
        if root_path is None:
            root_path = cls.ROOT_PATH
        scan_root = _compose_root(root_path, namespace)
        result = _resolve_partitions(
            bucket=bucket,
            root_path=scan_root,
            partition_keys=list(cls.PARTITION_KEYS),
            overrides={"release": release},
            required_markers=cls.RELEASED_MARKERS,
            store=store,
        )
        bundle = cls(
            bucket=bucket,
            release=result["release"],
            run=result["run"],
            namespace=namespace,
            root_path=root_path,
        )
        return _with_store(bundle, store)

    @property
    def release(self) -> str:
        """Convenience accessor for the ``release`` partition."""
        return self._partitions.get("release", "")

    @property
    def registry_uri(self) -> str:
        """URI of the ``registry`` component."""
        return self.component_uri(REGISTRY.name)

    @property
    def registry_prefix(self) -> str:
        """Key prefix of the ``registry`` component, without the bucket."""
        return self.component_prefix(REGISTRY.name)

    def is_released(self) -> bool:
        """Return True if the candidate has a ``released`` marker."""
        return self._open_store().exists(*self._object_key(RELEASED.name))

    def is_deletable(
        self,
        min_age_days: float,
        siblings: list[Bundle],
        now: datetime.datetime | None = None,
        *,
        successful: Collection[Bundle] | None = None,
    ) -> tuple[bool, str]:
        """Like `Bundle.is_deletable`, but a published candidate is always kept."""
        if self.is_released():
            return False, "is a published release (has a released marker)"
        return super().is_deletable(min_age_days, siblings, now, successful=successful)


def release_version_from_uri(uri: str) -> str:
    """Return the release version of a release candidate bundle URI.

    ``s3://bucket/.../release_candidate/release=<ver>/run=<id>`` gives ``<ver>``.

    Raises:
        ValueError: If *uri* is not a release candidate bundle URI.
    """
    match = re.fullmatch(
        r"s3://[^/]+/(?:[^/]+/)*release_candidate/release=(\d{4}-\d{2}-\d{2}\.\d+)/run=[^/]+",
        uri,
    )
    if not match:
        raise ValueError(f"Not a release candidate bundle: {uri!r}")
    return str(match[1])


class ScratchBundle(Bundle):
    """Ephemeral debug or intermediate output, labeled by purpose.

    Path structure: ``scratch/purpose={purpose}/run={run}``

    Parameters
    ----------
    purpose : str
        Short label for what this data is (e.g. ``"quality_score_debug"``).
    bucket : str
        S3 bucket name.
    run : str
        Run identifier (e.g. a timestamp) distinguishing this write from
        others with the same purpose.
    namespace : str
        Optional prefix prepended to the root path.
    root_path : str | None
        Override for the root path (defaults to ``"scratch"``).
    """

    BUNDLE_TYPE = "scratch"
    ROOT_PATH = "scratch"
    PARTITION_KEYS = ("purpose", "run")

    def __init__(
        self,
        purpose: str,
        bucket: str,
        run: str = "",
        namespace: str = "",
        root_path: str | None = None,
        *,
        store: BundleStore | None = None,
    ) -> None:
        partitions = {"purpose": purpose, "run": run}
        super().__init__(
            bucket=bucket,
            root_path=self.ROOT_PATH if root_path is None else root_path,
            partitions=partitions,
            namespace=namespace,
            store=store,
        )


class ModelBundle(Bundle):
    """A trained model, one bundle per training run, kept indefinitely.

    Path structure: ``{root_path}/model={model}/run={run}``, with
    ``model_pointer.json`` under ``model={model}`` naming the default run.
    There is no standard root, so `discover_all` and `cleanup_all` don't
    apply.

    Parameters
    ----------
    model : str
        Model name (e.g. ``"places_quality"``).
    bucket : str
        S3 bucket name.
    root_path : str
        Root path the models are stored under.
    run : str
        Training run identifier. May be set later.
    namespace : str
        Optional prefix prepended to the root path.
    """

    BUNDLE_TYPE = "model"
    PARTITION_KEYS = ("model", "run")

    def __init__(
        self,
        model: str,
        bucket: str,
        root_path: str,
        run: str = "",
        namespace: str = "",
        *,
        store: BundleStore | None = None,
    ) -> None:
        super().__init__(
            bucket=bucket,
            root_path=root_path,
            partitions={"model": model, "run": run},
            namespace=namespace,
            store=store,
        )

    @property
    def pointer_uri(self) -> str:
        """URI of ``model_pointer.json``, which names the model's default run."""
        return f"{self.uri_through_partition('model')}/model_pointer.json"

    def read_pointer(self) -> str | None:
        """Return the run the model pointer names, or ``None`` without a pointer."""
        body = self._open_store().read(*parse_s3_uri(self.pointer_uri))
        if not body:
            return None
        run = json.loads(body)["run"]
        return str(run) if run is not None else None

    def write_pointer(self) -> None:
        """Point the model at this bundle's run."""
        self._open_store().write(
            *parse_s3_uri(self.pointer_uri), json.dumps({"run": self.run}).encode()
        )

"""Resolving which public Overture release to use.

A caller that needs "the latest release" has to settle on one release and
use it throughout. `resolve_release` makes that choice and says where it
came from, so the caller can record it.
"""

from __future__ import annotations

import http.client
import json
import re
import urllib.request
from dataclasses import dataclass
from typing import Any, Literal

from overture_core.cloud.aws.object import list_common_prefixes
from overture_core.stac.catalog import PROD_ROOT_HREF

ReleaseSource = Literal["pinned", "stac", "bucket"]

RELEASE_PREFIX = "release/"
_RELEASE_NAME = re.compile(r"\d{4}-\d{2}-\d{2}\.\d+")
STAC_TIMEOUT_SECONDS = 30


class StacUnavailableError(RuntimeError):
    """The STAC catalog could not be fetched or was not valid JSON.

    Usually transient (DNS, connection, timeout, HTTP error, truncated or
    non-JSON body), so a caller may retry before allowing the bucket fallback.
    """


class StacCatalogError(RuntimeError):
    """The STAC catalog answered but names no latest release.

    Not transient: retrying or falling back would hide a broken catalog.
    """


class ReleaseNotFoundError(LookupError):
    """The chosen release, or any release at all, is not in the release bucket."""


@dataclass(frozen=True)
class ResolvedRelease:
    """The release that was chosen and where its name came from."""

    release: str
    source: ReleaseSource
    uri: str
    """S3 URI of the release root, e.g. ``s3://bucket/release/2026-03-18.0``.

    When a theme was requested, the ``theme=<theme>`` folder under the release.
    """


def read_latest_release_field_from_stac(
    root_href: str = PROD_ROOT_HREF, *, timeout: float = STAC_TIMEOUT_SECONDS
) -> str:
    """Return the release the STAC root catalog at *root_href* marks as latest.

    Reads the catalog's top-level ``latest`` field, which the publish step
    sets once a release is fully copied to the release bucket. This differs
    from `read_latest_release_from_stac`, which takes the greatest child
    catalog ID and reads through ``pystac`` with no timeout.

    Raises:
        StacUnavailableError: If the catalog cannot be fetched within
            *timeout* seconds or its body is not JSON.
        StacCatalogError: If the catalog is not an object with a non-empty
            ``latest`` string.
    """
    url = f"{root_href.rstrip('/')}/catalog.json"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            catalog = json.loads(response.read())
    except (OSError, ValueError, http.client.HTTPException) as exc:
        raise StacUnavailableError(
            f"Could not read the STAC catalog at {url}: {exc}"
        ) from exc

    latest = catalog.get("latest") if isinstance(catalog, dict) else None
    if not isinstance(latest, str) or not latest:
        raise StacCatalogError(f"No 'latest' release in the STAC catalog at {url}")
    return latest


def resolve_release(
    release_bucket: str,
    *,
    pinned: str | None = None,
    allow_bucket_fallback: bool = False,
    root_href: str = PROD_ROOT_HREF,
    prefix: str = RELEASE_PREFIX,
    client: Any = None,
    theme: str | None = None,
) -> ResolvedRelease:
    """Choose a public release, in a fixed order.

    1. *pinned*, a release name such as ``2026-04-15.0``. Empty, ``None``
       and ``"latest"`` (any case) mean nothing is pinned.
    2. The release the STAC catalog at *root_href* marks as latest. The
       catalog is only updated once a release is fully published, so unlike
       a bucket listing it never names a half-copied release.
    3. Only when *allow_bucket_fallback* is true and the catalog could not be
       read: the greatest release name (``YYYY-MM-DD.N``) under *prefix* in
       *release_bucket*. Other folders there are ignored.

    Whichever is chosen must exist under *prefix* in *release_bucket*.

    A caller with retries should pass ``allow_bucket_fallback=True`` on its
    last attempt only, so a short catalog outage is retried instead of
    settling for the listing.

    *client* is an optional boto3 S3 client to reuse. *theme*, when set, makes
    the returned ``uri`` the ``theme=<theme>`` folder under the release.

    Raises:
        StacUnavailableError: If the catalog could not be read and
            *allow_bucket_fallback* is false.
        StacCatalogError: If the catalog names no latest release. Never
            falls back.
        ReleaseNotFoundError: If the chosen release is not in the bucket, or
            the fallback finds no release there.
    """
    prefix = prefix.strip("/")
    prefix = f"{prefix}/" if prefix else ""
    release = pinned if pinned and pinned.lower() != "latest" else None
    source: ReleaseSource = "pinned"
    if release is None:
        try:
            release = read_latest_release_field_from_stac(root_href)
            source = "stac"
        except StacUnavailableError:
            if not allow_bucket_fallback:
                raise
            source = "bucket"

    available = list_common_prefixes(release_bucket, prefix, client=client)
    location = f"s3://{release_bucket}/{prefix}"
    if release is None:
        # Other folders can sit next to the releases, so only names shaped
        # like a release (YYYY-MM-DD.N) are candidates.
        releases = [name for name in available if _RELEASE_NAME.fullmatch(name)]
        if not releases:
            raise ReleaseNotFoundError(f"No release found under {location}")
        release = max(releases)
    elif release not in available:
        raise ReleaseNotFoundError(
            f"Release '{release}' (from {source}) is not under {location}"
        )
    uri = f"{location}{release}"
    if theme:
        uri = f"{uri}/theme={theme}"
    return ResolvedRelease(release=release, source=source, uri=uri)

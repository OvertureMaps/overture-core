"""Source references: locations, immutable pins and bundle layout.

An extraction reads an exact, read-only source: a Parquet dataset or a bundle
data prefix, on S3 (``s3://bucket/prefix``) or on local disk. Floating
references are rejected: a path segment (or ``key=value`` value) such as
``latest`` or ``default``, and glob characters. The source must also carry
an immutable pin:

- ``partition``: ``version=<v>`` and ``run=<r>`` path segments, as in an
  Overture pipeline bundle (``.../version=2026-12-05/run=20261206T003500/data/``);
- ``release``: a ``release/<YYYY-MM-DD.N>`` segment pair, as in the public
  Overture release bucket;
- ``object-versions``: S3 object version IDs, resolved and recorded at
  extraction time, so a refresh reads exactly the same objects.

The fixture's ``data/`` mirrors the source's path below a data root: the
bundle's ``data`` directory when the path has one, else the release
directory, else the source itself.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Literal

from overture_testkit.errors import ExtractError

PinKind = Literal["partition", "release", "object-versions"]
"""How a source is pinned to immutable data."""

FLOATING_NAMES = frozenset(
    {
        "current",
        "default",
        "head",
        "latest",
        "live",
        "main",
        "master",
        "newest",
        "stable",
    }
)
"""Path segments (or ``key=value`` values) that name data that can change."""

_GLOB_CHARS = re.compile(r"[*?\[\]{}]")
_RELEASE = re.compile(r"^\d{4}-\d{2}-\d{2}([.-][A-Za-z0-9.-]+)?$")


@dataclass(frozen=True)
class Location:
    """A local path or an S3 prefix, split into comparable parts.

    Attributes:
        scheme: ``file`` for local paths, ``s3`` for S3.
        bucket: The S3 bucket; empty for local paths.
        path: The S3 key prefix without leading or trailing slashes, or the
            absolute local path.
    """

    scheme: Literal["file", "s3"]
    bucket: str
    path: str

    @classmethod
    def parse(cls, text: str) -> Location:
        """Parse an ``s3://`` URI, a ``file://`` URI or a local path.

        Args:
            text: The reference.

        Returns:
            The location; local paths are made absolute.

        Raises:
            ExtractError: For an empty reference, another URI scheme, or an
                S3 URI without a bucket.
        """
        text = text.strip()
        if not text:
            raise ExtractError("source: must not be empty")
        if text.startswith("s3://"):
            bucket, _, key = text[len("s3://") :].partition("/")
            if not bucket:
                raise ExtractError(f"source {text!r}: an S3 URI needs a bucket")
            return cls("s3", bucket, key.strip("/"))
        if text.startswith("file://"):
            text = text[len("file://") :]
        elif "://" in text:
            raise ExtractError(
                f"source {text!r}: only s3:// URIs and local paths are supported"
            )
        return cls("file", "", Path(text).expanduser().resolve().as_posix())

    @classmethod
    def from_segments(
        cls, scheme: Literal["file", "s3"], bucket: str, segments: tuple[str, ...]
    ) -> Location:
        """Build a location from its path segments."""
        joined = "/".join(segments)
        return cls(scheme, bucket, f"/{joined}" if scheme == "file" else joined)

    @property
    def uri(self) -> str:
        """The location as an ``s3://`` URI or an absolute local path."""
        if self.scheme == "s3":
            return f"s3://{self.bucket}/{self.path}"
        return self.path

    @property
    def segments(self) -> tuple[str, ...]:
        """The path's non-empty segments."""
        return tuple(part for part in self.path.split("/") if part)

    def prefix(self, count: int) -> Location:
        """The location made of the first ``count`` path segments."""
        return Location.from_segments(self.scheme, self.bucket, self.segments[:count])

    def child(self, relative: str) -> Location:
        """The location of a POSIX path relative to this one.

        Args:
            relative: The relative path; ``""`` is this location.

        Returns:
            The child location.

        Raises:
            ExtractError: If ``relative`` is absolute or climbs out with ``..``.
        """
        path = PurePosixPath(relative)
        if path.is_absolute() or ".." in path.parts:
            raise ExtractError(
                f"dataset {relative!r}: must be a path relative to the data root"
            )
        extra = tuple(part for part in path.parts if part not in ("", "."))
        return Location.from_segments(self.scheme, self.bucket, self.segments + extra)

    def relative_to(self, root: Location) -> str | None:
        """This location's path below ``root``.

        Args:
            root: The parent location.

        Returns:
            The relative POSIX path (``""`` for the root itself), or ``None``
            when this location is not below ``root``.
        """
        if (self.scheme, self.bucket) != (root.scheme, root.bucket):
            return None
        mine, theirs = self.segments, root.segments
        if mine[: len(theirs)] != theirs:
            return None
        return "/".join(mine[len(theirs) :])


@dataclass(frozen=True)
class SourcePin:
    """The immutable pin a source carries.

    Attributes:
        kind: How the source is pinned.
        values: The pinning values, such as ``version`` and ``run``.
    """

    kind: PinKind
    values: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        return {"kind": self.kind, **self.values}


def check_not_floating(location: Location) -> None:
    """Reject a reference to data that can change.

    Args:
        location: The source.

    Raises:
        ExtractError: If a path segment or ``key=value`` value is a floating
            name such as ``latest``, or the path has glob characters.
    """
    if _GLOB_CHARS.search(location.path):
        raise ExtractError(
            f"source {location.uri!r}: glob characters are not allowed; name an "
            "exact dataset prefix"
        )
    for segment in location.segments:
        value = segment.partition("=")[2] if "=" in segment else segment
        if value.lower() in FLOATING_NAMES:
            raise ExtractError(
                f"source {location.uri!r}: {segment!r} is a floating reference; "
                "name an exact version and run (or release) instead"
            )


def detect_pin(location: Location) -> SourcePin | None:
    """The path pin of a location, if it has one.

    Args:
        location: The source.

    Returns:
        A ``partition`` pin for ``version=`` plus ``run=`` segments, a
        ``release`` pin for a ``release/<date>`` segment pair, else ``None``.
    """
    segments = location.segments
    values: dict[str, str] = {}
    for segment in segments:
        key, sep, value = segment.partition("=")
        if sep and key in ("version", "run") and value:
            values[key] = value
    if set(values) == {"version", "run"}:
        return SourcePin("partition", values)
    for index in range(len(segments) - 1):
        if segments[index] == "release" and _RELEASE.match(segments[index + 1]):
            return SourcePin("release", {"release": segments[index + 1]})
    return None


def require_pin(location: Location, *, object_versions: bool) -> SourcePin:
    """Validate a source reference and return its pin.

    Args:
        location: The source.
        object_versions: Pin by S3 object version IDs instead of the path.

    Returns:
        The pin.

    Raises:
        ExtractError: If the reference is floating, or names neither a path
            pin nor (for S3) object versions.
    """
    check_not_floating(location)
    if object_versions:
        if location.scheme != "s3":
            raise ExtractError(
                f"source {location.uri!r}: object version pins need an s3:// source"
            )
        return SourcePin("object-versions")
    pin = detect_pin(location)
    if pin is None:
        raise ExtractError(
            f"source {location.uri!r} is not pinned: name an exact version= and "
            "run= (or release/<date>) in the path, or pin S3 object versions "
            "with --pin-object-versions"
        )
    return pin


def _pin_end(segments: tuple[str, ...], pin: SourcePin | None) -> int:
    """Index just past the deepest segment that pins the path, or 0."""
    end = 0
    for index, segment in enumerate(segments):
        key = segment.partition("=")[0]
        if "=" in segment and key in ("version", "run"):
            end = index + 1
        elif (
            pin is not None
            and pin.kind == "release"
            and index > 0
            and segments[index - 1] == "release"
            and segment == pin.values["release"]
        ):
            end = index + 1
    return end


def bundle_layout(
    location: Location, pin: SourcePin | None, *, is_file: bool
) -> tuple[Location, Location | None]:
    """The directory the fixture's ``data/`` mirrors, and the source's bundle.

    A ``data`` segment at or below the pinned part of the path (after
    ``version=`` and ``run=``, or the release) marks an Overture bundle: its
    ``data`` directory is the data root and the directory above it is the
    bundle root, which holds ``metadata.json`` and ``success``.

    Args:
        location: The source.
        pin: The source's pin.
        is_file: Whether the source is a single file.

    Returns:
        The data root and the bundle root. Without a bundle, the data root is
        the release directory of a ``release`` pin, else the source's
        directory, and the bundle root is ``None``.
    """
    segments = location.segments
    end = _pin_end(segments, pin)
    last = len(segments) - 1 if is_file else len(segments)
    for index in range(last - 1, end - 1, -1):
        if segments[index] == "data":
            return location.prefix(index + 1), location.prefix(index)
    if pin is not None and pin.kind == "release" and end:
        return location.prefix(end), None
    return location.prefix(last), None

"""Read-only access to a source's objects, on local disk or S3.

A store lists the Parquet files of a dataset, fingerprints them, reads small
bundle files such as ``metadata.json``, and gives the engine a way to read
the data. S3 is read with boto3, anonymously for public buckets or with a
named profile, and DuckDB reads S3 objects through a small fsspec filesystem
backed by the same client, so every engine uses one credential path, reads
exactly the listed objects (and object versions), and never needs DuckDB's
network extensions.

Only files ending in ``.parquet`` are data. Names starting with ``_`` or
``.`` (Spark's ``_SUCCESS``, ``.crc`` files) are skipped, as are directories
starting with either.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from overture_testkit.errors import EngineError, ExtractError
from overture_testkit.extract.source import Location

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa

DUCKDB_S3_PROTOCOL = "litmus-s3"
"""Protocol DuckDB uses for S3 objects read through the store's client."""

READ_BLOCK_SIZE = 2 * 1024 * 1024
"""Bytes fetched per ranged S3 read."""


@dataclass(frozen=True)
class SourceObject:
    """One data file of a source.

    Attributes:
        location: Where the file is.
        size: Its size in bytes.
        etag: The S3 ETag, or ``sha256:<hex>`` of a local file.
        version_id: The S3 object version, when versions are pinned.
    """

    location: Location
    size: int
    etag: str
    version_id: str | None = None

    def to_dict(self, root: Location) -> dict[str, object]:
        """A JSON-serializable form, with the path relative to ``root``."""
        relative = self.location.relative_to(root)
        record: dict[str, object] = {
            "path": self.location.uri if relative is None else relative,
            "size": self.size,
            "etag": self.etag,
        }
        if self.version_id is not None:
            record["version_id"] = self.version_id
        return record


def objects_digest(objects: Sequence[SourceObject], root: Location) -> str:
    """A SHA-256 over a listing's paths, sizes, ETags and versions.

    Args:
        objects: The listing.
        root: Paths are taken relative to this location.

    Returns:
        The hex digest.
    """
    lines = sorted(
        "\t".join(
            [
                str(obj.to_dict(root)["path"]),
                str(obj.size),
                obj.etag,
                obj.version_id or "",
            ]
        )
        for obj in objects
    )
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def _is_data_name(relative: str) -> bool:
    parts = [part for part in relative.split("/") if part]
    if not parts or not parts[-1].endswith(".parquet"):
        return False
    return not any(part.startswith(("_", ".")) for part in parts)


def file_sha256(path: Path) -> str:
    """The hex SHA-256 of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class ObjectStore(ABC):
    """Read-only access to a source's objects."""

    @abstractmethod
    def list_dataset(
        self, location: Location, *, versions: bool = False
    ) -> list[SourceObject]:
        """List a dataset's Parquet files.

        Args:
            location: A dataset directory (prefix) or a single file.
            versions: Record each object's current version ID (S3 only).

        Returns:
            The files, sorted by path; empty when there are none.
        """

    @abstractmethod
    def head(
        self, location: Location, version_id: str | None = None
    ) -> SourceObject | None:
        """Describe one object, or return ``None`` when it does not exist."""

    @abstractmethod
    def read_bytes(self, location: Location) -> bytes | None:
        """Read a small object, or return ``None`` when it does not exist."""

    @abstractmethod
    def parquet_source(self, obj: SourceObject) -> object:
        """What pyarrow reads a data file from: a local path or a file object."""

    @abstractmethod
    def duckdb_path(self, obj: SourceObject) -> str:
        """The path DuckDB reads a data file from."""

    def register(self, connection: duckdb.DuckDBPyConnection) -> None:
        """Let a DuckDB connection read this store's paths."""

    def parquet_schema(self, obj: SourceObject) -> pa.Schema:
        """Read a data file's Arrow schema, with its key-value metadata.

        Args:
            obj: The data file.

        Returns:
            The schema from the file's footer.

        Raises:
            EngineError: If the file cannot be read as Parquet.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        source = self.parquet_source(obj)
        try:
            return pq.read_schema(source)
        except (OSError, pa.ArrowException) as exc:
            raise EngineError(
                f"cannot read the Parquet footer of {obj.location.uri}: {exc}"
            ) from exc
        finally:
            close = getattr(source, "close", None)
            if callable(close):
                close()


class LocalStore(ObjectStore):
    """Objects on local disk."""

    def list_dataset(
        self, location: Location, *, versions: bool = False
    ) -> list[SourceObject]:
        """List a local dataset's Parquet files.

        Raises:
            ExtractError: If the path does not exist.
        """
        root = Path(location.path)
        if root.is_file():
            return [self._describe(root)]
        if not root.is_dir():
            raise ExtractError(f"source {location.uri!r} does not exist")
        found: list[SourceObject] = []
        for current, dirs, names in os.walk(root):
            dirs[:] = sorted(d for d in dirs if not d.startswith(("_", ".")))
            for name in sorted(names):
                path = Path(current) / name
                if _is_data_name(path.relative_to(root).as_posix()):
                    found.append(self._describe(path))
        return sorted(found, key=lambda obj: obj.location.path)

    @staticmethod
    def _describe(path: Path) -> SourceObject:
        return SourceObject(
            Location.parse(str(path)),
            path.stat().st_size,
            f"sha256:{file_sha256(path)}",
        )

    def head(
        self, location: Location, version_id: str | None = None
    ) -> SourceObject | None:
        """Describe a local file."""
        path = Path(location.path)
        return self._describe(path) if path.is_file() else None

    def read_bytes(self, location: Location) -> bytes | None:
        """Read a local file."""
        path = Path(location.path)
        return path.read_bytes() if path.is_file() else None

    def parquet_source(self, obj: SourceObject) -> object:
        """The file's local path."""
        return obj.location.path

    def duckdb_path(self, obj: SourceObject) -> str:
        """The file's local path."""
        return obj.location.path


@contextlib.contextmanager
def aws_errors(action: str) -> Generator[None, None, None]:
    """Turn botocore errors into ``EngineError`` with what was being done.

    Args:
        action: What was being done, such as ``listing s3://bucket/prefix``.

    Yields:
        Nothing.

    Raises:
        EngineError: For any botocore error.
    """
    from botocore.exceptions import BotoCoreError, ClientError

    try:
        yield
    except ClientError as exc:
        error = exc.response.get("Error", {})
        raise EngineError(
            f"{action}: {error.get('Code', 'error')}: {error.get('Message', exc)}"
        ) from exc
    except BotoCoreError as exc:
        raise EngineError(f"{action}: {exc}") from exc


def _not_found(exc: Exception) -> bool:
    from botocore.exceptions import ClientError

    if not isinstance(exc, ClientError):
        return False
    code = str(exc.response.get("Error", {}).get("Code", ""))
    return code in ("404", "NoSuchKey", "NotFound", "NoSuchVersion")


def _strip_etag(etag: object) -> str:
    return str(etag or "").strip('"')


class S3Store(ObjectStore):
    """Objects in S3, read with a boto3 client.

    Attributes:
        client: The boto3 S3 client.
    """

    def __init__(self, client: Any) -> None:
        self.client = client
        self._known: dict[str, SourceObject] = {}
        self._filesystem: Any = None

    def _remember(self, obj: SourceObject) -> SourceObject:
        self._known[f"{obj.location.bucket}/{obj.location.path}"] = obj
        return obj

    def list_dataset(
        self, location: Location, *, versions: bool = False
    ) -> list[SourceObject]:
        """List an S3 dataset's Parquet files.

        Raises:
            ExtractError: If ``versions`` is set and the bucket does not keep
                object versions.
            EngineError: If S3 cannot be listed.
        """
        prefix = f"{location.path}/" if location.path else ""
        found: list[SourceObject] = []
        with aws_errors(f"listing {location.uri}"):
            if versions:
                pages = self.client.get_paginator("list_object_versions").paginate(
                    Bucket=location.bucket, Prefix=prefix
                )
                entries = [
                    entry
                    for page in pages
                    for entry in page.get("Versions", [])
                    if entry.get("IsLatest")
                ]
            else:
                pages = self.client.get_paginator("list_objects_v2").paginate(
                    Bucket=location.bucket, Prefix=prefix
                )
                entries = [
                    entry for page in pages for entry in page.get("Contents", [])
                ]
        for entry in entries:
            key = str(entry["Key"])
            if not _is_data_name(key[len(prefix) :]):
                continue
            found.append(self._object(location.bucket, key, entry, versions=versions))
        if not found and location.path.endswith(".parquet"):
            single = self._versioned(location) if versions else self.head(location)
            if single is not None:
                found.append(single)
        return sorted(found, key=lambda obj: obj.location.path)

    def _versioned(self, location: Location) -> SourceObject | None:
        with aws_errors(f"listing versions of {location.uri}"):
            pages = self.client.get_paginator("list_object_versions").paginate(
                Bucket=location.bucket, Prefix=location.path
            )
            for page in pages:
                for entry in page.get("Versions", []):
                    if entry["Key"] == location.path and entry.get("IsLatest"):
                        return self._object(
                            location.bucket, location.path, entry, versions=True
                        )
        return None

    def _object(
        self, bucket: str, key: str, entry: dict[str, Any], *, versions: bool
    ) -> SourceObject:
        version_id: str | None = None
        if versions:
            version_id = str(entry.get("VersionId") or "null")
            if version_id == "null":
                raise ExtractError(
                    f"s3://{bucket}/{key} has no object version: the bucket does not "
                    "keep versions, so --pin-object-versions cannot pin it"
                )
        return self._remember(
            SourceObject(
                Location("s3", bucket, key),
                int(entry["Size"]),
                _strip_etag(entry.get("ETag")),
                version_id,
            )
        )

    def head(
        self, location: Location, version_id: str | None = None
    ) -> SourceObject | None:
        """Describe an S3 object (a specific version when given)."""
        arguments: dict[str, str] = {"Bucket": location.bucket, "Key": location.path}
        if version_id:
            arguments["VersionId"] = version_id
        with aws_errors(f"reading {location.uri}"):
            try:
                response = self.client.head_object(**arguments)
            except Exception as exc:
                if _not_found(exc):
                    return None
                raise
        return self._remember(
            SourceObject(
                location,
                int(response["ContentLength"]),
                _strip_etag(response.get("ETag")),
                version_id,
            )
        )

    def read_bytes(self, location: Location) -> bytes | None:
        """Read a small S3 object."""
        with aws_errors(f"reading {location.uri}"):
            try:
                response = self.client.get_object(
                    Bucket=location.bucket, Key=location.path
                )
            except Exception as exc:
                if _not_found(exc):
                    return None
                raise
            return bytes(response["Body"].read())

    def read_range(self, bucket: str, key: str, start: int, end: int) -> bytes:
        """Read bytes ``[start, end)`` of an object, at its pinned version if any."""
        arguments: dict[str, str] = {
            "Bucket": bucket,
            "Key": key,
            "Range": f"bytes={start}-{end - 1}",
        }
        known = self._known.get(f"{bucket}/{key}")
        if known is not None and known.version_id:
            arguments["VersionId"] = known.version_id
        with aws_errors(f"reading s3://{bucket}/{key}"):
            return bytes(self.client.get_object(**arguments)["Body"].read())

    def size(self, bucket: str, key: str) -> int:
        """The size of an object, from its listing when known."""
        known = self._known.get(f"{bucket}/{key}")
        if known is None:
            known = self.head(Location("s3", bucket, key))
            if known is None:
                raise FileNotFoundError(f"s3://{bucket}/{key}")
        return known.size

    @property
    def filesystem(self) -> Any:
        """An fsspec filesystem that reads this store's objects."""
        if self._filesystem is None:
            self._filesystem = make_filesystem(self)
        return self._filesystem

    def parquet_source(self, obj: SourceObject) -> object:
        """An fsspec file that reads the object with ranged requests."""
        self._remember(obj)
        return self.filesystem.open(f"{obj.location.bucket}/{obj.location.path}", "rb")

    def duckdb_path(self, obj: SourceObject) -> str:
        """A ``litmus-s3://`` path served by ``register``."""
        self._remember(obj)
        return f"{DUCKDB_S3_PROTOCOL}://{obj.location.bucket}/{obj.location.path}"

    def register(self, connection: duckdb.DuckDBPyConnection) -> None:
        """Register the store's fsspec filesystem with DuckDB."""
        connection.register_filesystem(self.filesystem)


def make_filesystem(store: S3Store) -> Any:
    """An fsspec filesystem serving ``litmus-s3://bucket/key`` from a store.

    Args:
        store: The S3 store whose client and pinned versions it uses.

    Returns:
        The filesystem.

    Raises:
        EngineError: If fsspec is not installed.
    """
    try:
        from fsspec.spec import AbstractBufferedFile, AbstractFileSystem
    except ImportError as exc:  # pragma: no cover - the extract extra installs it
        raise EngineError(
            "reading S3 needs fsspec: install overture-testkit[extract]"
        ) from exc

    def split(path: str) -> tuple[str, str]:
        stripped = path.split("://", 1)[-1]
        bucket, _, key = stripped.partition("/")
        return bucket, key

    class _File(AbstractBufferedFile):
        def _fetch_range(self, start: int, end: int) -> bytes:
            bucket, key = split(self.path)
            return store.read_range(bucket, key, start, end)

    class _FileSystem(AbstractFileSystem):
        protocol = DUCKDB_S3_PROTOCOL
        cachable = False

        def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
            bucket, key = split(path)
            try:
                size = store.size(bucket, key)
            except EngineError as exc:
                raise OSError(str(exc)) from exc
            return {"name": f"{bucket}/{key}", "size": size, "type": "file"}

        def modified(self, path: str) -> Any:
            import datetime

            return datetime.datetime.fromtimestamp(0, tz=datetime.timezone.utc)

        def _open(
            self,
            path: str,
            mode: str = "rb",
            block_size: int | None = None,
            autocommit: bool = True,
            cache_options: dict[str, Any] | None = None,
            **kwargs: Any,
        ) -> Any:
            return _File(
                self,
                path,
                mode,
                block_size=block_size or READ_BLOCK_SIZE,
                cache_type="readahead",
                size=self.info(path)["size"],
            )

    return _FileSystem()


def aws_session(
    profile: str | None, *, factory: Callable[..., Any] | None = None
) -> Any:
    """A boto3 session for a named profile, or the default credential chain.

    Args:
        profile: The AWS profile, or ``None``.
        factory: Builds the session instead of ``boto3.Session``; for tests.

    Returns:
        The session.

    Raises:
        EngineError: If boto3 is missing or the profile does not exist.
    """
    try:
        import boto3
        from botocore.exceptions import BotoCoreError
    except ImportError as exc:  # pragma: no cover - the extract extra installs it
        raise EngineError(
            "reading S3 needs boto3: install overture-testkit[extract]"
        ) from exc
    build = factory or boto3.Session
    try:
        return build(profile_name=profile) if profile else build()
    except BotoCoreError as exc:
        raise EngineError(f"AWS profile {profile!r}: {exc}") from exc


def s3_client(
    session: Any, *, anonymous: bool, region: str | None, endpoint_url: str | None
) -> Any:
    """An S3 client, unsigned for anonymous access to public buckets.

    Args:
        session: The boto3 session.
        anonymous: Send unsigned requests.
        region: The bucket's region, or ``None`` for the session's.
        endpoint_url: An S3-compatible endpoint instead of AWS.

    Returns:
        The client.
    """
    from botocore import UNSIGNED
    from botocore.config import Config

    config = Config(signature_version=UNSIGNED) if anonymous else None
    with aws_errors("creating an S3 client"):
        return session.client(
            "s3", region_name=region, endpoint_url=endpoint_url, config=config
        )


def bucket_region(client: Any, bucket: str) -> str | None:
    """The region S3 reports for a bucket, from ``HeadBucket``.

    Args:
        client: An S3 client in any region.
        bucket: The bucket.

    Returns:
        The region, or ``None`` when S3 does not report it.
    """
    from botocore.exceptions import BotoCoreError, ClientError

    try:
        response = client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        response = exc.response
    except BotoCoreError:
        return None
    headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
    region = headers.get("x-amz-bucket-region")
    return str(region) if region else None

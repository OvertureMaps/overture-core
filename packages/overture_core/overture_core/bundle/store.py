"""Storage backends for the bundle model.

`overture_core.bundle.bundle` does all its object storage access through a
`BundleStore`:

- `S3BundleStore` -- the default, backed by `overture_core.cloud.aws.object`.
- `InMemoryBundleStore` -- dict-backed, for tests and offline tools.

Every method takes an explicit *bucket*, so one store can serve several
buckets.  Keys and prefixes are bucket-relative and ``/``-delimited.  A
bundle's components (its type's ``COMPONENTS``) are the children of its base
prefix: list them with `BundleStore.list_children` and test one with
`BundleStore.prefix_exists` on ``<base_prefix>/<component>/``.
"""

from __future__ import annotations

import datetime
import threading
from collections.abc import Callable, Iterator
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote

import boto3

from overture_core.cloud.aws import object as s3_object
from overture_core.cloud.aws.object import FOLDER_PLACEHOLDER


@runtime_checkable
class BundleStore(Protocol):
    """Object storage operations the bundle model needs.

    Implementations must be safe to call from several threads at once:
    `Bundle.initialize_batch` and `Bundle.finalize_batch` share one store
    across a thread pool.
    """

    def exists(self, bucket: str, key: str) -> bool:
        """Return whether an object exists at exactly ``bucket/key``."""
        ...

    def last_modified(self, bucket: str, key: str) -> datetime.datetime | None:
        """Return when ``bucket/key`` was last written, or ``None`` if missing.

        The time is timezone-aware UTC.
        """
        ...

    def prefix_exists(self, bucket: str, prefix: str) -> bool:
        """Return whether at least one object key starts with *prefix*.

        *prefix* is matched as-is; end it with ``/`` to test a directory.
        """
        ...

    def list_children(self, bucket: str, prefix: str) -> list[str]:
        """Return the immediate "subdirectory" names one level under *prefix*.

        Names exclude *prefix* and the trailing ``/`` and are in the order S3
        returns CommonPrefixes (by name + ``/``, so ``v=1.0`` precedes
        ``v=1``); empty segments and the ``$folder$`` placeholder are
        skipped.  *prefix* is matched as-is, so end it with ``/``.
        """
        ...

    def iter_keys(self, bucket: str, prefix: str) -> Iterator[str]:
        """Yield every object key that starts with *prefix*, recursively.

        *prefix* is matched as-is; end it with ``/`` to avoid matching
        sibling prefixes (``root/v=1`` also matches ``root/v=10``).
        """
        ...

    def read(self, bucket: str, key: str) -> bytes | None:
        """Return the body of ``bucket/key``, or ``None`` if it doesn't exist."""
        ...

    def write(self, bucket: str, key: str, body: bytes = b"") -> None:
        """Write *body* to ``bucket/key``, replacing any existing object."""
        ...

    def delete(self, bucket: str, key: str) -> None:
        """Delete ``bucket/key``; a missing key is not an error."""
        ...

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        """Delete every object under the directory *prefix* and return the count.

        *prefix* is treated as a directory: ``a/b`` deletes ``a/b/...`` but
        not ``a/bc``.

        Raises:
            ValueError: If *prefix* is empty, which would delete the bucket.
            Exception: If any object could not be deleted (`DeletePrefixError`
                from `S3BundleStore`).  Earlier objects may already be gone.
        """
        ...

    def presigned_url(self, bucket: str, key: str, *, expires_in: int = 3600) -> str:
        """Return a URL granting read access to ``bucket/key`` for *expires_in* seconds."""
        ...


class S3BundleStore:
    """`BundleStore` backed by S3 through `overture_core.cloud.aws.object`.

    Uses *client* if given, else creates one on first use and keeps it for
    the life of the store.  Each client has its own connection pool, so share
    one store across a unit of work (a walk, a cleanup, a batch check).  A
    copied or unpickled store opens its own client.
    """

    def __init__(self, *, client: Any = None) -> None:
        self._client = client
        self._lock = threading.Lock()

    def __getstate__(self) -> dict[str, Any]:
        # Locks and boto3 clients don't pickle.
        return {k: v for k, v in vars(self).items() if k not in ("_client", "_lock")}

    def __setstate__(self, state: dict[str, Any]) -> None:
        vars(self).update(state, _client=None, _lock=threading.Lock())

    @property
    def client(self) -> Any:
        """The boto3 S3 client, created on first access."""
        if self._client is None:
            with self._lock:
                if self._client is None:  # ty: ignore[redundant-condition-strict]  # double-checked locking
                    self._client = boto3.client("s3")
        return self._client

    def exists(self, bucket: str, key: str) -> bool:
        """Return whether an S3 object exists at exactly ``bucket/key``."""
        return s3_object.object_exists(bucket, key, client=self.client)

    def last_modified(self, bucket: str, key: str) -> datetime.datetime | None:
        """Return the S3 last-modified time of the object, or ``None`` if missing."""
        return s3_object.object_last_modified(bucket, key, client=self.client)

    def prefix_exists(self, bucket: str, prefix: str) -> bool:
        """Return whether any S3 key starts with *prefix*."""
        return s3_object.prefix_exists(bucket, prefix, client=self.client)

    def list_children(self, bucket: str, prefix: str) -> list[str]:
        """Return the names of the S3 common prefixes one level under *prefix*."""
        return s3_object.list_common_prefixes(bucket, prefix, client=self.client)

    def iter_keys(self, bucket: str, prefix: str) -> Iterator[str]:
        """Yield every S3 key that starts with *prefix*."""
        return s3_object.iter_keys(bucket, prefix, client=self.client)

    def read(self, bucket: str, key: str) -> bytes | None:
        """Download the object body, or return ``None`` if it doesn't exist."""
        return s3_object.get_object_bytes(bucket, key, client=self.client)

    def write(self, bucket: str, key: str, body: bytes = b"") -> None:
        """Upload *body* to ``bucket/key``, replacing any existing object."""
        s3_object.put_object(bucket, key, body, client=self.client)

    def delete(self, bucket: str, key: str) -> None:
        """Delete the S3 object at ``bucket/key``."""
        s3_object.delete_object(bucket, key, client=self.client)

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        """Delete every S3 object under the directory *prefix* and return the count.

        See `BundleStore.delete_prefix` for the failure cases.
        """
        return s3_object.delete_prefix(bucket, prefix, client=self.client)

    def presigned_url(self, bucket: str, key: str, *, expires_in: int = 3600) -> str:
        """Return a presigned S3 URL to the object, valid for *expires_in* seconds."""
        return s3_object.presigned_url(
            bucket, key, expires_in=expires_in, client=self.client
        )


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


class InMemoryBundleStore:
    """Dict-backed `BundleStore` for tests and offline tools.

    *clock* stamps each write (default: now, in UTC); `write` also takes
    ``last_modified=`` to seed one.  Stamps must be timezone-aware and are
    stored in UTC.  Listings are in S3's order.
    `presigned_url` returns an opaque ``memory://`` URL.  A copied or
    unpickled store starts from a snapshot of the objects.
    """

    def __init__(self, *, clock: Callable[[], datetime.datetime] | None = None) -> None:
        self._objects: dict[tuple[str, str], tuple[bytes, datetime.datetime]] = {}
        self._clock = clock or _utcnow
        self._lock = threading.Lock()

    def __getstate__(self) -> dict[str, Any]:
        with self._lock:
            state = {**vars(self), "_objects": dict(self._objects)}
        del state["_lock"]  # locks don't pickle
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        vars(self).update(state, _lock=threading.Lock())

    def _keys(self, bucket: str, prefix: str) -> list[str]:
        with self._lock:
            return sorted(
                k for b, k in self._objects if b == bucket and k.startswith(prefix)
            )

    def exists(self, bucket: str, key: str) -> bool:
        """Return whether an object is stored at exactly ``bucket/key``."""
        with self._lock:
            return (bucket, key) in self._objects

    def last_modified(self, bucket: str, key: str) -> datetime.datetime | None:
        """Return the object's UTC write stamp, or ``None`` if missing."""
        with self._lock:
            entry = self._objects.get((bucket, key))
        return entry[1] if entry else None

    def prefix_exists(self, bucket: str, prefix: str) -> bool:
        """Return whether any stored key starts with *prefix*."""
        return bool(self._keys(bucket, prefix))

    def list_children(self, bucket: str, prefix: str) -> list[str]:
        """Return the "subdirectory" names one level under *prefix*, in S3 order."""
        names: set[str] = set()
        for key in self._keys(bucket, prefix):
            name, sep, _ = key[len(prefix) :].partition("/")
            if sep and name and name != FOLDER_PLACEHOLDER:
                names.add(name)
        return sorted(names, key=lambda n: n + "/")

    def iter_keys(self, bucket: str, prefix: str) -> Iterator[str]:
        """Iterate over a sorted snapshot of the keys that start with *prefix*."""
        return iter(self._keys(bucket, prefix))

    def read(self, bucket: str, key: str) -> bytes | None:
        """Return the stored body, or ``None`` if it doesn't exist."""
        with self._lock:
            entry = self._objects.get((bucket, key))
        return entry[0] if entry else None

    def write(
        self,
        bucket: str,
        key: str,
        body: bytes = b"",
        *,
        last_modified: datetime.datetime | None = None,
    ) -> None:
        """Write *body* to ``bucket/key``, stamped *last_modified* or the clock.

        Raises ValueError if the stamp is naive.
        """
        stamp = last_modified if last_modified is not None else self._clock()
        if stamp.utcoffset() is None:
            raise ValueError(f"last_modified must be timezone-aware, got {stamp!r}")
        stamp = stamp.astimezone(datetime.timezone.utc)
        with self._lock:
            self._objects[(bucket, key)] = (bytes(body), stamp)

    def delete(self, bucket: str, key: str) -> None:
        """Remove the object; a missing key is not an error."""
        with self._lock:
            self._objects.pop((bucket, key), None)

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        """Remove every object under the directory *prefix* and return the count.

        Raises:
            ValueError: If *prefix* is empty.
        """
        prefix = prefix.strip("/")
        if not prefix:
            raise ValueError(
                f"Refusing to delete an empty prefix in bucket {bucket!r}: "
                "it would delete the whole bucket"
            )
        keys = self._keys(bucket, f"{prefix}/")
        with self._lock:
            for key in keys:
                self._objects.pop((bucket, key), None)
        return len(keys)

    def presigned_url(self, bucket: str, key: str, *, expires_in: int = 3600) -> str:
        """Return a placeholder ``memory://`` URL; it grants no access."""
        return f"memory://{bucket}/{quote(key)}?expires_in={expires_in}"


def _store_or_default(store: BundleStore | None) -> BundleStore:
    """Return *store*, or a fresh `S3BundleStore` for one operation.

    A per-operation store shares one boto3 client across a walk or check and
    picks up fresh credentials on the next operation.
    """
    return store if store is not None else S3BundleStore()

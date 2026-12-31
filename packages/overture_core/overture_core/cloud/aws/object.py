"""S3 object and prefix utilities built on boto3."""

import datetime
import json
import logging
import os
import random
import re
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import IO, TYPE_CHECKING, Any
from urllib.parse import quote
from uuid import uuid4

import boto3
import botocore.exceptions
import requests
import urllib3.exceptions
from boto3.s3.transfer import TransferConfig
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from overture_core.urls import mask_url_credentials

if TYPE_CHECKING:
    import pyarrow

# 256 MB parts and 10 concurrent threads gives good throughput for large-file
# copies without saturating a task's network allocation.
_MULTIPART_CHUNK_BYTES = 256 * 1024 * 1024
_DEFAULT_MAX_CONCURRENCY = 10
_RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504})
_MIDSTREAM_ERRORS = (
    urllib3.exceptions.ProtocolError,
    urllib3.exceptions.ReadTimeoutError,
    requests.exceptions.ChunkedEncodingError,
)

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)

logger = logging.getLogger(__name__)


def _s3(client: Any) -> Any:
    """Return *client*, or a new boto3 S3 client when it is ``None``.

    Each client opens its own connection pool, so callers making many
    requests should create one client and pass it to every helper call.
    """
    return client if client is not None else boto3.client("s3")


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    """Split an ``s3://bucket/key`` URI into ``(bucket, key)``.

    Raises:
        ValueError: If *s3_uri* isn't an ``s3://`` URI, or has no bucket.

    ``?`` and ``#`` are literal S3 key characters, not URI query or fragment
    separators. Split the URI by hand instead of using ``urlparse``.
    """
    scheme, separator, rest = s3_uri.partition("://")
    if separator != "://" or scheme.lower() != "s3":
        raise ValueError(f"Not an S3 URI: {s3_uri!r}")
    bucket, _, key = rest.partition("/")
    if not bucket:
        raise ValueError(f"Not an S3 URI: {s3_uri!r}")
    return bucket, key.lstrip("/")


def build_s3_uri(bucket: str, key: str) -> str:
    """Build an ``s3://bucket/key`` URI from a bucket and key."""
    key = key.lstrip("/")
    return f"s3://{bucket}/{key}" if key else f"s3://{bucket}"


def object_exists(bucket: str, key: str, *, client: Any = None) -> bool:
    """Return whether an object exists at ``bucket/key``.

    *client* is an optional boto3 S3 client to reuse; see `_s3`.
    """
    try:
        _s3(client).head_object(Bucket=bucket, Key=key)
        return True
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
            return False
        raise


def object_last_modified(
    bucket: str, key: str, *, client: Any = None
) -> datetime.datetime | None:
    """Return the ``LastModified`` timestamp of ``bucket/key``, or ``None`` if missing.

    Raises for any error other than a missing key.  *client* is an optional
    boto3 S3 client to reuse; see `_s3`.
    """
    try:
        response = _s3(client).head_object(Bucket=bucket, Key=key)
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
            return None
        raise
    last_modified = response.get("LastModified")
    return last_modified if isinstance(last_modified, datetime.datetime) else None


def prefix_exists(bucket: str, prefix: str, *, client: Any = None) -> bool:
    """Return whether at least one object exists under ``bucket/prefix``.

    Unlike :func:`object_exists` (an exact-key check via ``head_object``),
    this checks whether anything lives under a prefix — the S3 equivalent of
    "does this directory have contents".  *client* is an optional boto3 S3
    client to reuse; see `_s3`.
    """
    response = _s3(client).list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return bool(response.get("KeyCount", 0) > 0)


def bucket_writable(bucket: str, test_key: str | None = None) -> bool:
    """Return whether the caller's credentials can write to *bucket*.

    Probes by putting and then deleting an empty object at *test_key*.
    Returns ``False`` on any ``ClientError`` (e.g. ``AccessDenied``) rather
    than raising — this is a plain boolean check to branch on, not a
    validation function. Cleans up the test object if the put succeeded but
    something else failed before the delete.

    *test_key* defaults to a random per-call key under
    ``.overture_core_write_test/`` — a fixed key would let concurrent probes
    against the same bucket race on the same object (one call's delete
    removing another's still-in-flight test object). Pass an explicit
    *test_key* only if you need a deterministic path, e.g. in a test.
    """
    if test_key is None:
        test_key = f".overture_core_write_test/{uuid4().hex}"
    s3 = boto3.client("s3")
    put_succeeded = False
    deleted = False
    try:
        s3.put_object(Bucket=bucket, Key=test_key, Body=b"")
        put_succeeded = True
        s3.delete_object(Bucket=bucket, Key=test_key)
        deleted = True
        return True
    except botocore.exceptions.ClientError:
        return False
    finally:
        if put_succeeded and not deleted:
            try:
                s3.delete_object(Bucket=bucket, Key=test_key)
            except botocore.exceptions.ClientError:
                pass


def delete_object(bucket: str, key: str, *, client: Any = None) -> None:
    """Delete an object at ``bucket/key``.

    S3's ``DeleteObject`` is idempotent — it returns success whether or not
    the key existed, so this is a plain no-op-safe delete rather than a
    check-then-act (checking first with :func:`object_exists` would cost an
    extra round trip and a TOCTOU race for no benefit).  *client* is an
    optional boto3 S3 client to reuse; see `_s3`.
    """
    _s3(client).delete_object(Bucket=bucket, Key=key)


def write_marker(bucket: str, key: str, *, client: Any = None) -> None:
    """Write an empty marker object (e.g. a ``_SUCCESS`` file) to ``bucket/key``.

    *client* is an optional boto3 S3 client to reuse; see `_s3`.
    """
    _s3(client).put_object(Bucket=bucket, Key=key, Body=b"")


SUCCESS_FILE_NAME = "success"

# Directory placeholder object some S3 tools write; never a real child.
FOLDER_PLACEHOLDER = "$folder$"


def success_file_key(prefix: str) -> str:
    """Return the key of the ``success`` marker for a partition *prefix*.

    >>> success_file_key("feeds/x/ds=2024-01-01/")
    'feeds/x/ds=2024-01-01/success'
    >>> success_file_key("")
    'success'
    """
    prefix = (prefix or "").strip("/")
    return f"{prefix}/{SUCCESS_FILE_NAME}" if prefix else SUCCESS_FILE_NAME


def write_success_file(s3_uri: str) -> str:
    """Write an empty ``success`` marker under the prefix in *s3_uri*.

    Returns the ``s3://`` URI of the marker written.
    """
    bucket, prefix = parse_s3_uri(s3_uri)
    key = success_file_key(prefix)
    write_marker(bucket, key)
    uri = build_s3_uri(bucket, key)
    logging.info("Wrote success file %s", uri)
    return uri


def delete_success_file(s3_uri: str) -> bool:
    """Delete the ``success`` marker under the prefix in *s3_uri* if present.

    Returns whether a marker existed and was deleted. Checks first so the
    caller (and the logs) can tell a real delete from a no-op, which
    :func:`delete_object` alone can't distinguish.
    """
    bucket, prefix = parse_s3_uri(s3_uri)
    key = success_file_key(prefix)
    if not object_exists(bucket, key):
        logging.info(
            "No success file at %s; nothing to delete", build_s3_uri(bucket, key)
        )
        return False
    delete_object(bucket, key)
    logging.info("Deleted success file %s", build_s3_uri(bucket, key))
    return True


def success_file_exists(bucket: str, prefix: str) -> bool:
    """Return whether a ``success`` marker exists under ``bucket/prefix``."""
    return object_exists(bucket, success_file_key(prefix))


def validate_location(
    bucket: str,
    prefix: str,
    *,
    check_exists: bool = True,
    check_writable: bool = False,
    label: str = "location",
    context: str | None = None,
) -> None:
    """Validate that an S3 location exists and/or is writable, raising if not.

    Always confirms the bucket exists (``head_bucket``); optionally that at
    least one object lives under *prefix* and/or that the bucket accepts
    writes. Collapses every failure into a ``ValueError`` with a readable
    message so callers get one exception type to handle.

    Args:
        bucket: Bucket name.
        prefix: Prefix under *bucket* to validate.
        check_exists: Require at least one object under *prefix*.
        check_writable: Require the bucket to accept a write probe.
        label: Human-readable name for error messages (e.g. ``"source"``).
        context: Optional caller context (e.g. a dataset name). When set, it
            prefixes every error message as ``"<context>: <message>"``.

    Raises:
        ValueError: If the bucket is missing, the prefix is empty when
            *check_exists* is set, the bucket rejects writes when
            *check_writable* is set, or any other S3 error occurs.
    """
    uri = build_s3_uri(bucket, prefix)
    prefix_msg = f"{context}: " if context else ""
    try:
        boto3.client("s3").head_bucket(Bucket=bucket)
        exists = not check_exists or prefix_exists(bucket, prefix)
        writable = exists and (not check_writable or bucket_writable(bucket))
    except botocore.exceptions.ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchBucket", "404"):
            raise ValueError(
                f"{prefix_msg}{label} bucket does not exist: {bucket}"
            ) from exc
        raise ValueError(
            f"{prefix_msg}Failed to validate {label} {uri}: {exc}"
        ) from exc
    except Exception as exc:
        # Without a context, keep the original exception type for existing callers.
        if not context:
            raise
        raise ValueError(
            f"{prefix_msg}Failed to validate {label} {uri}: {exc}"
        ) from exc

    if not exists:
        raise ValueError(f"{prefix_msg}{label} path does not exist or is empty: {uri}")
    if not writable:
        raise ValueError(f"{prefix_msg}{label} bucket is not writable: {bucket}")
    logging.info("Validated %s %s", label, uri)


def console_url(
    s3_uri: str, *, is_object: bool = False, region: str | None = None
) -> str:
    """Return the AWS console URL for an ``s3://`` URI.

    Prefixes (default) open the bucket listing at that prefix; pass
    ``is_object=True`` for the object detail page. *region* defaults to
    :func:`overture_core.cloud.aws.core.get_region`.
    """
    from overture_core.cloud.aws.core import get_region

    bucket, key = parse_s3_uri(s3_uri.rstrip("/"))
    encoded = quote(key, safe="/")
    region = region or get_region()
    if is_object:
        return (
            f"https://{region}.console.aws.amazon.com/s3/object/{bucket}"
            f"?region={region}&prefix={encoded}"
        )
    # The bucket root is the empty prefix, not "/".
    prefix = f"{encoded}/" if encoded else ""
    return (
        f"https://{region}.console.aws.amazon.com/s3/buckets/{bucket}"
        f"?region={region}&prefix={prefix}"
    )


def read_parquet_prefix_table(
    s3_uri: str,
    columns: list[str] | None = None,
    *,
    suffix: str = ".parquet",
    client: Any = None,
) -> "pyarrow.Table | None":
    """Read every Parquet object under *s3_uri* into one Arrow table.

    Each file is pulled into memory, so this suits results that fit there.
    Requires ``pyarrow``, imported lazily so it stays an optional dependency
    of this package.

    Args:
        s3_uri: ``s3://`` prefix to read.
        columns: Columns to read. All when omitted.
        suffix: Only keys ending in this are read. Pass ``""`` for output
            without an extension, such as Athena ``UNLOAD``; zero-byte
            objects and directory markers are then skipped.
        client: boto3 S3 client to reuse.

    Returns:
        The concatenated table, or ``None`` when nothing matches.
    """
    import io

    import pyarrow
    import pyarrow.parquet as pq

    bucket, prefix = parse_s3_uri(s3_uri)
    prefix = prefix.strip("/")
    list_prefix = f"{prefix}/" if prefix else ""
    s3 = _s3(client)

    keys = [
        obj["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=list_prefix
        )
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(suffix)
        and (suffix or (obj["Size"] > 0 and not obj["Key"].endswith("/")))
    ]
    if not keys:
        return None

    tables = []
    for key in keys:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        tables.append(pq.read_table(io.BytesIO(body), columns=columns))
    return pyarrow.concat_tables(tables)


def read_parquet_prefix(
    s3_uri: str, columns: list[str] | None = None, *, client: Any = None
) -> list[dict[str, Any]] | None:
    """Read every ``.parquet`` object under *s3_uri* into a list of row dicts.

    Suited to small result sets (job outputs, manifests), not bulk data.
    Returns ``None`` when no parquet files exist under the prefix. See
    `read_parquet_prefix_table` for the Arrow table and its requirements.
    """
    table = read_parquet_prefix_table(s3_uri, columns, client=client)
    return None if table is None else table.to_pylist()


def get_object_bytes(bucket: str, key: str, *, client: Any = None) -> bytes | None:
    """Read an object's body as bytes, or ``None`` if ``bucket/key`` doesn't exist.

    Collapses the "does this exist" question into the return value instead
    of a try/except at every call site. Raises for any error other than a
    missing key.  *client* is an optional boto3 S3 client to reuse; see
    `_s3`.
    """
    try:
        response = _s3(client).get_object(Bucket=bucket, Key=key)
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
            return None
        raise
    return bytes(response["Body"].read())


def read_json_object(s3_uri: str, *, client: Any = None) -> object:
    """Read and parse the JSON object at an ``s3://bucket/key`` URI.

    Raises:
        ValueError: If *s3_uri* isn't an S3 URI.
        botocore.exceptions.ClientError: If the object cannot be read.
        json.JSONDecodeError: If the body is not JSON.
    """
    bucket, key = parse_s3_uri(s3_uri)
    body = _s3(client).get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body)


def read_text_object(s3_uri: str, *, client: Any = None) -> str | None:
    """Best-effort read of the UTF-8 text object at an ``s3://bucket/key`` URI.

    Returns ``None`` and logs a warning on any failure. Use `get_object_bytes`
    when a missing object must be told apart from other errors.
    """
    try:
        bucket, key = parse_s3_uri(s3_uri)
        body = _s3(client).get_object(Bucket=bucket, Key=key)["Body"].read()
        return bytes(body).decode()
    except Exception as exc:  # noqa: BLE001 - best-effort by contract
        logger.warning("Could not read %s: %s", s3_uri, exc)
        return None


def put_object(
    bucket: str,
    key: str,
    body: bytes,
    content_type: str | None = None,
    *,
    cache_control: str | None = None,
    client: Any = None,
) -> None:
    """Write *body* to ``bucket/key``, optionally setting *content_type*.

    Generalizes :func:`write_marker` (which always writes an empty body) to
    an arbitrary payload, the common case for writing a JSON or text
    artifact rather than a zero-byte marker file.  *cache_control* sets the
    object's ``Cache-Control`` header (e.g. ``"max-age=300"``), which S3
    and CloudFront return on reads.  *client* is an optional boto3 S3
    client to reuse; see `_s3`.
    """
    kwargs = {"Bucket": bucket, "Key": key, "Body": body}
    if content_type is not None:
        kwargs["ContentType"] = content_type
    if cache_control is not None:
        kwargs["CacheControl"] = cache_control
    _s3(client).put_object(**kwargs)


def upload_fileobj(
    bucket: str,
    key: str,
    fileobj: IO[bytes],
    *,
    content_type: str | None = None,
    cache_control: str | None = None,
    client: Any = None,
) -> None:
    """Stream *fileobj* into ``bucket/key`` using boto3's managed upload."""
    extra_args: dict[str, str] = {}
    if content_type is not None:
        extra_args["ContentType"] = content_type
    if cache_control is not None:
        extra_args["CacheControl"] = cache_control
    _s3(client).upload_fileobj(fileobj, bucket, key, ExtraArgs=extra_args or None)


def _build_retry_session(max_attempts: int) -> requests.Session:
    retry = Retry(
        total=max_attempts - 1,
        backoff_factor=1,
        status_forcelist=_RETRYABLE_HTTP_STATUSES,
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    if hasattr(retry, "backoff_jitter"):
        retry.backoff_jitter = 0.5
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def upload_from_url(
    url: str,
    bucket: str,
    key: str,
    *,
    auth: tuple[str, str] | None = None,
    content_type: str | None = None,
    cache_control: str | None = None,
    timeout: float | tuple[float, float] = (10.0, 120.0),
    max_attempts: int = 3,
    client: Any = None,
) -> None:
    """Stream an HTTP(S) response from *url* directly into ``bucket/key``.

    urllib3 retries transient HTTP statuses (429, 5xx) and connection errors
    with jittered backoff and ``Retry-After`` handling. Mid-stream body drops
    are retried in an outer loop. Permanent errors (such as 401, 403, 404, or
    SSL failures) fail immediately.
    """
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be at least 1, got {max_attempts}")
    s3 = _s3(client)
    with _build_retry_session(max_attempts) as session:
        for attempt in range(max_attempts):
            try:
                with session.get(
                    url, stream=True, auth=auth, timeout=timeout
                ) as response:
                    response.raise_for_status()
                    response.raw.decode_content = True
                    response.raw.enforce_content_length = True
                    upload_fileobj(
                        bucket,
                        key,
                        response.raw,
                        content_type=content_type,
                        cache_control=cache_control,
                        client=s3,
                    )
                return
            except _MIDSTREAM_ERRORS as exc:
                if attempt == max_attempts - 1:
                    raise
                delay = 2**attempt + random.uniform(0, 0.5)
                logger.warning(
                    "Streaming %s to s3://%s/%s failed mid-stream (attempt %d/%d): %s; retrying in %.1fs",
                    mask_url_credentials(url),
                    bucket,
                    key,
                    attempt + 1,
                    max_attempts,
                    mask_url_credentials(str(exc)),
                    delay,
                )
                time.sleep(delay)


def presigned_url(
    bucket: str, key: str, *, expires_in: int = 3600, client: Any = None
) -> str:
    """Return a presigned ``GetObject`` URL for ``bucket/key``.

    Signed locally with the caller's credentials and valid for *expires_in*
    seconds; S3 checks the object only when the URL is used.  *client* is an
    optional boto3 S3 client to reuse; see `_s3`.
    """
    return str(
        _s3(client).generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=expires_in,
        )
    )


class ConditionalWriteUnsupportedError(RuntimeError):
    """The installed boto3/botocore can't send S3 conditional-write headers."""


class ConditionalWriteConflictError(RuntimeError):
    """:func:`update_object` lost the write race on every attempt."""


_CONFLICT_CODES = ("PreconditionFailed", "412", "ConditionalRequestConflict", "409")


def _require_conditional_writes(s3: Any) -> None:
    # Feature-detect via the service model rather than comparing versions:
    # ``IfMatch`` on PutObject shipped in boto3/botocore 1.35.51, but
    # Glue 5.0 bundles 1.34.x and the package floor stays low for it.
    members = s3.meta.service_model.operation_model("PutObject").input_shape.members
    if "IfMatch" not in members:
        raise ConditionalWriteUnsupportedError(
            "S3 conditional writes need boto3/botocore >= 1.35.51: PutObject "
            "has no 'IfMatch' parameter. Upgrade boto3 to use this helper."
        )


def get_object_with_etag(bucket: str, key: str) -> tuple[bytes | None, str | None]:
    """Read an object's body and ETag, or ``(None, None)`` if it doesn't exist.

    Pass the returned ETag to :func:`put_object_if_unchanged` to write back
    only if the object hasn't changed since this read. Raises for any error
    other than a missing key.
    """
    try:
        response = boto3.client("s3").get_object(Bucket=bucket, Key=key)
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey"):
            return None, None
        raise
    return bytes(response["Body"].read()), str(response["ETag"])


def put_object_if_unchanged(
    bucket: str,
    key: str,
    body: bytes,
    etag: str | None,
    content_type: str | None = None,
) -> bool:
    """Write *body* to ``bucket/key`` only if the object is unchanged since *etag*.

    Uses ``IfMatch=etag``, or ``IfNoneMatch="*"`` (create only) when *etag* is
    ``None``. Returns ``False`` when S3 rejects the write with 412 or 409
    (a concurrent writer won), or with 404 on an ``IfMatch`` write (the object
    was deleted since the read); re-raises any other error.

    Raises:
        ConditionalWriteUnsupportedError: If boto3 is older than 1.35.51 and
            can't send S3 conditional-write headers.
    """
    s3 = boto3.client("s3")
    _require_conditional_writes(s3)
    kwargs = {"Bucket": bucket, "Key": key, "Body": body}
    if etag is None:
        kwargs["IfNoneMatch"] = "*"
    else:
        kwargs["IfMatch"] = etag
    if content_type is not None:
        kwargs["ContentType"] = content_type
    try:
        s3.put_object(**kwargs)
    except botocore.exceptions.ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code in _CONFLICT_CODES:
            return False
        # An IfMatch write to a key deleted since the read is a lost race too.
        if etag is not None and code in ("404", "NoSuchKey"):
            return False
        raise
    return True


def put_object_if_absent(
    bucket: str, key: str, body: bytes, content_type: str | None = None
) -> bool:
    """Create ``bucket/key`` only if it doesn't exist; ``False`` if it already does.

    Named form of ``put_object_if_unchanged(..., etag=None)``, useful for
    claim/lock-style markers where the first writer wins. Requires boto3 >= 1.35.51.
    """
    return put_object_if_unchanged(bucket, key, body, None, content_type)


def update_object(
    bucket: str,
    key: str,
    fn: Callable[[bytes | None], bytes],
    content_type: str | None = None,
    max_attempts: int = 10,
) -> bytes:
    """Atomically read-modify-write ``bucket/key`` and return the written bytes.

    Reads the object, applies ``fn(current_body_or_None)``, and writes the
    result conditionally, retrying with jittered backoff when a concurrent
    writer wins. *fn* may run more than once, so it must not have side
    effects.

    Requires boto3/botocore >= 1.35.51; on older versions this raises
    :class:`ConditionalWriteUnsupportedError`.

    Raises:
        ConditionalWriteConflictError: If every one of *max_attempts* lost the race.
        ConditionalWriteUnsupportedError: If boto3 is older than 1.35.51.
    """
    for attempt in range(max_attempts):
        body, etag = get_object_with_etag(bucket, key)
        updated = fn(body)
        if put_object_if_unchanged(bucket, key, updated, etag, content_type):
            return updated
        if attempt < max_attempts - 1:
            time.sleep(random.uniform(0, min(0.05 * 2**attempt, 2.0)))
    raise ConditionalWriteConflictError(
        f"Could not update s3://{bucket}/{key} after {max_attempts} attempts"
    )


@dataclass(frozen=True)
class CopyResult:
    """Outcome of a :func:`copy_prefix` call."""

    files_copied: int
    total_bytes: int


def copy_prefix(
    source_bucket: str,
    source_prefix: str,
    destination_bucket: str,
    destination_prefix: str,
    *,
    max_concurrency: int = _DEFAULT_MAX_CONCURRENCY,
    clear_destination: bool = False,
) -> CopyResult:
    """Copy every object under *source_prefix* to *destination_prefix*.

    Uses boto3's managed multipart copy so large objects transfer in
    parallel chunks. Prefixes are compared with their leading/trailing
    slashes stripped; directory-marker keys (ending in ``/``) are skipped.

    Args:
        source_bucket: Bucket to copy objects from.
        source_prefix: Prefix under *source_bucket* to copy.
        destination_bucket: Bucket to copy objects into.
        destination_prefix: Prefix under *destination_bucket* to copy into.
        max_concurrency: Concurrent copy threads per object.
        clear_destination: If true, delete everything under *destination_prefix* before
            copying, so files from an earlier run don't linger. Prefixes are
            treated as folders, so ``type=division`` leaves
            ``type=division_area`` alone.

    Returns:
        A :class:`CopyResult` with the number of files and bytes copied.

    Raises:
        ValueError: If *clear_destination* is true and the source and destination
            prefixes are the same or nested in one another, or if
            *destination_prefix* is empty.
        DeletePrefixError: If *clear_destination* is true and S3 failed to delete any
            destination object. Nothing is copied in that case.
    """
    s3 = boto3.client("s3")
    transfer_config = TransferConfig(
        multipart_threshold=_MULTIPART_CHUNK_BYTES,
        multipart_chunksize=_MULTIPART_CHUNK_BYTES,
        max_concurrency=max_concurrency,
    )

    if clear_destination:
        src = source_prefix.strip("/")
        dst = destination_prefix.strip("/")
        if source_bucket == destination_bucket and (
            not src
            or not dst
            or src == dst
            or src.startswith(f"{dst}/")
            or dst.startswith(f"{src}/")
        ):
            raise ValueError(
                f"Cannot clear s3://{destination_bucket}/{dst}/ from "
                f"s3://{source_bucket}/{src}/: the prefixes overlap"
            )
        delete_prefix(destination_bucket, dst, client=s3)

    source_prefix = source_prefix.strip("/")
    destination_prefix = destination_prefix.strip("/")

    files_copied = 0
    total_bytes = 0
    paginator = s3.get_paginator("list_objects_v2")
    list_prefix = f"{source_prefix}/" if source_prefix else ""
    for page in paginator.paginate(Bucket=source_bucket, Prefix=list_prefix):
        for obj in page.get("Contents", []):
            source_key = obj["Key"]
            if source_key.endswith("/"):
                continue

            relative_key = source_key[len(source_prefix) :].lstrip("/")
            dest_key = (
                f"{destination_prefix}/{relative_key}"
                if destination_prefix
                else relative_key
            )

            s3.copy(
                CopySource={"Bucket": source_bucket, "Key": source_key},
                Bucket=destination_bucket,
                Key=dest_key,
                Config=transfer_config,
            )
            files_copied += 1
            total_bytes += obj["Size"]

    return CopyResult(files_copied=files_copied, total_bytes=total_bytes)


class DeletePrefixError(RuntimeError):
    """S3 reported per-object failures while deleting a prefix.

    Attributes:
        deleted: Number of objects deleted, including those S3 did delete in
            the failing batch.
        errors: The ``Errors`` entries S3 returned for the failing batch.
    """

    def __init__(
        self, bucket: str, prefix: str, deleted: int, errors: list[dict[str, Any]]
    ) -> None:
        first = errors[0]
        super().__init__(
            f"Failed to delete {len(errors)} object(s) under s3://{bucket}/{prefix}/ "
            f"after deleting {deleted}; first failure: {first.get('Key')}: "
            f"{first.get('Code')} {first.get('Message')}"
        )
        self.deleted = deleted
        self.errors = errors


def delete_prefix(bucket: str, prefix: str, *, client: Any = None) -> int:
    """Delete every object under *prefix* in *bucket*.

    *prefix* is treated as a directory: ``a/b`` deletes ``a/b/...`` but not
    ``a/bc``.  Stops at the first batch in which S3 reports a failure.
    *client* is an optional boto3 S3 client to reuse; see `_s3`.

    Returns:
        The number of objects deleted.

    Raises:
        ValueError: If *prefix* is empty, which would delete the whole bucket.
        DeletePrefixError: If S3 failed to delete any object.
    """
    prefix = prefix.strip("/")
    if not prefix:
        raise ValueError(
            f"Refusing to delete an empty prefix in s3://{bucket}: "
            "it would delete the whole bucket"
        )
    s3 = _s3(client)

    deleted = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix}/"):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if not keys:
            continue
        response = s3.delete_objects(
            Bucket=bucket, Delete={"Objects": keys, "Quiet": True}
        )
        errors = response.get("Errors", [])
        deleted += len(keys) - len(errors)
        if errors:
            raise DeletePrefixError(bucket, prefix, deleted, errors)

    return deleted


def iter_keys(bucket: str, prefix: str, *, client: Any = None) -> Iterator[str]:
    """Yield every object key under *prefix* in *bucket*, recursively.

    *prefix* is passed to ``ListObjectsV2`` as-is, so include a trailing
    ``/`` to avoid matching sibling prefixes (``root/v=1`` also matches
    ``root/v=10``).  *client* is an optional boto3 S3 client to reuse; see
    `_s3`.
    """
    paginator = _s3(client).get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield str(obj["Key"])


def list_common_prefixes(bucket: str, prefix: str, *, client: Any = None) -> list[str]:
    """List immediate "subdirectory" names one level under *prefix*.

    Paginates ``ListObjectsV2`` with ``Delimiter="/"`` and returns each
    ``CommonPrefixes`` entry trimmed to just its segment name (no bucket, no
    *prefix*, no trailing slash), in the order S3 returns them (by name +
    ``/``). Skips the ``$folder$`` placeholder some tools write.

    Example: for ``prefix="root/"`` with ``root/version=1/`` and
    ``root/version=2/`` present, returns ``["version=1", "version=2"]``.

    *client* is an optional boto3 S3 client to reuse; see `_s3`.
    """
    s3 = _s3(client)
    names: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            name = cp["Prefix"][len(prefix) :].rstrip("/")
            if name and name != FOLDER_PLACEHOLDER:
                names.append(name)
    return names


def list_date_partitions(
    bucket: str,
    prefix: str,
    *,
    keys: str | Iterable[str] = ("ds",),
    client: Any = None,
) -> list[str]:
    """List the dates of ``<key>=YYYY-MM-DD`` partitions one level under *prefix*.

    *prefix* is treated as a directory: ``root``, ``root/`` and ``/root/`` all
    list ``root/...``, and ``""`` lists the bucket root.  A sub-prefix counts
    when its key is in *keys* (one key name, or several) and its value is a
    real calendar date written ``YYYY-MM-DD``; other names are ignored.
    Dates found under more than one key are returned once, newest first.

    Example: for ``prefix="root/"`` with ``root/ds=2024-01-01/``,
    ``root/version=2024-01-02/`` and ``root/latest/`` present,
    ``keys=("version", "ds")`` returns ``["2024-01-02", "2024-01-01"]``.

    *client* is an optional boto3 S3 client to reuse; see `_s3`.
    """
    wanted = {keys} if isinstance(keys, str) else set(keys)
    prefix = prefix.strip("/")
    prefix = f"{prefix}/" if prefix else ""
    dates: set[str] = set()
    for name in list_common_prefixes(bucket, prefix, client=client):
        key, sep, value = name.partition("=")
        if sep and key in wanted and _is_iso_date(value):
            dates.add(value)
    return sorted(dates, reverse=True)


def _is_iso_date(value: str) -> bool:
    if not _ISO_DATE.fullmatch(value):
        return False
    try:
        datetime.date.fromisoformat(value)
    except ValueError:
        return False
    return True


def upload_directory(
    directory_path: str,
    bucket: str,
    prefix: str = "",
    *,
    max_concurrency: int = _DEFAULT_MAX_CONCURRENCY,
) -> list[str]:
    """Upload a local directory tree to S3, preserving its relative layout.

    Uses boto3's managed multipart upload (the same TransferConfig pattern as
    :func:`copy_prefix`) so large local files transfer in parallel chunks.

    Args:
        directory_path: Local directory to upload.
        bucket: Destination bucket.
        prefix: S3 prefix (folder) to upload files under.
        max_concurrency: Concurrent upload threads per file.

    Returns:
        List of resulting ``s3://`` URLs, one per uploaded file.

    Raises:
        NotADirectoryError: If ``directory_path`` doesn't exist or isn't a directory.
    """
    if not os.path.isdir(directory_path):
        raise NotADirectoryError(f"Not a directory: {directory_path}")

    s3 = boto3.client("s3")
    transfer_config = TransferConfig(
        multipart_threshold=_MULTIPART_CHUNK_BYTES,
        multipart_chunksize=_MULTIPART_CHUNK_BYTES,
        max_concurrency=max_concurrency,
    )

    result: list[str] = []
    for root, _, files in os.walk(directory_path):
        for file in files:
            local_path = os.path.join(root, file)
            relative_path = os.path.relpath(local_path, directory_path)
            key = os.path.join(prefix, relative_path).replace("\\", "/").lstrip("/")
            s3.upload_file(local_path, bucket, key, Config=transfer_config)
            uri = build_s3_uri(bucket, key)
            logging.info("Uploaded %s to %s", local_path, uri)
            result.append(uri)
    return result

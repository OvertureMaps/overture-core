"""Tests for resolving which public release to use."""

from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from overture_core.stac import release as release_module
from overture_core.stac.release import (
    ResolvedRelease,
    ReleaseNotFoundError,
    StacCatalogError,
    StacUnavailableError,
    read_latest_release_field_from_stac,
    resolve_release,
)

BUCKET = "releases"


@pytest.fixture
def bucket(moto_s3):
    """A release bucket holding two releases and one unrelated prefix."""
    moto_s3.create_bucket(Bucket=BUCKET)
    for key in (
        "release/2026-10-21.0/theme=places/part-0.parquet",
        "release/2026-11-18.0/theme=places/part-0.parquet",
        "registry/part-0.parquet",
    ):
        moto_s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")
    return moto_s3


@pytest.fixture
def stac(monkeypatch):
    """Make the STAC read return a release name, or raise an error."""

    hrefs = []

    def _set(result):
        def _read(root_href):
            hrefs.append(root_href)
            if isinstance(result, Exception):
                raise result
            return result

        monkeypatch.setattr(
            release_module, "read_latest_release_field_from_stac", _read
        )
        return hrefs

    return _set


@pytest.fixture
def serve():
    """Serve one canned HTTP response per request and return the root URL."""
    servers = []

    def _serve(status=200, body=b"", content_length=None, delay=0):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                time.sleep(delay)
                self.send_response(status)
                length = len(body) if content_length is None else content_length
                self.send_header("Content-Length", str(length))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        return f"http://127.0.0.1:{server.server_port}"

    yield _serve
    for server in servers:
        server.shutdown()
        server.server_close()


class TestResolveResolvedRelease:
    def test_uses_the_stac_latest_release(self, bucket, stac):
        stac("2026-11-18.0")

        assert resolve_release(BUCKET, client=bucket) == ResolvedRelease(
            release="2026-11-18.0",
            source="stac",
            uri="s3://releases/release/2026-11-18.0",
        )

    def test_theme_uri_points_at_the_theme_folder(self, bucket, stac):
        stac("2026-11-18.0")

        result = resolve_release(BUCKET, theme="places", client=bucket)

        assert result.uri == "s3://releases/release/2026-11-18.0/theme=places"

    def test_pinned_release_wins_and_skips_stac(self, bucket, stac):
        stac(AssertionError("STAC must not be read"))

        result = resolve_release(BUCKET, pinned="2026-10-21.0", client=bucket)

        assert (result.release, result.source) == ("2026-10-21.0", "pinned")

    @pytest.mark.parametrize("pinned", [None, "", "latest", "LATEST"])
    def test_empty_or_latest_means_nothing_is_pinned(self, bucket, stac, pinned):
        stac("2026-11-18.0")

        result = resolve_release(BUCKET, pinned=pinned, client=bucket)

        assert result.source == "stac"

    def test_stac_outage_raises_unless_fallback_is_allowed(self, bucket, stac):
        stac(StacUnavailableError("down"))

        with pytest.raises(StacUnavailableError):
            resolve_release(BUCKET, client=bucket)

    def test_stac_outage_falls_back_to_newest_release_in_bucket(self, bucket, stac):
        stac(StacUnavailableError("down"))

        result = resolve_release(BUCKET, allow_bucket_fallback=True, client=bucket)

        assert (result.release, result.source) == ("2026-11-18.0", "bucket")

    def test_broken_catalog_never_falls_back(self, bucket, stac):
        stac(StacCatalogError("no latest"))

        with pytest.raises(StacCatalogError):
            resolve_release(BUCKET, allow_bucket_fallback=True, client=bucket)

    @pytest.mark.parametrize("pinned", ["2026-12-16.0", "2026-11-18", None])
    def test_release_missing_from_bucket_raises(self, bucket, stac, pinned):
        # Covers a pinned release, a prefix of a real release, and a STAC release
        # that has not reached this bucket.
        stac("2026-12-16.0")

        with pytest.raises(ReleaseNotFoundError, match="is not under"):
            resolve_release(BUCKET, pinned=pinned, client=bucket)

    @pytest.mark.parametrize("prefix", ["release/", ""])
    def test_fallback_ignores_folders_that_are_not_releases(self, bucket, stac, prefix):
        # "latest" and, at the bucket root, "release" and "registry" all sort
        # after a release name.
        for key in ("release/latest/x", "release/_tmp/x", "2026-12-16.0/x"):
            bucket.put_object(Bucket=BUCKET, Key=key, Body=b"x")
        stac(StacUnavailableError("down"))

        result = resolve_release(
            BUCKET, allow_bucket_fallback=True, prefix=prefix, client=bucket
        )

        assert result.release == ("2026-11-18.0" if prefix else "2026-12-16.0")

    @pytest.mark.parametrize("keys", [[], ["release/latest/x", "release/2026-11/x"]])
    def test_fallback_with_no_release_in_bucket_raises(self, moto_s3, stac, keys):
        moto_s3.create_bucket(Bucket=BUCKET)
        for key in keys:
            moto_s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")
        stac(StacUnavailableError("down"))

        with pytest.raises(ReleaseNotFoundError, match="No release found"):
            resolve_release(BUCKET, allow_bucket_fallback=True, client=moto_s3)

    @pytest.mark.parametrize(
        ("prefix", "key", "uri"),
        [
            (
                "/release",
                "release/2026-12-16.0/x",
                "s3://releases/release/2026-12-16.0",
            ),
            (
                "old/rel/",
                "old/rel/2026-12-16.0/x",
                "s3://releases/old/rel/2026-12-16.0",
            ),
            ("", "2026-12-16.0/x", "s3://releases/2026-12-16.0"),
        ],
        ids=["leading_slash", "nested", "bucket_root"],
    )
    def test_release_is_looked_up_under_the_prefix(
        self, bucket, stac, prefix, key, uri
    ):
        bucket.put_object(Bucket=BUCKET, Key=key, Body=b"x")
        stac("2026-12-16.0")

        result = resolve_release(BUCKET, prefix=prefix, client=bucket)

        assert result.uri == uri

    def test_reads_the_given_catalog_with_the_given_client(
        self, bucket, stac, monkeypatch
    ):
        hrefs = stac("2026-11-18.0")
        monkeypatch.setattr(
            "overture_core.cloud.aws.object.boto3.client",
            lambda *a, **k: pytest.fail("a new S3 client was created"),
        )

        resolve_release(BUCKET, root_href="https://stac.test", client=bucket)

        assert hrefs == ["https://stac.test"]


class TestReadLatestReleaseFieldFromStac:
    def test_returns_the_latest_field(self, serve):
        root = serve(body=json.dumps({"latest": "2026-11-18.0"}).encode())

        assert read_latest_release_field_from_stac(f"{root}/") == "2026-11-18.0"

    @pytest.mark.parametrize(
        "response",
        [
            {"status": 404},
            {"status": 503},
            {"body": b"<html>maintenance</html>"},
            {"body": b'{"latest"', "content_length": 500},
        ],
        ids=["not_found", "server_error", "not_json", "truncated_body"],
    )
    def test_unreadable_catalog_is_unavailable(self, serve, response):
        with pytest.raises(StacUnavailableError, match="Could not read"):
            read_latest_release_field_from_stac(serve(**response))

    def test_slow_catalog_times_out(self, serve):
        root = serve(body=b"{}", delay=2)

        with pytest.raises(StacUnavailableError):
            read_latest_release_field_from_stac(root, timeout=0.2)

    def test_refused_connection_is_unavailable(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]

        with pytest.raises(StacUnavailableError):
            read_latest_release_field_from_stac(f"http://127.0.0.1:{port}", timeout=5)

    @pytest.mark.parametrize(
        "catalog", [{}, {"latest": ""}, {"latest": None}, ["2026-11-18.0"]]
    )
    def test_catalog_without_latest_is_a_catalog_error(self, serve, catalog):
        with pytest.raises(StacCatalogError, match="No 'latest' release"):
            read_latest_release_field_from_stac(
                serve(body=json.dumps(catalog).encode())
            )

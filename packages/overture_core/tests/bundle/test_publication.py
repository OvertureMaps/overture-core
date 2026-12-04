"""Publication-completion record contract."""

import json
from typing import Any

import pytest

from overture_core.bundle.publication import (
    PUBLICATION_COMPLETE_FILENAME,
    publication_complete_record,
    validate_publication_complete,
)

URI = "s3://bucket/release_candidate/release=2026-11-18.0/run=new"
VERSION = "2026-11-18.0"


def test_record_bytes_match_what_publishers_write() -> None:
    # Published bundles already carry records written this way; changing the
    # shape or key order would break readers of those bundles.
    assert PUBLICATION_COMPLETE_FILENAME == "publication_complete.json"
    assert json.dumps(publication_complete_record(URI, VERSION)).encode() == (
        b'{"version": 1, "source_uri": "s3://bucket/release_candidate/'
        b'release=2026-11-18.0/run=new", "release_version": "2026-11-18.0"}'
    )


def test_validate_accepts_its_own_record() -> None:
    raw = json.dumps(publication_complete_record(URI, VERSION)).encode()
    validate_publication_complete(raw, URI, VERSION)


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"",
        b"[]",
        json.dumps({"version": 2, "source_uri": URI, "release_version": VERSION}),
        json.dumps(
            {"version": 1, "source_uri": "s3://other", "release_version": VERSION}
        ),
        json.dumps(
            {"version": 1, "source_uri": URI, "release_version": "2026-12-16.0"}
        ),
        json.dumps({"version": 1, "source_uri": URI}),
    ],
)
def test_validate_rejects_other_records(raw: str | bytes) -> None:
    with pytest.raises(ValueError, match="Invalid publication completion record"):
        validate_publication_complete(
            raw.encode() if isinstance(raw, str) else raw, URI, VERSION
        )


def test_validate_rejects_non_bytes_input() -> None:
    raw: Any = None
    with pytest.raises(ValueError, match="Invalid publication completion record"):
        validate_publication_complete(raw, URI, VERSION)

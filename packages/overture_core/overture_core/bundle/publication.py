"""Publication-completion record contract shared by writers and readers."""

import json
from typing import Any

PUBLICATION_COMPLETE_FILENAME = "publication_complete.json"
PUBLICATION_COMPLETE_VERSION = 1


def publication_complete_record(
    source_uri: str, release_version: str
) -> dict[str, Any]:
    """Build the record that marks a release publication as complete.

    Args:
        source_uri: URI of the bundle that was published.
        release_version: Release it was published as.

    Returns:
        The record, including the record format version.
    """
    return {
        "version": PUBLICATION_COMPLETE_VERSION,
        "source_uri": source_uri,
        "release_version": release_version,
    }


def validate_publication_complete(
    raw: bytes, source_uri: str, release_version: str
) -> None:
    """Check that a stored completion record matches the expected publication.

    Args:
        raw: JSON body of the stored record.
        source_uri: Expected source bundle URI.
        release_version: Expected release.

    Raises:
        ValueError: If *raw* is not valid JSON or differs from the expected record.
    """
    try:
        record = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("Invalid publication completion record") from exc
    if record != publication_complete_record(source_uri, release_version):
        raise ValueError("Invalid publication completion record")

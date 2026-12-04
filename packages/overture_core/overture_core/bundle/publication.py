"""Publication-completion record contract shared by writers and readers."""

import json
from typing import Any

PUBLICATION_COMPLETE_FILENAME = "publication_complete.json"
PUBLICATION_COMPLETE_VERSION = 1


def publication_complete_record(
    source_uri: str, release_version: str
) -> dict[str, Any]:
    return {
        "version": PUBLICATION_COMPLETE_VERSION,
        "source_uri": source_uri,
        "release_version": release_version,
    }


def validate_publication_complete(
    raw: bytes, source_uri: str, release_version: str
) -> None:
    try:
        record = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("Invalid publication completion record") from exc
    if record != publication_complete_record(source_uri, release_version):
        raise ValueError("Invalid publication completion record")

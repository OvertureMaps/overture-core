"""Select the bundles that still need processing."""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TypeVar

from overture_core.bundle.base import Bundle
from overture_core.bundle.store import BundleStore, S3BundleStore
from overture_core.cloud.aws.object import parse_s3_uri

T = TypeVar("T")


def pairs_needing_processing(
    pairs: Sequence[tuple[Bundle, T]],
    force: bool,
    store: BundleStore | None = None,
) -> list[tuple[Bundle, T]]:
    """Keep the pairs whose bundle has no successful run in its version.

    *force* keeps every pair. A bundle whose own run already succeeded is
    dropped as well, which `Bundle.needs_processing_batch` alone would keep.
    """
    if force or not pairs:
        return list(pairs)
    if store is None:
        store = S3BundleStore()
    need = {
        id(b) for b in Bundle.needs_processing_batch([b for b, _ in pairs], store=store)
    }
    candidates = [p for p in pairs if id(p[0]) in need]
    with ThreadPoolExecutor(max_workers=16) as pool:
        succeeded = list(
            pool.map(
                lambda p: store.exists(*parse_s3_uri(p[0].success_uri)), candidates
            )
        )
    return [p for p, done in zip(candidates, succeeded) if not done]

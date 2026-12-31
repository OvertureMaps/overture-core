"""Extract tiny real-data fixtures for Litmus scenarios, and refresh them.

``litmus fixture extract`` (or ``extract_fixture``) reads an exact, pinned,
read-only source for an area plus a buffer, adds the rows closure hooks say
the selection depends on, and writes a fixture directory: ``data/``, the
source bundle's ``metadata.json`` and ``success``, and a ``litmus.json``
recording where every row came from. ``litmus fixture refresh`` (or
``refresh_fixture``) extracts it again from that record, and ``--check``
only reports whether the data still matches.

Extraction is a deliberate step run with read-only credentials, never part of
a scenario run. It needs the ``extract`` extra (DuckDB, pyarrow, boto3 and
fsspec)::

    from overture_testkit.extract import ExtractRequest, extract_fixture

    request = ExtractRequest(
        source="s3://bucket/places/version=2026-12-05/run=20261206T003500/data/",
        area="-73.99,40.75,-73.98,40.76",
        license="CDLA-Permissive-2.0",
    )
    result = extract_fixture(request, "scenarios/merge/fixtures/places")
    print(result.summary())
"""

from overture_testkit.extract.engines import ENGINES, EngineName, EngineOptions
from overture_testkit.extract.extractor import (
    DEFAULT_MAX_ROWS,
    DEFAULT_MAX_SCAN_ROWS,
    ExtractedPart,
    ExtractRequest,
    ExtractResult,
    RefreshResult,
    extract_fixture,
    refresh_fixture,
)
from overture_testkit.extract.hooks import (
    BUILTIN_HOOKS,
    ENTRY_POINT_GROUP,
    ClosureHook,
    ClosureInput,
    ClosureRequest,
    resolve_hook,
)
from overture_testkit.extract.licenses import OPEN_LICENSES, is_open_license

__all__ = [
    "BUILTIN_HOOKS",
    "DEFAULT_MAX_ROWS",
    "DEFAULT_MAX_SCAN_ROWS",
    "ENGINES",
    "ENTRY_POINT_GROUP",
    "OPEN_LICENSES",
    "ClosureHook",
    "ClosureInput",
    "ClosureRequest",
    "EngineName",
    "EngineOptions",
    "ExtractRequest",
    "ExtractResult",
    "ExtractedPart",
    "RefreshResult",
    "extract_fixture",
    "is_open_license",
    "refresh_fixture",
    "resolve_hook",
]

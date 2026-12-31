"""Extract tiny real-data fixtures, and refresh or check them from ``litmus.json``.

``extract_fixture`` reads an exact, pinned source for an area, adds the rows
closure hooks ask for, and writes a fixture directory::

    <fixture>/
        litmus.json        # provenance: synthetic false, source, licence, request, ...
        metadata.json      # the source bundle's own, when it has one
        success            # the source bundle's completion marker, when it has one
        data/<dataset>/part-00000.parquet

``data/`` mirrors each dataset's path below the data root (see
``overture_testkit.extract.source``), one Parquet file per dataset, rows in a
deterministic order. ``litmus.json`` records the exact sources and their
object listings, the licence, the area and buffer, the engine and queries,
the tool and version, row counts, file hashes and the creation time, plus the
request itself, so ``refresh_fixture`` can extract the fixture again.

Limits keep fixtures tiny: ``max_scan_rows`` caps what the engine may return
before the geometry test, ``max_rows`` caps the fixture's rows, ``limit``
keeps only the first rows of the area in order, and ``max_bytes`` caps the
fixture directory. Exceeding a cap is an error, never a silent truncation.
"""

from __future__ import annotations

import datetime
import json
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from overture_testkit.errors import ExtractError, FixtureError, SourceChangedError
from overture_testkit.extract.area import (
    BBOX_FIELDS,
    ExtractArea,
    quote_identifier,
    quote_literal,
)
from overture_testkit.extract.engines import (
    AthenaEngine,
    Dataset,
    DuckDBEngine,
    Engine,
    EngineName,
    EngineOptions,
    is_engine_name,
)
from overture_testkit.extract.hooks import ClosureHook, ClosureInput, resolve_hooks
from overture_testkit.extract.licenses import check_license
from overture_testkit.extract.source import (
    Location,
    SourcePin,
    bundle_layout,
    require_pin,
)
from overture_testkit.extract.store import (
    LocalStore,
    ObjectStore,
    S3Store,
    aws_session,
    bucket_region,
    file_sha256,
    objects_digest,
    s3_client,
)
from overture_testkit.extract.tables import (
    check_order_columns,
    content_digest,
    describe_difference,
    kept_metadata,
    read_parquet,
    sort_table,
    write_parquet,
)
from overture_testkit.fixtures import (
    DEFAULT_MAX_SCENARIO_BYTES,
    PROVENANCE_FILE,
    directory_size,
)

if TYPE_CHECKING:
    import pyarrow as pa

DEFAULT_MAX_ROWS = 1000
"""Default cap on a fixture's rows, closure rows included."""

DEFAULT_MAX_SCAN_ROWS = 100_000
"""Default cap on the rows an engine returns for the area before the geometry test."""

EXTRACT_FORMAT = 1
"""Version of the ``extract`` section of ``litmus.json``."""

TOOL = "litmus fixture extract"
"""The ``tool`` recorded in ``litmus.json``."""

BUNDLE_FILES = ("metadata.json", "success")
"""Files copied from the source bundle's root, when present."""

DATA_DIR = "data"
DATA_FILE = "part-00000.parquet"
CLOSURE_BATCH = 500
"""Values per ``IN`` list in a closure query."""

_MANAGED = (DATA_DIR, *BUNDLE_FILES, PROVENANCE_FILE)

RefreshStatus = Literal["unchanged", "updated", "matches", "differs"]
"""Outcome of a refresh: ``unchanged`` or ``updated``; with ``check``,
``matches`` or ``differs``."""


@dataclass(frozen=True)
class ExtractRequest:
    """What to extract; recorded in ``litmus.json`` so a refresh can repeat it.

    Attributes:
        source: The pinned dataset or bundle data prefix: ``s3://...`` or a
            local path.
        area: A bbox ``min_lon,min_lat,max_lon,max_lat`` or a ``POLYGON`` /
            ``MULTIPOLYGON`` WKT.
        license: The data's SPDX licence.
        buffer_degrees: How far to grow the area, in degrees.
        bbox_column: The bbox struct column; ``bbox`` is detected.
        geometry_column: The WKB or WKT geometry column; ``geometry`` is
            detected.
        columns: Columns to keep from the source; ``None`` keeps all.
            Closure datasets keep all their columns.
        order_by: Columns that order rows; ``id`` when the source has one.
        limit: Keep only the first rows of the area, in order.
        max_rows: Cap on the fixture's rows, closure rows included.
        max_scan_rows: Cap on rows the engine returns before the geometry test.
        max_bytes: Cap on the fixture directory's size.
        closure: Closure hooks to run, by name.
        data_root: Directory ``data/`` mirrors, instead of the detected one.
        pin_object_versions: Pin S3 object versions instead of the path.
        accept_restricted_license: Acknowledge a licence outside the open
            allowlist; the fixture must stay out of public repositories.
        description: What the fixture is for.
        creator: Who made it.
    """

    source: str
    area: str
    license: str
    buffer_degrees: float = 0.0
    bbox_column: str | None = None
    geometry_column: str | None = None
    columns: tuple[str, ...] | None = None
    order_by: tuple[str, ...] | None = None
    limit: int | None = None
    max_rows: int = DEFAULT_MAX_ROWS
    max_scan_rows: int = DEFAULT_MAX_SCAN_ROWS
    max_bytes: int = DEFAULT_MAX_SCENARIO_BYTES
    closure: tuple[str, ...] = ()
    data_root: str | None = None
    pin_object_versions: bool = False
    accept_restricted_license: bool = False
    description: str | None = None
    creator: str | None = None

    def __post_init__(self) -> None:
        for name in ("max_rows", "max_scan_rows", "max_bytes"):
            if getattr(self, name) < 1:
                raise ExtractError(f"{name}: must be positive")
        if self.limit is not None and self.limit < 1:
            raise ExtractError("limit: must be positive")
        if self.columns is not None and not self.columns:
            raise ExtractError("columns: name at least one column, or leave it unset")

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        document: dict[str, object] = {}
        for item in fields(self):
            value = getattr(self, item.name)
            document[item.name] = list(value) if isinstance(value, tuple) else value
        return document

    @classmethod
    def from_dict(cls, document: object, origin: str) -> ExtractRequest:
        """Read a request recorded in ``litmus.json``.

        Args:
            document: The parsed ``request`` object.
            origin: Where it came from, for messages.

        Returns:
            The request.

        Raises:
            ExtractError: If a field is missing, unknown or of the wrong type.
        """
        if not isinstance(document, dict):
            raise ExtractError(f"{origin}: extract.request: must be an object")
        known = {item.name for item in fields(cls)}
        unknown = sorted(set(document) - known)
        if unknown:
            raise ExtractError(f"{origin}: extract.request: unknown fields {unknown}")
        values: dict[str, Any] = {}
        for item in fields(cls):
            if item.name not in document:
                continue
            values[item.name] = _request_value(item.name, document[item.name], origin)
        for name in ("source", "area", "license"):
            if name not in values:
                raise ExtractError(f"{origin}: extract.request.{name}: is required")
        return cls(**values)


_TEXT = {
    "source",
    "area",
    "license",
    "bbox_column",
    "geometry_column",
    "data_root",
    "description",
    "creator",
}
_LISTS = {"columns", "order_by", "closure"}
_INTEGERS = {"limit", "max_rows", "max_scan_rows", "max_bytes"}
_FLAGS = {"pin_object_versions", "accept_restricted_license"}


def _request_value(name: str, value: object, origin: str) -> object:
    where = f"{origin}: extract.request.{name}"
    if value is None and name not in ("source", "area", "license", "closure"):
        return None
    if name in _TEXT and isinstance(value, str):
        return value
    if (
        name in _LISTS
        and isinstance(value, list)
        and all(isinstance(v, str) for v in value)
    ):
        return tuple(str(v) for v in value)
    if name in _INTEGERS and isinstance(value, int) and not isinstance(value, bool):
        return value
    if name in _FLAGS and isinstance(value, bool):
        return value
    if (
        name == "buffer_degrees"
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
    ):
        return float(value)
    raise ExtractError(f"{where}: has the wrong type ({value!r})")


@dataclass(frozen=True)
class ExtractedPart:
    """One dataset written to a fixture.

    Attributes:
        dataset: The dataset's path below the data root.
        uri: The dataset's URI.
        role: ``area`` for the source, ``closure`` for datasets hooks added.
        file: The Parquet file, relative to the fixture.
        rows: Rows written.
    """

    dataset: str
    uri: str
    role: Literal["area", "closure"]
    file: str
    rows: int


@dataclass(frozen=True)
class ExtractResult:
    """A written fixture.

    Attributes:
        root: The fixture directory.
        parts: The datasets written.
        rows: Rows written in total.
        bytes: Size of the fixture directory.
        restricted_license: Whether the licence is outside the open allowlist.
        provenance: The ``litmus.json`` document.
    """

    root: Path
    parts: tuple[ExtractedPart, ...]
    rows: int
    bytes: int
    restricted_license: bool
    provenance: dict[str, object] = field(repr=False)

    def summary(self) -> str:
        """A short human-readable report."""
        lines = [
            f"extracted {self.rows} rows into {self.root} ({self.bytes / 1024:.1f} KiB)"
        ]
        lines += [f"  {p.role:7} {p.rows:6} rows  {p.file}" for p in self.parts]
        if self.restricted_license:
            lines.append(
                "  WARNING: the licence is outside the open allowlist; keep this "
                "fixture out of public repositories"
            )
        return "\n".join(lines)


@dataclass(frozen=True)
class RefreshResult:
    """Outcome of re-extracting a fixture.

    Attributes:
        root: The fixture directory.
        status: ``unchanged`` or ``updated``; with ``check``, ``matches`` or
            ``differs``.
        differences: One line per part or bundle file that changed.
    """

    root: Path
    status: RefreshStatus
    differences: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        """Whether a check found the fixture's data unchanged."""
        return self.status != "differs"

    def summary(self) -> str:
        """A short human-readable report."""
        heading = {
            "unchanged": "re-extracted the same data; nothing written",
            "updated": "re-extracted and rewrote the fixture",
            "matches": "the fixture's data matches a fresh extraction",
            "differs": "the fixture's data differs from a fresh extraction",
        }[self.status]
        return "\n".join(
            [f"{self.root}: {heading}", *(f"  {d}" for d in self.differences)]
        )


@dataclass
class _Part:
    dataset: Dataset
    relative: str
    role: Literal["area", "closure"]
    fetch: list[str]
    table: pa.Table | None
    queries: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    requested: dict[str, set[object]] = field(default_factory=dict)

    @property
    def file(self) -> str:
        return "/".join(p for p in (DATA_DIR, self.relative, DATA_FILE) if p)


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def tool_version() -> str:
    """The installed overture-testkit version, or ``unknown``."""
    try:
        return version("overture-testkit")
    except PackageNotFoundError:  # pragma: no cover - always installed in practice
        return "unknown"


def _is_bbox_type(data_type: pa.DataType) -> bool:
    import pyarrow as pa

    if not pa.types.is_struct(data_type):
        return False
    names = {data_type.field(i).name for i in range(data_type.num_fields)}
    return set(BBOX_FIELDS) <= names


def _is_geometry_type(data_type: pa.DataType) -> bool:
    import pyarrow as pa

    return bool(
        pa.types.is_binary(data_type)
        or pa.types.is_large_binary(data_type)
        or pa.types.is_string(data_type)
        or pa.types.is_large_string(data_type)
    )


def _spatial_columns(
    request: ExtractRequest, schema: pa.Schema
) -> tuple[str | None, str | None]:
    names = schema.names
    bbox = request.bbox_column
    if bbox is None:
        bbox = (
            "bbox"
            if "bbox" in names and _is_bbox_type(schema.field("bbox").type)
            else None
        )
    elif bbox not in names or not _is_bbox_type(schema.field(bbox).type):
        raise ExtractError(
            f"bbox_column: {bbox!r} must be a struct column with {', '.join(BBOX_FIELDS)}"
        )
    geometry = request.geometry_column
    if geometry is None:
        geometry = (
            "geometry"
            if "geometry" in names and _is_geometry_type(schema.field("geometry").type)
            else None
        )
    elif geometry not in names or not _is_geometry_type(schema.field(geometry).type):
        raise ExtractError(
            f"geometry_column: {geometry!r} must be a WKB (binary) or WKT (string) column"
        )
    if bbox is None and geometry is None:
        raise ExtractError(
            "the source has no bbox struct or geometry column to test against the "
            "area; name them with --bbox-column or --geometry-column"
        )
    return bbox, geometry


def _check_columns(names: Sequence[str], schema: pa.Schema, what: str) -> None:
    missing = [name for name in names if name not in schema.names]
    if missing:
        raise ExtractError(f"{what}: {missing} not in the source ({schema.names})")


class _Extraction:
    """One extraction run: the source, engine and parts being built."""

    def __init__(
        self,
        request: ExtractRequest,
        options: EngineOptions,
        pinned: Mapping[str, Sequence[tuple[str, str]]],
    ) -> None:
        self.request = request
        self.options = options
        self.pinned = pinned
        self.restricted = check_license(
            request.license, acknowledged=request.accept_restricted_license
        )
        self.area = ExtractArea.parse(request.area, request.buffer_degrees)
        self.location = Location.parse(request.source)
        self.pin: SourcePin = require_pin(
            self.location, object_versions=request.pin_object_versions
        )
        self.hooks: list[ClosureHook] = resolve_hooks(request.closure)
        self.engine_name: EngineName = options.engine or "duckdb"
        self.store, self.engine = _open_engine(self.location, options, self.engine_name)
        self.parts: dict[str, _Part] = {}
        self.data_root: Location = self.location
        self.bundle: Location | None = None
        self.bbox: str | None = None
        self.geometry: str | None = None
        self.order_by: list[str] = []
        self.selected: list[str] = []

    def close(self) -> None:
        self.engine.close()

    def load(self, location: Location) -> Dataset:
        pinned = self.pinned.get(location.uri)
        if pinned is not None:
            objects = []
            for path, version_id in pinned:
                target = location.child(path)
                obj = self.store.head(target, version_id)
                if obj is None:
                    raise SourceChangedError(
                        f"{target.uri} version {version_id} no longer exists"
                    )
                objects.append(obj)
        else:
            objects = self.store.list_dataset(
                location, versions=self.pin.kind == "object-versions"
            )
        if not objects:
            raise ExtractError(f"{location.uri} has no Parquet files")
        return Dataset(location, tuple(objects), self.store.parquet_schema(objects[0]))

    def run(self) -> None:
        request = self.request
        primary = self.load(self.location)
        default_root, self.bundle = bundle_layout(
            self.location, self.pin, is_file=primary.is_file
        )
        self.data_root = default_root
        if request.data_root:
            self.data_root = Location.parse(request.data_root)
            if self.data_root != default_root:
                self.bundle = None
        directory = (
            primary.location.prefix(len(primary.location.segments) - 1)
            if primary.is_file
            else primary.location
        )
        relative = directory.relative_to(self.data_root)
        if relative is None:
            raise ExtractError(
                f"data_root {self.data_root.uri!r} does not hold the source {self.location.uri!r}"
            )
        schema = primary.schema
        bbox, geometry = _spatial_columns(request, schema)
        if request.columns:
            _check_columns(request.columns, schema, "columns")
        order_by = (
            list(request.order_by)
            if request.order_by is not None
            else (["id"] if "id" in schema.names else [])
        )
        check_order_columns(schema, order_by)
        self.bbox, self.geometry, self.order_by = bbox, geometry, order_by
        keep = set(request.columns or schema.names)
        self.selected = [name for name in schema.names if name in keep]
        needed = keep | {c for c in (bbox, geometry) if c} | set(order_by)
        needed |= {c for hook in self.hooks for c in hook.required_columns}
        fetch = [name for name in schema.names if name in needed]

        where = self.area.bbox_predicate(bbox) if bbox else None
        rows, query = self.engine.select(
            primary, fetch, where, request.max_scan_rows + 1
        )
        if rows.num_rows > request.max_scan_rows:
            raise ExtractError(
                f"the area matched more than {request.max_scan_rows} rows before the "
                "geometry test: shrink the area, or raise --max-scan-rows"
                + (
                    ""
                    if bbox
                    else " (without a bbox column the whole source is scanned)"
                )
            )
        rows = self.area.filter(
            rows, geometry_column=geometry, has_bbox=bbox is not None
        )
        rows = sort_table(rows, order_by)
        if request.limit is not None:
            rows = rows.slice(0, request.limit)
        part = _Part(primary, relative, "area", fetch, rows, queries=[query])
        self.parts[primary.location.uri] = part
        self._check_rows()
        self._closure(part, rows)

    def _check_rows(self) -> None:
        total = sum(
            part.table.num_rows
            for part in self.parts.values()
            if part.table is not None
        )
        if total > self.request.max_rows:
            raise ExtractError(
                f"the fixture would hold {total} rows, above --max-rows "
                f"{self.request.max_rows}: shrink the area, keep the first rows with "
                "--limit, or raise --max-rows"
            )

    def _closure(self, first: _Part, rows: pa.Table) -> None:
        pending: list[tuple[_Part, pa.Table]] = [(first, rows)]
        while pending:
            part, new_rows = pending.pop(0)
            if new_rows.num_rows == 0:
                continue
            for hook in self.hooks:
                closure_input = ClosureInput(
                    part.relative, part.dataset.location.uri, new_rows
                )
                for request in hook(closure_input):
                    added = self._add(
                        hook,
                        request.dataset,
                        request.column,
                        request.values,
                        request.reason,
                    )
                    if added is not None:
                        pending.append(added)

    def _target(self, relative: str) -> _Part:
        location = self.data_root.child(relative)
        part = self.parts.get(location.uri)
        if part is None:
            dataset = self.load(location)
            part = _Part(dataset, relative, "closure", list(dataset.schema.names), None)
            self.parts[location.uri] = part
        return part

    def _add(
        self,
        hook: ClosureHook,
        relative: str,
        column: str,
        values: Sequence[object],
        reason: str,
    ) -> tuple[_Part, pa.Table] | None:
        import pyarrow as pa

        if not values:
            return None
        for value in values:
            quote_literal(value)
        part = self._target(relative)
        if column not in part.fetch:
            raise ExtractError(
                f"closure hook {hook.name!r} matches on {column!r}, which "
                f"{part.dataset.location.uri} does not have"
            )
        if column not in part.requested:
            present = (
                part.table.column(column).to_pylist() if part.table is not None else []
            )
            part.requested[column] = set(present)
        requested = part.requested[column]
        wanted = [value for value in dict.fromkeys(values) if value not in requested]
        if not wanted:
            return None
        requested.update(wanted)
        found: list[pa.Table] = []
        for start in range(0, len(wanted), CLOSURE_BATCH):
            batch = wanted[start : start + CLOSURE_BATCH]
            where = f"{quote_identifier(column)} IN ({', '.join(quote_literal(v) for v in batch)})"
            rows, query = self.engine.select(
                part.dataset, part.fetch, where, self.request.max_rows + 1
            )
            found.append(rows)
            part.queries.append(
                query.replace(
                    where, f"{quote_identifier(column)} IN (<{len(batch)} values>)"
                )
            )
        new_rows = pa.concat_tables(found, promote_options="default")
        note = f"{hook.name}: {reason}" if reason else hook.name
        if note not in part.reasons:
            part.reasons.append(note)
        if part.table is None:
            part.table = new_rows
        else:
            if "id" in part.fetch and part.table.num_rows:
                present = set(part.table.column("id").to_pylist())
                mask = [
                    value not in present for value in new_rows.column("id").to_pylist()
                ]
                new_rows = new_rows.filter(pa.array(mask, type=pa.bool_()))
            part.table = pa.concat_tables(
                [part.table, new_rows], promote_options="default"
            )
        if new_rows.num_rows == 0:
            return None
        self._check_rows()
        return part, new_rows

    def write(self, destination: Path) -> tuple[dict[str, object], list[ExtractedPart]]:
        records: list[dict[str, object]] = []
        written: list[ExtractedPart] = []
        for part in self.parts.values():
            table = part.table
            if table is None:  # pragma: no cover - every part is queried once added
                continue
            if part.role == "area":
                table = sort_table(table.select(self.selected), self.order_by)
                columns = self.selected
            else:
                order = ["id"] if "id" in table.column_names else []
                check_order_columns(table.schema, order)
                table = sort_table(table, order)
                columns = table.column_names
            write_parquet(
                table,
                destination / part.file,
                kept_metadata(part.dataset.schema, columns),
            )
            stored = read_parquet(destination / part.file)
            objects: dict[str, object] = {
                "count": len(part.dataset.objects),
                "bytes": sum(obj.size for obj in part.dataset.objects),
                "sha256": objects_digest(part.dataset.objects, part.dataset.location),
            }
            if self.pin.kind == "object-versions":
                objects["versions"] = [
                    {
                        "path": obj.to_dict(part.dataset.location)["path"],
                        "version_id": obj.version_id,
                    }
                    for obj in part.dataset.objects
                ]
            records.append(
                {
                    "dataset": part.relative,
                    "uri": part.dataset.location.uri,
                    "role": part.role,
                    "file": part.file,
                    "rows": table.num_rows,
                    "content_sha256": content_digest(stored),
                    "objects": objects,
                    "queries": part.queries,
                    "reasons": part.reasons,
                }
            )
            written.append(
                ExtractedPart(
                    part.relative,
                    part.dataset.location.uri,
                    part.role,
                    part.file,
                    table.num_rows,
                )
            )
        bundle_files: list[str] = []
        if self.bundle is not None:
            for name in BUNDLE_FILES:
                content = self.store.read_bytes(self.bundle.child(name))
                if content is not None:
                    (destination / name).write_bytes(content)
                    bundle_files.append(name)
        files = [
            {
                "path": path.relative_to(destination).as_posix(),
                "bytes": path.stat().st_size,
                "sha256": file_sha256(path),
            }
            for path in sorted(destination.rglob("*"))
            if path.is_file() and path.name != PROVENANCE_FILE
        ]
        request = self.request
        document: dict[str, object] = {
            "synthetic": False,
            "source": self.location.uri,
            "license": request.license,
            "tool": TOOL,
            "tool_version": tool_version(),
        }
        if request.creator:
            document["creator"] = request.creator
        if request.description:
            document["description"] = request.description
        document["created"] = _now()
        document["license_restricted"] = self.restricted
        document["extract"] = {
            "format": EXTRACT_FORMAT,
            "request": replace(
                request,
                source=self.location.uri,
                data_root=self.data_root.uri if request.data_root else None,
            ).to_dict(),
            "pin": self.pin.to_dict(),
            "data_root": self.data_root.uri,
            "bundle_root": self.bundle.uri if self.bundle else None,
            "bundle_files": bundle_files,
            "area": {
                "area": self.area.area,
                "buffer_degrees": self.area.buffer_degrees,
                "effective_wkt": self.area.wkt,
                "envelope": list(self.area.envelope),
            },
            "columns": {
                "bbox": self.bbox,
                "geometry": self.geometry,
                "selected": self.selected,
                "order_by": self.order_by,
            },
            "closure": list(request.closure),
            "engine": self.engine.describe(),
            "parts": records,
            "rows": sum(part.rows for part in written),
            "files": files,
        }
        return document, written


def _open_engine(
    location: Location, options: EngineOptions, name: EngineName
) -> tuple[ObjectStore, Engine]:
    if location.scheme == "file":
        if name == "athena":
            raise ExtractError(
                "the athena engine reads S3 sources through Glue tables; use the "
                "duckdb engine for local files"
            )
        store = LocalStore()
        return store, DuckDBEngine(store)
    if options.anonymous and options.profile:
        raise ExtractError("--anonymous and --profile exclude each other")
    if name == "athena" and options.anonymous:
        raise ExtractError("the athena engine needs credentials; drop --anonymous")
    session = aws_session(options.profile, factory=options.session_factory)
    region = options.region or getattr(session, "region_name", None)
    if region is None and options.endpoint_url is None:
        probe = s3_client(
            session, anonymous=options.anonymous, region=None, endpoint_url=None
        )
        region = bucket_region(probe, location.bucket)
    client = s3_client(
        session,
        anonymous=options.anonymous,
        region=region,
        endpoint_url=options.endpoint_url,
    )
    store = S3Store(client)
    if name == "athena":
        return store, AthenaEngine(
            session,
            region=region,
            workgroup=options.athena_workgroup,
            output=options.athena_output,
            tables=options.athena_tables,
            timeout=options.athena_timeout,
        )
    details: dict[str, object] = {
        "auth": "anonymous" if options.anonymous else "credentials",
        "region": region,
    }
    if options.endpoint_url:
        details["endpoint_url"] = options.endpoint_url
    return store, DuckDBEngine(store, details)


def _extract_into(
    request: ExtractRequest,
    options: EngineOptions,
    destination: Path,
    pinned: Mapping[str, Sequence[tuple[str, str]]],
) -> tuple[dict[str, object], list[ExtractedPart], bool]:
    extraction = _Extraction(request, options, pinned)
    try:
        extraction.run()
        document, written = extraction.write(destination)
    finally:
        extraction.close()
    _write_provenance(destination, document)
    _check_fixture_size(destination, request.max_bytes)
    return document, written, extraction.restricted


def _write_provenance(destination: Path, document: Mapping[str, object]) -> None:
    (destination / PROVENANCE_FILE).write_text(
        json.dumps(document, indent=2) + "\n", encoding="utf-8"
    )


def _check_fixture_size(directory: Path, max_bytes: int) -> int:
    total, largest = directory_size(directory)
    if total > max_bytes:
        listing = ", ".join(
            f"{path.relative_to(directory).as_posix()} ({size} bytes)"
            for size, path in largest
        )
        raise FixtureError(
            f"the fixture would be {total} bytes, above the {max_bytes}-byte limit "
            f"(largest files: {listing}): shrink the area or the columns, or raise "
            "--max-bytes"
        )
    return total


def _install(source: Path, target: Path) -> None:
    target.mkdir(parents=True, exist_ok=True)
    for name in _MANAGED:
        path = target / name
        if path.is_dir():
            shutil.rmtree(path)
        elif path.exists():
            path.unlink()
    for entry in sorted(source.iterdir()):
        entry.replace(target / entry.name)


def _scratch_dir(beside: Path, prefix: str) -> Path:
    beside.parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=beside.parent))


def extract_fixture(
    request: ExtractRequest,
    output: Path | str,
    options: EngineOptions | None = None,
    *,
    force: bool = False,
) -> ExtractResult:
    """Extract a fixture from a pinned source.

    The fixture is built in a scratch directory beside ``output`` and moved
    into place only when it is complete and within its limits.

    Args:
        request: What to extract.
        output: The fixture directory to create.
        options: How to reach the source.
        force: Replace an existing fixture (a directory with ``litmus.json``).

    Returns:
        The written fixture.

    Raises:
        ExtractError: For an invalid request or output directory, or a
            selection over a row limit.
        FixtureError: If the fixture is over ``max_bytes``.
        EngineError: If the source cannot be read.
    """
    output = Path(output)
    if output.exists():
        if not output.is_dir():
            raise ExtractError(f"output {output} exists and is not a directory")
        if any(output.iterdir()):
            if not force:
                raise ExtractError(
                    f"output {output} is not empty; pass --force to replace an existing fixture"
                )
            if not (output / PROVENANCE_FILE).is_file():
                raise ExtractError(
                    f"output {output} has no {PROVENANCE_FILE}; --force only replaces "
                    "an existing fixture"
                )
    scratch = _scratch_dir(output, ".litmus-extract-")
    try:
        document, written, restricted = _extract_into(
            request, options or EngineOptions(), scratch, {}
        )
        size = directory_size(scratch)[0]
        _install(scratch, output)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return ExtractResult(
        root=output,
        parts=tuple(written),
        rows=sum(part.rows for part in written),
        bytes=size,
        restricted_license=restricted,
        provenance=document,
    )


def _object_dict(value: object, where: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ExtractError(f"{where}: must be an object")
    return {str(k): v for k, v in value.items()}


def _text(document: Mapping[str, object], name: str, where: str) -> str:
    value = document.get(name)
    if not isinstance(value, str):
        raise ExtractError(f"{where}.{name}: must be a string")
    return value


def read_extract_provenance(root: Path) -> tuple[dict[str, object], dict[str, object]]:
    """Read an extracted fixture's ``litmus.json``.

    Args:
        root: The fixture directory.

    Returns:
        The whole document and its ``extract`` section.

    Raises:
        ExtractError: If the file is missing or unreadable, the fixture is
            synthetic, or the ``extract`` section is missing or newer than
            this testkit.
    """
    path = root / PROVENANCE_FILE
    try:
        parsed: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ExtractError(f"{path}: cannot read JSON: {exc}") from exc
    document = _object_dict(parsed, str(path))
    if document.get("synthetic") is not False or "extract" not in document:
        raise ExtractError(
            f"{path}: not an extracted fixture (needs synthetic: false and an extract "
            "section written by litmus fixture extract)"
        )
    extract = _object_dict(document["extract"], f"{path}: extract")
    if extract.get("format") != EXTRACT_FORMAT:
        raise ExtractError(
            f"{path}: extract.format {extract.get('format')!r} is not supported "
            f"(this testkit reads format {EXTRACT_FORMAT})"
        )
    return document, extract


def _recorded_parts(
    extract: Mapping[str, object], origin: str
) -> list[dict[str, object]]:
    parts = extract.get("parts")
    if not isinstance(parts, list):
        raise ExtractError(f"{origin}: extract.parts: must be a list")
    records = [_object_dict(part, f"{origin}: extract.parts[]") for part in parts]
    for record in records:
        for name in ("dataset", "uri", "file"):
            _text(record, name, f"{origin}: extract.parts[]")
    return records


def _recorded_versions(
    parts: Sequence[Mapping[str, object]], origin: str
) -> dict[str, list[tuple[str, str]]]:
    pinned: dict[str, list[tuple[str, str]]] = {}
    for part in parts:
        objects = part.get("objects")
        if not isinstance(objects, dict) or "versions" not in objects:
            continue
        versions = objects["versions"]
        if not isinstance(versions, list):
            raise ExtractError(
                f"{origin}: extract.parts[].objects.versions: must be a list"
            )
        entries: list[tuple[str, str]] = []
        for entry in versions:
            record = _object_dict(
                entry, f"{origin}: extract.parts[].objects.versions[]"
            )
            entries.append(
                (
                    _text(record, "path", f"{origin}: versions[]"),
                    _text(record, "version_id", f"{origin}: versions[]"),
                )
            )
        pinned[str(part["uri"])] = entries
    return pinned


def _listing_digests(parts: Sequence[Mapping[str, object]]) -> dict[str, object]:
    digests: dict[str, object] = {}
    for part in parts:
        objects = part.get("objects")
        if isinstance(objects, dict):
            digests[str(part["uri"])] = objects.get("sha256")
    return digests


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _refresh_options(options: EngineOptions, recorded: object) -> EngineOptions:
    engine = recorded if isinstance(recorded, dict) else {}
    name = engine.get("name")
    tables = engine.get("tables")
    recorded_tables = (
        {str(k): str(v) for k, v in tables.items()} if isinstance(tables, dict) else {}
    )
    return replace(
        options,
        engine=options.engine or (name if is_engine_name(name) else None),
        anonymous=options.anonymous
        or (options.profile is None and engine.get("auth") == "anonymous"),
        region=options.region or _optional_text(engine.get("region")),
        endpoint_url=options.endpoint_url or _optional_text(engine.get("endpoint_url")),
        athena_tables=options.athena_tables or recorded_tables,
    )


def _differences(
    old_root: Path,
    new_root: Path,
    old_parts: Sequence[Mapping[str, object]],
    new_parts: Sequence[Mapping[str, object]],
) -> list[str]:
    old_files = {str(p["dataset"]): old_root / str(p["file"]) for p in old_parts}
    new_files = {str(p["dataset"]): new_root / str(p["file"]) for p in new_parts}
    differences: list[str] = []
    for dataset in sorted(set(old_files) | set(new_files)):
        old_path, new_path = old_files.get(dataset), new_files.get(dataset)
        old = (
            read_parquet(old_path)
            if old_path is not None and old_path.is_file()
            else None
        )
        new = read_parquet(new_path) if new_path is not None else None
        difference = describe_difference(
            f"data/{dataset}" if dataset else "data", old, new
        )
        if difference:
            differences.append(difference)
    for name in BUNDLE_FILES:
        old_file, new_file = old_root / name, new_root / name
        old_bytes = old_file.read_bytes() if old_file.is_file() else None
        new_bytes = new_file.read_bytes() if new_file.is_file() else None
        if old_bytes != new_bytes:
            differences.append(f"{name}: differs from the source bundle's")
    return differences


def refresh_fixture(
    root: Path | str,
    options: EngineOptions | None = None,
    *,
    check: bool = False,
    accept_source_change: bool = False,
) -> RefreshResult:
    """Extract a fixture again from the request in its ``litmus.json``.

    The fixture is re-extracted into a scratch directory beside it. Its data
    is compared with the committed files row by row, so a new pyarrow that
    writes different bytes for the same rows is not a difference. Without
    ``check``, a fixture whose data changed is replaced (fields added to
    ``litmus.json`` by hand are kept); one whose data did not is left alone.

    Args:
        root: The fixture directory.
        options: How to reach the source; the engine, anonymous access,
            region, endpoint and Athena tables default to what was recorded.
        check: Only compare; never write the fixture.
        accept_source_change: Re-extract even when the source's objects no
            longer match their recorded listing.

    Returns:
        The outcome and the differences found.

    Raises:
        SourceChangedError: If the source changed and ``accept_source_change``
            is not set.
        ExtractError: If ``litmus.json`` is not from an extraction.
        EngineError: If the source cannot be read.
    """
    root = Path(root)
    origin = str(root / PROVENANCE_FILE)
    document, extract = read_extract_provenance(root)
    request = ExtractRequest.from_dict(extract.get("request"), origin)
    # litmus.json's description and creator may have been edited since.
    request = replace(
        request,
        description=_optional_text(document.get("description")) or request.description,
        creator=_optional_text(document.get("creator")) or request.creator,
    )
    old_parts = _recorded_parts(extract, origin)
    effective = _refresh_options(options or EngineOptions(), extract.get("engine"))
    scratch = _scratch_dir(root, ".litmus-refresh-")
    try:
        new_document, _, _ = _extract_into(
            request, effective, scratch, _recorded_versions(old_parts, origin)
        )
        new_extract = _object_dict(new_document["extract"], "extract")
        new_parts = _recorded_parts(new_extract, "extract")
        recorded = _listing_digests(old_parts)
        changed = [
            uri
            for uri, digest in _listing_digests(new_parts).items()
            if uri in recorded and recorded[uri] != digest
        ]
        if changed and not accept_source_change:
            raise SourceChangedError(
                "the source changed since the fixture was extracted: "
                + ", ".join(changed)
                + "; its pin no longer names the same objects. Pass "
                "--accept-source-change to re-extract anyway."
            )
        differences = _differences(root, scratch, old_parts, new_parts)
        if check:
            return RefreshResult(
                root, "differs" if differences else "matches", tuple(differences)
            )
        if not differences:
            return RefreshResult(root, "unchanged")
        kept = {
            k: v
            for k, v in document.items()
            if k not in new_document and k != "extract"
        }
        _write_provenance(scratch, {**new_document, **kept})
        _install(scratch, root)
        return RefreshResult(root, "updated", tuple(differences))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)

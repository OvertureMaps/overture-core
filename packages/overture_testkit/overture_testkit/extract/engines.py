"""Extraction engines: run the selection queries and return Arrow rows.

``duckdb`` (the default) runs in process. It reads exactly the listed files,
local or on S3, prunes row groups with the bbox predicate, and needs no
network extensions: S3 objects are read through the store's boto3 client,
anonymously for public buckets or with a named profile. Use it for tiny areas
of any source, and for whole small datasets.

``athena`` filters in Athena, for sources too large to scan from a laptop. It
reads Glue tables, mapped from dataset URIs with ``--athena-table
URI=DATABASE.TABLE``, and checks that each table's location holds the
dataset; ``key=value`` path segments below the table location become
partition filters. Athena writes query results to S3, so a results location
(``--athena-output``) and a workgroup (``--athena-workgroup``) are required
and have no defaults. Each query is an ``UNLOAD`` to a fresh prefix under the
results location, which the engine downloads and reads; it never deletes
anything, so give the results location a lifecycle rule.

Both engines speak the same SQL subset: quoted identifiers, struct field
access, comparisons and ``IN`` lists.
"""

from __future__ import annotations

import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Literal, TypeGuard

from overture_testkit.errors import EngineError, ExtractError
from overture_testkit.extract.area import quote_identifier, quote_literal
from overture_testkit.extract.source import Location
from overture_testkit.extract.store import (
    ObjectStore,
    S3Store,
    SourceObject,
    aws_errors,
)

if TYPE_CHECKING:
    import pyarrow as pa

EngineName = Literal["duckdb", "athena"]
"""The extraction engines."""

ENGINES: tuple[EngineName, ...] = ("duckdb", "athena")

DEFAULT_ATHENA_TIMEOUT = 600.0
"""Seconds to wait for one Athena query."""

_INTEGER_TYPES = ("tinyint", "smallint", "int", "integer", "bigint")


def is_engine_name(value: object) -> TypeGuard[EngineName]:
    """Whether a value names an extraction engine."""
    return value in ENGINES


@dataclass(frozen=True)
class EngineOptions:
    """How to reach the source; none of it changes what is extracted.

    Attributes:
        engine: ``duckdb`` or ``athena``; ``None`` for ``duckdb``, or on a
            refresh, the engine the fixture was extracted with.
        anonymous: Read S3 without credentials, for public buckets.
        profile: The AWS profile for private sources (and Athena).
        region: The AWS region; else the profile's, else the bucket's.
        endpoint_url: An S3-compatible endpoint instead of AWS.
        athena_workgroup: The Athena workgroup; required for ``athena``.
        athena_output: The ``s3://`` results location; required for ``athena``.
        athena_tables: Glue tables (``DATABASE.TABLE``) by dataset URI.
        athena_timeout: Seconds to wait for each Athena query.
        session_factory: Builds the boto3 session instead of
            ``boto3.Session``; for tests.
    """

    engine: EngineName | None = None
    anonymous: bool = False
    profile: str | None = None
    region: str | None = None
    endpoint_url: str | None = None
    athena_workgroup: str | None = None
    athena_output: str | None = None
    athena_tables: Mapping[str, str] = field(default_factory=dict)
    athena_timeout: float = DEFAULT_ATHENA_TIMEOUT
    session_factory: Callable[..., Any] | None = None


@dataclass(frozen=True)
class Dataset:
    """A dataset an engine reads.

    Attributes:
        location: The dataset directory or file.
        objects: Its Parquet files.
        schema: The Arrow schema of its first file.
    """

    location: Location
    objects: tuple[SourceObject, ...]
    schema: pa.Schema

    @property
    def is_file(self) -> bool:
        """Whether the dataset is a single file."""
        return len(self.objects) == 1 and self.objects[0].location == self.location


def _to_table(result: object) -> pa.Table:
    import pyarrow as pa

    if isinstance(result, pa.RecordBatchReader):
        return result.read_all()
    if isinstance(result, pa.Table):
        return result
    raise EngineError(
        f"unexpected query result {type(result).__name__}"
    )  # pragma: no cover


class Engine(ABC):
    """Runs selection queries against a dataset.

    Attributes:
        name: The engine's name.
    """

    name: ClassVar[EngineName]

    @abstractmethod
    def select(
        self, dataset: Dataset, columns: Sequence[str], where: str | None, limit: int
    ) -> tuple[pa.Table, str]:
        """Select rows from a dataset.

        Args:
            dataset: The dataset.
            columns: The columns to return, in order.
            where: A SQL predicate, or ``None`` for every row.
            limit: The most rows to return.

        Returns:
            The rows, and the query to record in ``litmus.json``.

        Raises:
            EngineError: If the query fails.
        """

    @abstractmethod
    def describe(self) -> dict[str, object]:
        """What to record about the engine in ``litmus.json``."""

    def close(self) -> None:
        """Release the engine's resources."""


def _column_list(columns: Sequence[str]) -> str:
    return ", ".join(quote_identifier(name) for name in columns)


class DuckDBEngine(Engine):
    """Queries Parquet files in process with DuckDB.

    Attributes:
        store: Where the files are.
        connection: The DuckDB connection.
    """

    name: ClassVar[EngineName] = "duckdb"

    def __init__(
        self, store: ObjectStore, details: Mapping[str, object] | None = None
    ) -> None:
        try:
            import duckdb
        except ImportError as exc:
            raise EngineError(
                "the duckdb engine needs DuckDB: install overture-testkit[extract]"
            ) from exc
        self.store = store
        self._details = dict(details or {})
        self._version = duckdb.__version__
        self.connection = duckdb.connect()
        try:
            # Never download extensions: S3 goes through the store's client.
            self.connection.execute("SET autoinstall_known_extensions = false")
            self.connection.execute("SET autoload_known_extensions = false")
            # Keep GeoParquet geometry as the file's WKB, not DuckDB's own format.
            self.connection.execute("SET enable_geoparquet_conversion = false")
        except duckdb.Error as exc:  # pragma: no cover - duckdb>=1.2 has these settings
            raise EngineError(
                f"cannot configure DuckDB {duckdb.__version__}: {exc}"
            ) from exc
        # Timestamps with a time zone come back in the session's zone, which
        # would otherwise be the machine's.
        try:
            self.connection.execute("SET TimeZone = 'UTC'")
        except duckdb.Error:  # pragma: no cover - without ICU, DuckDB uses UTC
            pass
        if isinstance(store, S3Store):
            store.register(self.connection)
            # Reads go through Python's S3 client; one thread keeps them simple.
            self.connection.execute("SET threads = 1")

    def select(
        self, dataset: Dataset, columns: Sequence[str], where: str | None, limit: int
    ) -> tuple[pa.Table, str]:
        """Select rows with DuckDB from exactly the dataset's listed files."""
        import duckdb

        paths = ", ".join(
            quote_literal(self.store.duckdb_path(obj)) for obj in dataset.objects
        )
        options = "hive_partitioning = false, union_by_name = true"
        condition = f" WHERE {where}" if where else ""
        tail = f"{condition} LIMIT {int(limit)}"
        sql = f"SELECT {_column_list(columns)} FROM read_parquet([{paths}], {options}){tail}"
        try:
            rows = _to_table(self.connection.sql(sql).arrow())
        except duckdb.Error as exc:
            raise EngineError(
                f"duckdb query on {dataset.location.uri} failed: {exc}"
            ) from exc
        pattern = (
            dataset.location.uri
            if dataset.is_file
            else f"{dataset.location.uri}/**/*.parquet"
        )
        recorded = (
            f"SELECT {_column_list(columns)} FROM "
            f"read_parquet({quote_literal(pattern)}, {options}){tail}"
        )
        return rows, recorded

    def describe(self) -> dict[str, object]:
        """The engine name and DuckDB version, plus how S3 was reached."""
        return {"name": self.name, "duckdb_version": self._version, **self._details}

    def close(self) -> None:
        """Close the DuckDB connection."""
        self.connection.close()


class AthenaEngine(Engine):
    """Filters Glue tables with Athena and reads the ``UNLOAD`` output.

    Attributes:
        workgroup: The Athena workgroup.
        output: The results location.
        tables: Glue tables by dataset URI.
    """

    name: ClassVar[EngineName] = "athena"

    def __init__(
        self,
        session: Any,
        *,
        region: str | None,
        workgroup: str | None,
        output: str | None,
        tables: Mapping[str, str],
        timeout: float = DEFAULT_ATHENA_TIMEOUT,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not workgroup or not output:
            raise ExtractError(
                "the athena engine needs --athena-workgroup and --athena-output: "
                "Athena writes query results to S3, so neither has a default"
            )
        if not output.startswith("s3://"):
            raise ExtractError(f"--athena-output {output!r}: must be an s3:// location")
        self.workgroup = workgroup
        self.output = Location.parse(output)
        self.tables = {Location.parse(uri).uri: table for uri, table in tables.items()}
        for table in self.tables.values():
            _split_table(table)
        self._region = region
        self._timeout = timeout
        self._sleep = sleep
        with aws_errors("creating Athena, Glue and S3 clients"):
            self._athena = session.client("athena", region_name=region)
            self._glue = session.client("glue", region_name=region)
            self._s3 = session.client("s3", region_name=region)

    def describe(self) -> dict[str, object]:
        """The workgroup, results location, region and table mapping."""
        return {
            "name": self.name,
            "workgroup": self.workgroup,
            "output": self.output.uri,
            "region": self._region,
            "tables": dict(sorted(self.tables.items())),
        }

    def _table_filters(self, dataset: Dataset) -> tuple[str, list[str]]:
        uri = dataset.location.uri
        table = self.tables.get(uri)
        if table is None:
            raise ExtractError(
                f"the athena engine reads Glue tables: map {uri} with "
                f"--athena-table {uri}=DATABASE.TABLE"
            )
        database, name = _split_table(table)
        with aws_errors(f"reading Glue table {table}"):
            description = self._glue.get_table(DatabaseName=database, Name=name)[
                "Table"
            ]
        table_location = Location.parse(
            str(description["StorageDescriptor"]["Location"])
        )
        relative = dataset.location.relative_to(table_location)
        if relative is None:
            raise ExtractError(
                f"Glue table {table} is at {table_location.uri}, which does not hold {uri}"
            )
        keys = {
            str(key["Name"]).lower(): str(key.get("Type", "string")).lower()
            for key in description.get("PartitionKeys", [])
        }
        filters: list[str] = []
        for segment in [s for s in relative.split("/") if s]:
            key, sep, value = segment.partition("=")
            if not sep or key.lower() not in keys:
                raise ExtractError(
                    f"{uri} is below Glue table {table}'s location, but {segment!r} is "
                    "not one of its partitions"
                )
            filters.append(
                f"{quote_identifier(key.lower())} = {_partition_literal(keys[key.lower()], value)}"
            )
        return f"{quote_identifier(database)}.{quote_identifier(name)}", filters

    def select(
        self, dataset: Dataset, columns: Sequence[str], where: str | None, limit: int
    ) -> tuple[pa.Table, str]:
        """``UNLOAD`` the selection to the results location and read it back."""
        import pyarrow as pa

        qualified, filters = self._table_filters(dataset)
        predicates = [*filters, f"({where})"] if where else filters
        condition = f" WHERE {' AND '.join(predicates)}" if predicates else ""
        inner = f"SELECT {_column_list(columns)} FROM {qualified}{condition} LIMIT {int(limit)}"
        target = self.output.child(f"litmus-extract/{uuid.uuid4().hex}")
        query = (
            f"UNLOAD ({inner}) TO {quote_literal(target.uri + '/')} "
            "WITH (format = 'PARQUET', compression = 'SNAPPY')"
        )
        with aws_errors(f"starting an Athena query in workgroup {self.workgroup}"):
            execution = self._athena.start_query_execution(
                QueryString=query,
                WorkGroup=self.workgroup,
                ResultConfiguration={"OutputLocation": self.output.uri + "/"},
            )
        self._wait(str(execution["QueryExecutionId"]))
        tables = self._read_unload(target)
        if tables:
            rows = pa.concat_tables(tables, promote_options="default")
        else:
            rows = pa.schema([dataset.schema.field(c) for c in columns]).empty_table()
        return rows, inner

    def _wait(self, query_id: str) -> None:
        deadline = time.monotonic() + self._timeout
        delay = 0.5
        while True:
            with aws_errors(f"waiting for Athena query {query_id}"):
                status = self._athena.get_query_execution(QueryExecutionId=query_id)[
                    "QueryExecution"
                ]["Status"]
            state = str(status.get("State"))
            if state == "SUCCEEDED":
                return
            if state in ("FAILED", "CANCELLED"):
                reason = status.get("StateChangeReason", "")
                raise EngineError(f"Athena query {query_id} {state.lower()}: {reason}")
            if time.monotonic() > deadline:
                with aws_errors(f"stopping Athena query {query_id}"):
                    self._athena.stop_query_execution(QueryExecutionId=query_id)
                raise EngineError(
                    f"Athena query {query_id} did not finish in {self._timeout:g}s"
                )
            self._sleep(delay)
            delay = min(delay * 2, 5.0)

    def _read_unload(self, target: Location) -> list[pa.Table]:
        import io

        import pyarrow.parquet as pq

        tables: list[pa.Table] = []
        with aws_errors(f"reading Athena output {target.uri}"):
            pages = self._s3.get_paginator("list_objects_v2").paginate(
                Bucket=target.bucket, Prefix=target.path + "/"
            )
            keys = sorted(
                str(entry["Key"])
                for page in pages
                for entry in page.get("Contents", [])
                if not str(entry["Key"]).rsplit("/", 1)[-1].startswith(("_", "."))
            )
            for key in keys:
                body = self._s3.get_object(Bucket=target.bucket, Key=key)["Body"].read()
                tables.append(pq.read_table(io.BytesIO(body)))
        return tables


def _split_table(table: str) -> tuple[str, str]:
    database, sep, name = table.partition(".")
    if not sep or not database or not name or "." in name:
        raise ExtractError(f"Athena table {table!r}: must be DATABASE.TABLE")
    return database, name


def _partition_literal(type_name: str, value: str) -> str:
    if type_name not in _INTEGER_TYPES:
        return quote_literal(value)
    if value.lstrip("-").isdigit():
        return value
    raise ExtractError(f"partition value {value!r} is not a {type_name}")

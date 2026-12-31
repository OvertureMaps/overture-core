"""The ``litmus`` command: run scenarios, update goldens, warm the JVM cache,
extract and refresh fixtures.

``litmus run [paths...]`` runs every ``*.litmus.yaml`` under the given files
and directories (default: the current directory) and prints each scenario's
timings. ``litmus update`` is ``litmus run --update``. ``litmus warm`` starts
a session with downloads allowed, so later offline runs find Spark's JVM
dependencies in the local Ivy cache.

``litmus fixture extract SOURCE OUTPUT --area AREA --license SPDX`` extracts
a fixture from a pinned source (see ``overture_testkit.extract``), and
``litmus fixture refresh FIXTURE [--check]`` extracts it again from its
``litmus.json``.

Exit codes: 0 when every scenario passed or updated (or a fixture was
extracted, refreshed or matched), 1 for a mismatch or failure (or a fixture
whose data or source changed), 2 for an invalid scenario, fixture, extraction
request or usage, 3 when Java, Spark, the cached JVM dependencies or the
extraction engine and its credentials are unavailable.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from overture_testkit.errors import (
    EngineError,
    ExtractError,
    FixtureError,
    SetupError,
    SourceChangedError,
)
from overture_testkit.extract.engines import (
    DEFAULT_ATHENA_TIMEOUT,
    ENGINES,
    EngineOptions,
    is_engine_name,
)
from overture_testkit.extract.extractor import (
    DEFAULT_MAX_ROWS,
    DEFAULT_MAX_SCAN_ROWS,
    ExtractRequest,
    extract_fixture,
    refresh_fixture,
)
from overture_testkit.fixtures import DEFAULT_MAX_SCENARIO_BYTES
from overture_testkit.results import EXIT_FAILED, EXIT_INVALID, EXIT_OK, EXIT_SETUP
from overture_testkit.runner import DEFAULT_MAX_GOLDEN_ROWS, LitmusRunner, RunnerConfig
from overture_testkit.scenario import STORAGE_MODES, is_storage_mode
from overture_testkit.session import warm


def _add_run_arguments(parser: argparse.ArgumentParser, *, update_flag: bool) -> None:
    parser.add_argument(
        "paths",
        nargs="*",
        type=Path,
        help="scenario files or directories to search (default: current directory)",
    )
    if update_flag:
        parser.add_argument(
            "--update", action="store_true", help="rewrite goldens instead of comparing"
        )
    parser.add_argument(
        "--storage",
        choices=STORAGE_MODES,
        help="storage mode for every scenario (default: each scenario's own)",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="keep run directories and outputs for inspection",
    )
    parser.add_argument("--run-dir", type=Path, help="create run directories here")
    parser.add_argument("--report", type=Path, help="write a JSON report to this file")
    parser.add_argument(
        "--online",
        action="store_true",
        help="let a new Spark session download missing JVM dependencies",
    )
    parser.add_argument(
        "--allow-network",
        action="store_true",
        help="do not block non-loopback connections from Python",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=DEFAULT_MAX_SCENARIO_BYTES,
        help="size limit of a scenario directory in bytes (default: %(default)s)",
    )
    parser.add_argument(
        "--max-golden-rows",
        type=int,
        default=DEFAULT_MAX_GOLDEN_ROWS,
        help="row cap of an expected output (default: %(default)s)",
    )
    parser.add_argument(
        "-I",
        "--import-path",
        action="append",
        type=Path,
        default=[],
        help="add a directory to sys.path for importing jobs (repeatable); "
        "the current directory is always added",
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the ``litmus`` argument parser."""
    parser = argparse.ArgumentParser(
        prog="litmus",
        description="Run Spark job scenarios locally on tiny fixtures and compare with goldens.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    _add_run_arguments(
        commands.add_parser(
            "run", help="run scenarios and compare outputs with goldens"
        ),
        update_flag=True,
    )
    _add_run_arguments(
        commands.add_parser("update", help="run scenarios and rewrite their goldens"),
        update_flag=False,
    )
    commands.add_parser(
        "warm", help="start a Spark session online to cache its JVM dependencies"
    )
    fixture = commands.add_parser(
        "fixture", help="extract real-data fixtures and refresh them from litmus.json"
    )
    fixture_commands = fixture.add_subparsers(dest="fixture_command", required=True)
    _add_extract_arguments(
        fixture_commands.add_parser(
            "extract", help="extract a fixture from a pinned source for an area"
        )
    )
    refresh = fixture_commands.add_parser(
        "refresh", help="extract a fixture again from its litmus.json"
    )
    refresh.add_argument("fixture", type=Path, help="the fixture directory")
    refresh.add_argument(
        "--check",
        action="store_true",
        help="re-extract to a temporary directory and only report whether the data matches",
    )
    refresh.add_argument(
        "--accept-source-change",
        action="store_true",
        help="re-extract even if the source's objects changed since extraction",
    )
    _add_access_arguments(refresh)
    return parser


def _csv(text: str) -> tuple[str, ...]:
    values = tuple(part.strip() for part in text.split(",") if part.strip())
    if not values:
        raise argparse.ArgumentTypeError("expected comma-separated column names")
    return values


def _add_extract_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "source",
        help="pinned Parquet dataset or bundle data prefix: s3://... or a local path",
    )
    parser.add_argument("output", type=Path, help="the fixture directory to create")
    parser.add_argument(
        "--area",
        required=True,
        help="bbox min_lon,min_lat,max_lon,max_lat or a POLYGON/MULTIPOLYGON WKT",
    )
    parser.add_argument(
        "--license",
        required=True,
        help="SPDX licence of the data, such as CDLA-Permissive-2.0",
    )
    parser.add_argument(
        "--buffer-degrees",
        type=float,
        default=0.0,
        help="grow the area by this many degrees (default: 0)",
    )
    parser.add_argument(
        "--bbox-column", help="bbox struct column (default: bbox, if present)"
    )
    parser.add_argument(
        "--geometry-column",
        help="WKB or WKT geometry column (default: geometry, if present)",
    )
    parser.add_argument("--columns", type=_csv, help="comma-separated columns to keep")
    parser.add_argument(
        "--order-by",
        type=_csv,
        help="comma-separated columns that order rows (default: id)",
    )
    parser.add_argument(
        "--limit", type=int, help="keep only the first N rows of the area"
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=DEFAULT_MAX_ROWS,
        help="fail above this many rows, closure included (default: %(default)s)",
    )
    parser.add_argument(
        "--max-scan-rows",
        type=int,
        default=DEFAULT_MAX_SCAN_ROWS,
        help="fail if the engine returns more rows before the geometry test (default: %(default)s)",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=DEFAULT_MAX_SCENARIO_BYTES,
        help="fail if the fixture is larger (default: %(default)s)",
    )
    parser.add_argument(
        "--closure",
        action="append",
        default=[],
        metavar="HOOK",
        help="closure hook: a built-in name, an entry point or module:attribute (repeatable)",
    )
    parser.add_argument("--data-root", help="directory the fixture's data/ mirrors")
    parser.add_argument(
        "--pin-object-versions",
        action="store_true",
        help="pin S3 object versions instead of version=/run= or release/<date> in the path",
    )
    parser.add_argument(
        "--accept-restricted-license",
        action="store_true",
        help="acknowledge a licence outside the open allowlist; keep the fixture out of public repositories",
    )
    parser.add_argument("--description", help="what the fixture is for")
    parser.add_argument("--creator", help="who made the fixture")
    parser.add_argument(
        "--force", action="store_true", help="replace an existing fixture directory"
    )
    _add_access_arguments(parser)


def _add_access_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--engine",
        choices=ENGINES,
        help="duckdb (in process) or athena (large S3 sources); default: duckdb, "
        "or on refresh the recorded engine",
    )
    auth = parser.add_mutually_exclusive_group()
    auth.add_argument(
        "--anonymous",
        action="store_true",
        help="read S3 without credentials (public buckets)",
    )
    auth.add_argument("--profile", help="AWS profile for private sources and Athena")
    parser.add_argument(
        "--region", help="AWS region (default: the profile's, else the bucket's)"
    )
    parser.add_argument("--endpoint-url", help="S3-compatible endpoint instead of AWS")
    athena = parser.add_argument_group("athena engine")
    athena.add_argument(
        "--athena-workgroup", help="Athena workgroup (required, no default)"
    )
    athena.add_argument(
        "--athena-output",
        metavar="S3_URI",
        help="where Athena writes query results (required, no default)",
    )
    athena.add_argument(
        "--athena-table",
        action="append",
        default=[],
        metavar="URI=DATABASE.TABLE",
        help="the Glue table holding a dataset (repeatable)",
    )
    athena.add_argument(
        "--athena-timeout",
        type=float,
        default=DEFAULT_ATHENA_TIMEOUT,
        help="seconds to wait for each Athena query (default: %(default)s)",
    )


def _engine_options(args: argparse.Namespace) -> EngineOptions:
    tables: dict[str, str] = {}
    for mapping in args.athena_table:
        uri, sep, table = mapping.rpartition("=")
        if not sep or not uri or not table:
            raise ExtractError(
                f"--athena-table {mapping!r}: expected URI=DATABASE.TABLE"
            )
        tables[uri] = table
    return EngineOptions(
        engine=args.engine if is_engine_name(args.engine) else None,
        anonymous=args.anonymous,
        profile=args.profile,
        region=args.region,
        endpoint_url=args.endpoint_url,
        athena_workgroup=args.athena_workgroup,
        athena_output=args.athena_output,
        athena_tables=tables,
        athena_timeout=args.athena_timeout,
    )


def _fixture(args: argparse.Namespace) -> int:
    try:
        options = _engine_options(args)
        if args.fixture_command == "extract":
            request = ExtractRequest(
                source=args.source,
                area=args.area,
                license=args.license,
                buffer_degrees=args.buffer_degrees,
                bbox_column=args.bbox_column,
                geometry_column=args.geometry_column,
                columns=args.columns,
                order_by=args.order_by,
                limit=args.limit,
                max_rows=args.max_rows,
                max_scan_rows=args.max_scan_rows,
                max_bytes=args.max_bytes,
                closure=tuple(args.closure),
                data_root=args.data_root,
                pin_object_versions=args.pin_object_versions,
                accept_restricted_license=args.accept_restricted_license,
                description=args.description,
                creator=args.creator,
            )
            extracted = extract_fixture(request, args.output, options, force=args.force)
            print(extracted.summary())
            return EXIT_OK
        refreshed = refresh_fixture(
            args.fixture,
            options,
            check=args.check,
            accept_source_change=args.accept_source_change,
        )
        print(refreshed.summary())
        return EXIT_OK if refreshed.ok else EXIT_FAILED
    except SourceChangedError as exc:
        print(f"litmus fixture: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except (ExtractError, FixtureError) as exc:
        print(f"litmus fixture: {exc}", file=sys.stderr)
        return EXIT_INVALID
    except EngineError as exc:
        print(f"litmus fixture: {exc}", file=sys.stderr)
        return EXIT_SETUP


def _run(args: argparse.Namespace) -> int:
    for path in reversed([Path.cwd(), *args.import_path]):
        entry = str(path.resolve())
        if entry not in sys.path:
            sys.path.insert(0, entry)
    storage = args.storage
    config = RunnerConfig(
        update=args.command == "update" or bool(getattr(args, "update", False)),
        storage=storage if is_storage_mode(storage) else None,
        keep=args.keep,
        run_root=args.run_dir,
        offline=not args.online,
        block_network=not args.allow_network,
        max_scenario_bytes=args.max_bytes,
        max_golden_rows=args.max_golden_rows,
    )
    runner = LitmusRunner(config)
    try:
        report = runner.run_paths(args.paths or [Path.cwd()])
    finally:
        runner.close()
    for result in report.scenarios:
        print(result.summary())
    print(report.summary_line())
    if args.report:
        report.write_json(args.report)
        print(f"report written to {args.report}")
    return report.exit_code


def _warm() -> int:
    try:
        seconds = warm()
    except SetupError as exc:
        print(f"litmus warm: {exc}", file=sys.stderr)
        return EXIT_SETUP
    print(
        f"litmus warm: Spark session started in {seconds:.2f}s; JVM dependencies are cached"
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the ``litmus`` command.

    Args:
        argv: Arguments without the program name; ``sys.argv[1:]`` when unset.

    Returns:
        The exit code.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "warm":
        return _warm()
    if args.command == "fixture":
        return _fixture(args)
    if args.max_bytes < 1 or args.max_golden_rows < 1:
        print(
            "litmus: --max-bytes and --max-golden-rows must be positive",
            file=sys.stderr,
        )
        return EXIT_INVALID
    return _run(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

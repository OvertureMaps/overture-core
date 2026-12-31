"""The ``litmus`` command: run scenarios, update goldens, warm the JVM cache.

``litmus run [paths...]`` runs every ``*.litmus.yaml`` under the given files
and directories (default: the current directory) and prints each scenario's
timings. ``litmus update`` is ``litmus run --update``. ``litmus warm`` starts
a session with downloads allowed, so later offline runs find Spark's JVM
dependencies in the local Ivy cache.

Exit codes: 0 when every scenario passed or updated, 1 for a mismatch or
failure, 2 for an invalid scenario, fixture or usage, 3 when Java, Spark or
the cached JVM dependencies are unavailable.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from overture_testkit.errors import SetupError
from overture_testkit.fixtures import DEFAULT_MAX_SCENARIO_BYTES
from overture_testkit.results import EXIT_INVALID, EXIT_SETUP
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
    return parser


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
    if args.max_bytes < 1 or args.max_golden_rows < 1:
        print(
            "litmus: --max-bytes and --max-golden-rows must be positive",
            file=sys.stderr,
        )
        return EXIT_INVALID
    return _run(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

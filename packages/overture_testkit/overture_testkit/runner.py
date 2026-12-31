"""Run scenarios: stage fixtures, run each job in process, compare outputs.

``LitmusRunner.run`` takes one scenario through these steps:

1. check the scenario directory's size and every fixture's provenance;
2. inside a hermetic environment and the socket guard, get the shared
   Spark session and start the run's storage;
3. stage fixtures, then for each stage import the job class, inject the
   session, call ``run(params)`` with bindings resolved, and turn an
   unsuccessful ``JobResult`` into a failure that keeps the job's exception;
4. read each expected output, normalize it, and compare it with its goldens,
   or rewrite them in update mode.

Every step is timed; problems become a ``ScenarioResult`` with a status and an
error rather than an exception, so a run of many scenarios reports them all.
"""

from __future__ import annotations

import contextlib
import copy
import importlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
import warnings
from collections.abc import Generator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from overture_testkit.errors import (
    FixtureError,
    GoldenError,
    LitmusError,
    NetworkBlockedError,
    ScenarioError,
    SetupError,
    StageFailedError,
)
from overture_testkit.fixtures import (
    DEFAULT_MAX_SCENARIO_BYTES,
    check_size,
    resolve_fixtures,
)
from overture_testkit.golden import (
    GoldenDiff,
    check_unique_keys,
    compare_output,
    golden_paths,
    read_golden,
    write_golden,
)
from overture_testkit.hermetic import SocketGuard, hermetic_environment
from overture_testkit.normalize import (
    NormalizeOptions,
    detect_geometry_columns,
    normalize_rows,
    schema_snapshot,
    sort_rows,
)
from overture_testkit.results import (
    ErrorKind,
    OutputResult,
    OutputStatus,
    RunReport,
    ScenarioResult,
    StageResult,
)
from overture_testkit.scenario import (
    Expectation,
    FixtureBinding,
    OutputBinding,
    Scenario,
    Stage,
    StageBinding,
    StorageMode,
    find_scenarios,
    load_scenario,
)
from overture_testkit.session import (
    SessionHandle,
    get_session,
    hadoop_overrides,
    is_alive,
    stop_built_session,
)
from overture_testkit.storage import Storage, make_storage, remove_tree

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DEFAULT_MAX_GOLDEN_ROWS = 1000
"""Default cap on the rows of an expected output."""

LOG_TAIL_LINES = 40
"""Lines of a failed job's printed output kept in its error."""

TIME_ZONE_KEY = "spark.sql.session.timeZone"

_UTC_NAMES = {
    "UTC",
    "ETC/UTC",
    "UCT",
    "ETC/UCT",
    "UNIVERSAL",
    "ETC/UNIVERSAL",
    "ZULU",
    "ETC/ZULU",
    "GMT",
    "ETC/GMT",
    "GMT0",
    "ETC/GMT0",
    "Z",
    "+00:00",
    "-00:00",
}


@dataclass
class RunnerConfig:
    """Settings for a runner.

    Attributes:
        update: Rewrite goldens instead of comparing with them.
        storage: Storage mode for every scenario; each scenario's own
            ``storage`` when unset.
        keep: Keep each run's directory, with its outputs, for inspection.
        run_root: Directory to create run directories in; the system
            temporary directory when unset.
        offline: When the runner starts a session, block JVM downloads.
        block_network: Install the socket guard during runs.
        max_scenario_bytes: Size limit of a scenario directory.
        max_golden_rows: Row cap of an expected output, unless its
            expectation sets ``max_rows``.
    """

    update: bool = False
    storage: StorageMode | None = None
    keep: bool = False
    run_root: Path | None = None
    offline: bool = True
    block_network: bool = True
    max_scenario_bytes: int = DEFAULT_MAX_SCENARIO_BYTES
    max_golden_rows: int = DEFAULT_MAX_GOLDEN_ROWS


def load_job_class(job: str) -> type:
    """Import a job class from ``module.path:ClassName``.

    Raises:
        ImportError: If the module or class cannot be imported.
    """
    module_name, _, class_name = job.partition(":")
    module = importlib.import_module(module_name)
    try:
        cls = getattr(module, class_name)
    except AttributeError as exc:
        raise ImportError(
            f"module {module_name!r} has no attribute {class_name!r}"
        ) from exc
    if not isinstance(cls, type):
        raise ImportError(f"{job} is not a class")
    if not callable(getattr(cls, "run", None)):
        raise ImportError(f"{job} has no run(params) method")
    return cls


def inject_session(job: object, spark: SparkSession) -> None:
    """Give a job the session, as ``init_spark_for_platform`` would.

    Sets ``spark``, and ``spark_platform`` and ``sql`` where the job has them
    unset, without building another session.
    """
    setattr(job, "spark", spark)
    if hasattr(job, "spark_platform") and getattr(job, "spark_platform") is None:
        from overture_spark import SparkPlatform

        setattr(job, "spark_platform", SparkPlatform.LOCAL)
    if hasattr(job, "sql") and getattr(job, "sql") is None:
        from pyspark.sql import SQLContext

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            setattr(
                job,
                "sql",
                SQLContext(sparkContext=spark.sparkContext, sparkSession=spark),
            )


def job_succeeded(outcome: object) -> bool:
    """Read ``isSuccess`` from a job result, whether attribute or method."""
    value = getattr(outcome, "isSuccess", None)
    if callable(value):
        value = value()
    return bool(value)


def effective_time_zone(spark: SparkSession) -> str | None:
    """The session time zone Spark actually uses.

    Reads the setting without a default, so an unset zone resolves to Spark's
    own default, the JVM's time zone, rather than to ``None``.

    Returns:
        The zone ID, or ``None`` if Spark cannot report one.
    """
    try:
        return spark.conf.get(TIME_ZONE_KEY)
    except Exception:  # an unreadable setting only means no warning
        return None


def is_utc(zone: str) -> bool:
    """Whether a Spark time zone ID names UTC."""
    return zone.strip().upper() in _UTC_NAMES


def _venv_root(executable: str) -> Path | None:
    directory = Path(executable).absolute().parent
    for candidate in (directory, directory.parent):
        if (candidate / "pyvenv.cfg").is_file():
            return candidate.resolve()
    return None


def same_interpreter(worker: str, driver: str) -> bool:
    """Whether two executables run the same Python installation.

    They match when they resolve to the same file and belong to the same
    virtual environment, or to none: a venv's ``python`` and its base
    interpreter are one file but see different packages.

    Args:
        worker: An executable path or a name looked up on ``PATH``.
        driver: An executable path.
    """
    found = shutil.which(worker)
    if found is None:
        return False
    return os.path.realpath(found) == os.path.realpath(driver) and _venv_root(
        found
    ) == _venv_root(driver)


def python_worker_warning(spark: SparkSession) -> str | None:
    """A warning if the session's Python workers may not match the driver.

    PySpark fixes the worker interpreter (``SparkContext.pythonExec``) when the
    session is created, from ``PYSPARK_PYTHON`` or else ``python3`` on
    ``PATH``. A session created before ``PYSPARK_PYTHON`` was set, outside an
    activated environment, can start workers on another Python version, and
    Python UDFs then fail with ``PYTHON_VERSION_MISMATCH``.

    Returns:
        The warning, or ``None`` when the workers run the driver's
        interpreter or the session does not say what they run.
    """
    worker = getattr(spark.sparkContext, "pythonExec", None)
    if not isinstance(worker, str) or not worker:
        return None
    if same_interpreter(worker, sys.executable):
        return None
    found = shutil.which(worker)
    resolved = f" ({os.path.realpath(found)})" if found else " (not found on PATH)"
    return (
        f"Spark's Python workers run {worker}{resolved}, not the driver's "
        f"interpreter {sys.executable}: Python UDFs may fail with "
        "PYTHON_VERSION_MISMATCH. Set PYSPARK_PYTHON to the driver's interpreter "
        "before the session is created, or run pytest with `uv run`"
    )


def session_warnings(spark: SparkSession, *, reused: bool = True) -> list[str]:
    """Settings of a session that can make runs differ between machines.

    Args:
        spark: The session.
        reused: Whether the session was created outside the testkit, so its
            Python workers were configured by someone else.

    Returns:
        A warning if the effective session time zone is not UTC, since Spark
        parses and renders timestamps in it and, unless it is set, it follows
        the machine; and, for a reused session, if its Python workers may not
        run the driver's interpreter.
    """
    warnings: list[str] = []
    zone = effective_time_zone(spark)
    if zone and not is_utc(zone):
        warnings.append(
            f"the Spark session time zone is {zone}, not UTC: timestamp parsing and "
            "formatting can differ between machines; set spark.sql.session.timeZone "
            "to UTC in your session"
        )
    if reused:
        worker = python_worker_warning(spark)
        if worker:
            warnings.append(worker)
    return warnings


def output_location(storage: Storage, ref: str) -> str:
    """URI of an output reference, ``name`` or ``name/sub/path``, in a run.

    A sub-path lies inside the named output's run-scoped location, in either
    storage mode.
    """
    name, _, subpath = ref.partition("/")
    base = storage.output_uri(name).rstrip("/")
    return f"{base}/{subpath}" if subpath else base


def _tail(text: str, lines: int = LOG_TAIL_LINES) -> str:
    return "\n".join(text.splitlines()[-lines:])


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "-", name).strip("-")[:40] or "scenario"


def _first_line(exc: BaseException) -> str:
    lines = [line.strip() for line in str(exc).splitlines() if line.strip()]
    text = lines[0] if lines else ""
    # Py4J leads with "An error occurred while calling o64.parquet."; the
    # Java exception is on the next line.
    if text.startswith("An error occurred while calling") and len(lines) > 1:
        text = f"{text} {lines[1]}"
    return f"{type(exc).__name__}: {text}"


class LitmusRunner:
    """Runs scenarios on one shared local Spark session.

    Pass ``spark`` to run on a session you manage; otherwise the runner uses
    the running session or starts one (see ``overture_testkit.session``).
    Call ``close`` when done, to stop a session the runner started.
    """

    def __init__(
        self, config: RunnerConfig | None = None, spark: SparkSession | None = None
    ) -> None:
        self.config = config or RunnerConfig()
        self._explicit = spark
        self._handle: SessionHandle | None = None

    @property
    def session_handle(self) -> SessionHandle | None:
        """The session in use, once a scenario has needed one."""
        return self._handle

    def spark(self) -> SparkSession:
        """The session scenarios run on, starting it if needed.

        Raises:
            SetupError: If no usable session can be found or started.
        """
        if self._handle is None or not is_alive(self._handle.spark):
            self._handle = get_session(self._explicit, offline=self.config.offline)
        return self._handle.spark

    def close(self) -> None:
        """Stop the session if this runner started it."""
        if self._handle is not None and self._handle.owned:
            stop_built_session()
        self._handle = None

    def run_paths(self, paths: Sequence[Path | str]) -> RunReport:
        """Find and run every scenario under *paths*.

        Args:
            paths: Scenario files or directories to search.

        Returns:
            The report; invalid paths and scenarios are reported as errors.
        """
        started = time.perf_counter()
        report = RunReport(update=self.config.update)
        try:
            files = find_scenarios([Path(p) for p in paths])
        except ScenarioError as exc:
            report.scenarios.append(self._error_result(exc.path, exc, "scenario"))
            files = []
        for path in files:
            report.scenarios.append(self.run(path))
        report.seconds = time.perf_counter() - started
        return report

    def _error_result(
        self, path: str | Path, exc: BaseException, kind: ErrorKind
    ) -> ScenarioResult:
        return ScenarioResult(
            name=Path(path).name,
            path=str(path),
            storage=self.config.storage or "local",
            status="error",
            error=str(exc),
            error_kind=kind,
        )

    def run(self, scenario: Scenario | Path | str) -> ScenarioResult:
        """Run one scenario.

        Args:
            scenario: A loaded scenario, or the path of a scenario file.

        Returns:
            The outcome; this method does not raise for scenario problems.
        """
        started = time.perf_counter()
        if not isinstance(scenario, Scenario):
            try:
                scenario = load_scenario(scenario)
            except ScenarioError as exc:
                result = self._error_result(scenario, exc, "scenario")
                result.seconds = time.perf_counter() - started
                return result
        mode: StorageMode = self.config.storage or scenario.storage
        result = ScenarioResult(
            name=scenario.name, path=str(scenario.path), storage=mode
        )
        run_dir: Path | None = None
        guard = SocketGuard()
        try:
            check_size(scenario.directory, self.config.max_scenario_bytes)
            fixtures = resolve_fixtures(scenario.directory, scenario.fixtures)
            run_dir = self._make_run_dir(scenario)
            with hermetic_environment(), self._guarded(guard):
                session_started = time.perf_counter()
                spark = self.spark()
                result.session_seconds = time.perf_counter() - session_started
                result.session_source = self._handle.source if self._handle else None
                result.warnings.extend(
                    session_warnings(spark, reused=result.session_source != "built")
                )
                setup_started = time.perf_counter()
                storage = make_storage(mode, run_dir, uuid.uuid4().hex[:12])
                try:
                    with (
                        hermetic_environment(storage.environment()),
                        hadoop_overrides(spark, storage.hadoop_settings()),
                    ):
                        storage.stage(
                            list(
                                {f.relative_root: f for f in fixtures.values()}.values()
                            )
                        )
                        result.setup_seconds = time.perf_counter() - setup_started
                        self._run_stages(spark, scenario, storage, result)
                        for name, expectation in scenario.expect.items():
                            result.outputs.append(
                                self._check_output(
                                    spark,
                                    scenario,
                                    expectation,
                                    output_location(storage, name),
                                )
                            )
                    if self.config.keep:
                        storage.keep()
                finally:
                    storage.close()
            self._finish(result)
        except Exception as exc:
            self._record_error(result, exc)
        finally:
            result.blocked = list(guard.blocked)
            if result.blocked and result.ok:
                result.status = "failed"
                result.error_kind = "network"
                result.error = "the run tried to reach the network: " + ", ".join(
                    result.blocked
                )
            if run_dir is not None:
                if self.config.keep:
                    result.run_dir = str(run_dir)
                    self._write_logs(run_dir, result)
                else:
                    remove_tree(run_dir)
            result.seconds = time.perf_counter() - started
        return result

    @contextlib.contextmanager
    def _guarded(self, guard: SocketGuard) -> Generator[None, None, None]:
        if self.config.block_network:
            with guard:
                yield
        else:
            yield

    def _make_run_dir(self, scenario: Scenario) -> Path:
        root = self.config.run_root
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
        return Path(
            tempfile.mkdtemp(prefix=f"litmus-{_slug(scenario.name)}-", dir=root)
        ).resolve()

    def _write_logs(self, run_dir: Path, result: ScenarioResult) -> None:
        logs = run_dir / "logs"
        logs.mkdir(exist_ok=True)
        for stage in result.stages:
            (logs / f"{stage.id}.log").write_text(stage.log, encoding="utf-8")
        (run_dir / "result.json").write_text(
            json.dumps(result.to_dict(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    def _finish(self, result: ScenarioResult) -> None:
        statuses = {output.status for output in result.outputs}
        if "mismatch" in statuses:
            result.status = "mismatch"
            mismatched = [o.name for o in result.outputs if o.status == "mismatch"]
            result.error = f"outputs differ from goldens: {', '.join(mismatched)}"
            result.error_kind = "golden"
        elif statuses & {"created", "updated"}:
            result.status = "updated"
        else:
            result.status = "passed"

    def _record_error(self, result: ScenarioResult, exc: Exception) -> None:
        kind: ErrorKind
        status: str = "error"
        if isinstance(exc, ScenarioError):
            kind = "scenario"
        elif isinstance(exc, FixtureError):
            kind = "fixture"
        elif isinstance(exc, SetupError):
            kind = "setup"
        elif isinstance(exc, StageFailedError):
            kind, status = "stage", "failed"
        elif isinstance(exc, GoldenError):
            kind, status = "golden", "failed"
        elif isinstance(exc, NetworkBlockedError):
            kind, status = "network", "failed"
        else:
            kind, status = "internal", "failed"
        result.status = "error" if status == "error" else "failed"
        result.error_kind = kind
        message = str(exc) if isinstance(exc, LitmusError) else _first_line(exc)
        if isinstance(exc, StageFailedError) and exc.traceback_lines:
            message += "\n" + "\n".join(exc.traceback_lines[-15:])
        if isinstance(exc, StageFailedError) and exc.log:
            message += "\njob output (tail):\n" + exc.log
        result.error = message
        result.exception = exc

    def _resolve(
        self,
        value: object,
        storage: Storage,
        resolved: dict[str, dict[str, object]],
        outputs: dict[str, str],
    ) -> object:
        if isinstance(value, FixtureBinding):
            return storage.fixture_uri(value.path)
        if isinstance(value, OutputBinding):
            uri = output_location(storage, value.ref)
            outputs[value.ref] = uri
            return uri
        if isinstance(value, StageBinding):
            return copy.deepcopy(resolved[value.stage][value.param])
        if isinstance(value, list):
            return [self._resolve(item, storage, resolved, outputs) for item in value]
        if isinstance(value, dict):
            return {
                key: self._resolve(item, storage, resolved, outputs)
                for key, item in value.items()
            }
        return value

    def _run_stages(
        self,
        spark: SparkSession,
        scenario: Scenario,
        storage: Storage,
        result: ScenarioResult,
    ) -> dict[str, str]:
        resolved: dict[str, dict[str, object]] = {}
        outputs: dict[str, str] = {}
        for stage in scenario.stages:
            params = {
                name: self._resolve(value, storage, resolved, outputs)
                for name, value in stage.params.items()
            }
            resolved[stage.id] = params
            stage_result = StageResult(id=stage.id, job=stage.job, params=params)
            result.stages.append(stage_result)
            self._run_stage(spark, stage, params, stage_result)
        return outputs

    def _run_stage(
        self,
        spark: SparkSession,
        stage: Stage,
        params: dict[str, object],
        stage_result: StageResult,
    ) -> None:
        buffer = io.StringIO()
        started = time.perf_counter()
        try:
            try:
                cls = load_job_class(stage.job)
            except Exception as exc:
                raise StageFailedError(
                    stage.id, stage.job, f"cannot import job: {exc}"
                ) from exc
            job: Any = cls()
            inject_session(job, spark)
            with contextlib.redirect_stdout(buffer):
                try:
                    outcome = job.run(params)
                except Exception as exc:
                    raise StageFailedError(
                        stage.id,
                        stage.job,
                        f"run() raised {_first_line(exc)}",
                        log=_tail(buffer.getvalue()),
                    ) from exc
            if not job_succeeded(outcome):
                cause = getattr(outcome, "exception", None)
                reason = (
                    _first_line(cause)
                    if isinstance(cause, BaseException)
                    else "unsuccessful JobResult"
                )
                error = StageFailedError(
                    stage.id,
                    stage.job,
                    reason,
                    traceback_lines=list(
                        getattr(outcome, "exception_traceback", None) or []
                    ),
                    log=_tail(buffer.getvalue()),
                )
                if isinstance(cause, BaseException):
                    raise error from cause
                raise error
        except StageFailedError as exc:
            stage_result.status = "failed"
            stage_result.error = str(exc)
            raise
        finally:
            stage_result.seconds = time.perf_counter() - started
            stage_result.log = buffer.getvalue()

    def _check_output(
        self,
        spark: SparkSession,
        scenario: Scenario,
        expectation: Expectation,
        uri: str,
    ) -> OutputResult:
        from overture_spark.hadoop_fs import to_s3a

        name = expectation.output
        started = time.perf_counter()
        try:
            df = (
                spark.read.format(expectation.format)
                .options(**expectation.options)
                .load(to_s3a(uri))
            )
        except Exception as exc:
            raise GoldenError(
                f"output {name!r}: cannot read {uri} as {expectation.format}: {_first_line(exc)}"
            ) from exc
        columns = set(df.columns)
        listed = {
            "key": expectation.key,
            "ignore": expectation.ignore,
            "mask": expectation.mask,
            "geometry": expectation.geometry,
            "sort_arrays": ()
            if isinstance(expectation.sort_arrays, bool)
            else expectation.sort_arrays,
        }
        for setting, names in listed.items():
            for column in names:
                if column not in columns:
                    raise GoldenError(
                        f"output {name!r}: expect.{name}.{setting} names column "
                        f"{column!r}, which the output does not have (columns: "
                        f"{', '.join(sorted(columns))})"
                    )
        if expectation.ignore:
            df = df.drop(*expectation.ignore)
        schema = json.loads(df.schema.json())
        cap = expectation.max_rows or self.config.max_golden_rows
        collected = df.limit(cap + 1).collect()
        if len(collected) > cap:
            raise GoldenError(
                f"output {name!r} has more than {cap} rows, the golden row cap: "
                f"shrink the fixture or raise expect.{name}.max_rows"
            )
        options = NormalizeOptions(
            float_precision=expectation.float_precision,
            wkt_precision=expectation.wkt_precision,
            geometry=frozenset(expectation.geometry) | detect_geometry_columns(schema),
            mask=frozenset(expectation.mask),
            sort_arrays=(
                expectation.sort_arrays
                if isinstance(expectation.sort_arrays, bool)
                else frozenset(expectation.sort_arrays)
            ),
        )
        try:
            rows = sort_rows(
                normalize_rows(
                    (row.asDict(recursive=True) for row in collected), schema, options
                ),
                expectation.key,
            )
        except ValueError as exc:
            raise GoldenError(f"output {name!r}: {exc}") from exc
        snapshot = schema_snapshot(schema)
        check_unique_keys(rows, expectation.key, f"output {name!r}")
        goldens_dir = scenario.goldens_dir
        status: OutputStatus
        diff: GoldenDiff | None = None
        if self.config.update:
            existed = all(path.is_file() for path in golden_paths(goldens_dir, name))
            if existed:
                # Diff against the old goldens only to report what changed.
                with contextlib.suppress(GoldenError):
                    old_schema, old_rows = read_golden(goldens_dir, name)
                    diff = compare_output(
                        name, old_schema, old_rows, snapshot, rows, expectation.key
                    )
            changed = write_golden(goldens_dir, name, snapshot, rows)
            status = (
                "created" if not existed else ("updated" if changed else "unchanged")
            )
        else:
            expected_schema, expected_rows = read_golden(goldens_dir, name)
            diff = compare_output(
                name, expected_schema, expected_rows, snapshot, rows, expectation.key
            )
            status = "matched" if diff.matches else "mismatch"
        return OutputResult(
            name=name,
            uri=uri,
            rows=len(rows),
            seconds=time.perf_counter() - started,
            status=status,
            diff=diff,
        )

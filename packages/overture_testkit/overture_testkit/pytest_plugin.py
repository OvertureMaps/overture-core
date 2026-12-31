"""pytest plugin: collect ``*.litmus.yaml`` scenarios as tests.

Installed as the ``litmus`` ``pytest11`` entry point, so any pytest run in an
environment with overture-testkit collects scenario files under its test
paths. Each scenario becomes one test, marked ``litmus``, that runs on the
session-scoped ``litmus_spark`` session.

``litmus_spark`` reuses an already-running Spark session, or starts one. A
project with its own session fixture can hand it over explicitly::

    @pytest.fixture(scope="session")
    def litmus_spark(spark):
        return spark

Options: ``--litmus-update`` rewrites goldens, ``--litmus-storage`` overrides
every scenario's storage mode, ``--litmus-keep`` keeps run directories,
``--litmus-online`` lets a new session download JVM dependencies, and
``--litmus-report`` writes a JSON report. The ``litmus_max_bytes`` and
``litmus_max_golden_rows`` ini options set the limits. A missing Java or
Spark installation fails the scenarios with a setup message; it never skips
them.
"""

from __future__ import annotations

import types
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from overture_testkit.errors import LitmusError, SetupError
from overture_testkit.fixtures import DEFAULT_MAX_SCENARIO_BYTES
from overture_testkit.hermetic import hermetic_environment
from overture_testkit.results import RunReport, ScenarioResult
from overture_testkit.runner import DEFAULT_MAX_GOLDEN_ROWS, LitmusRunner, RunnerConfig
from overture_testkit.scenario import (
    STORAGE_MODES,
    Scenario,
    is_scenario_file,
    is_storage_mode,
    load_scenario,
)
from overture_testkit.session import get_session, stop_built_session

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

RESULTS_KEY = pytest.StashKey[list[ScenarioResult]]()
"""Where the plugin collects scenario results on ``config.stash``."""


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register the plugin's command-line and ini options."""
    group = parser.getgroup("litmus", "Litmus Spark scenarios")
    group.addoption(
        "--litmus-update",
        action="store_true",
        default=False,
        help="rewrite Litmus goldens instead of comparing with them",
    )
    group.addoption(
        "--litmus-storage",
        choices=STORAGE_MODES,
        default=None,
        help="storage mode for every Litmus scenario (default: each scenario's own)",
    )
    group.addoption(
        "--litmus-keep",
        action="store_true",
        default=False,
        help="keep Litmus run directories and outputs for inspection",
    )
    group.addoption(
        "--litmus-online",
        action="store_true",
        default=False,
        help="let a Spark session Litmus starts download missing JVM dependencies",
    )
    group.addoption(
        "--litmus-report",
        default=None,
        help="write a Litmus JSON report to this file",
    )
    parser.addini(
        "litmus_max_bytes",
        "size limit of a Litmus scenario directory in bytes",
        default=str(DEFAULT_MAX_SCENARIO_BYTES),
    )
    parser.addini(
        "litmus_max_golden_rows",
        "row cap of a Litmus expected output",
        default=str(DEFAULT_MAX_GOLDEN_ROWS),
    )


def pytest_configure(config: pytest.Config) -> None:
    """Register the ``litmus`` marker and the results store."""
    config.addinivalue_line(
        "markers", "litmus: a Litmus Spark scenario collected from a *.litmus.yaml file"
    )
    config.stash[RESULTS_KEY] = []


def pytest_collect_file(
    file_path: Path, parent: pytest.Collector
) -> pytest.Collector | None:
    """Collect ``*.litmus.yaml`` files."""
    if is_scenario_file(file_path):
        return LitmusFile.from_parent(parent, path=file_path)
    return None


class LitmusFile(pytest.Module):
    """A scenario file; collects one test for its scenario.

    It is a ``pytest.Module`` backed by an empty module object, not an
    imported one, so module-scoped fixtures (including autouse ones from a
    project's conftest) work for scenario tests.
    """

    def _getobj(self) -> types.ModuleType:
        module = types.ModuleType(f"litmus_scenario_{self.path.stem.replace('.', '_')}")
        module.__file__ = str(self.path)
        return module

    def collect(self) -> Iterator[pytest.Item]:
        """Load the scenario and yield its test.

        Raises:
            ScenarioError: If the scenario is invalid; reported as a
                collection error.
        """
        scenario = load_scenario(self.path)
        item = LitmusItem.from_parent(
            self, name=scenario.name, callobj=_scenario_test(scenario)
        )
        item.add_marker(pytest.mark.litmus)
        yield item

    def repr_failure(self, excinfo: pytest.ExceptionInfo[BaseException]) -> str | Any:
        """Show the validation message alone for invalid scenarios."""
        if isinstance(excinfo.value, LitmusError):
            return str(excinfo.value)
        return super().repr_failure(excinfo)


class LitmusItem(pytest.Function):
    """One scenario run as a test."""

    def reportinfo(self) -> tuple[Path, int | None, str]:
        """Report the scenario file as the test's location."""
        return self.path, None, f"litmus: {self.name}"


def _scenario_test(scenario: Scenario) -> Callable[..., None]:
    def litmus_scenario(
        litmus_runner: LitmusRunner, request: pytest.FixtureRequest
    ) -> None:
        result = litmus_runner.run(scenario)
        request.config.stash[RESULTS_KEY].append(result)
        request.node.user_properties.append(
            ("litmus_seconds", round(result.seconds, 3))
        )
        if not result.ok:
            pytest.fail(result.summary(), pytrace=False)

    litmus_scenario.__doc__ = scenario.description or f"Litmus scenario {scenario.name}"
    return litmus_scenario


def _positive_int(config: pytest.Config, name: str) -> int:
    raw = config.getini(name)
    try:
        value = int(str(raw))
    except ValueError:
        value = 0
    if value < 1:
        raise pytest.UsageError(f"{name} must be a positive integer, got {raw!r}")
    return value


@pytest.fixture(scope="session")
def litmus_config(request: pytest.FixtureRequest) -> RunnerConfig:
    """Runner settings from the command line and ini options."""
    config = request.config
    storage = config.getoption("litmus_storage")
    return RunnerConfig(
        update=bool(config.getoption("litmus_update")),
        storage=storage if is_storage_mode(storage) else None,
        keep=bool(config.getoption("litmus_keep")),
        offline=not config.getoption("litmus_online"),
        max_scenario_bytes=_positive_int(config, "litmus_max_bytes"),
        max_golden_rows=_positive_int(config, "litmus_max_golden_rows"),
    )


@pytest.fixture(scope="session")
def litmus_spark(litmus_config: RunnerConfig) -> Iterator[SparkSession]:
    """The Spark session scenarios run on.

    Reuses a running session, or starts a local Sedona session that is
    stopped at the end of the test session. Override this fixture to pass
    your own session.
    """
    try:
        with hermetic_environment():
            handle = get_session(offline=litmus_config.offline)
    except SetupError as exc:
        pytest.fail(f"Litmus setup failed: {exc}", pytrace=False)
    yield handle.spark
    if handle.owned:
        stop_built_session()


@pytest.fixture(scope="session")
def litmus_runner(
    litmus_config: RunnerConfig, litmus_spark: SparkSession
) -> LitmusRunner:
    """The runner every scenario test uses, on ``litmus_spark``."""
    return LitmusRunner(litmus_config, spark=litmus_spark)


def pytest_terminal_summary(
    terminalreporter: Any, exitstatus: int, config: pytest.Config
) -> None:
    """Print each scenario's timings, and write the JSON report if asked."""
    results = config.stash.get(RESULTS_KEY, [])
    if not results:
        return
    report = RunReport(
        scenarios=list(results),
        update=bool(config.getoption("litmus_update")),
        seconds=sum(result.seconds for result in results),
    )
    terminalreporter.section("litmus")
    for result in results:
        for line in result.summary(details=False).splitlines():
            terminalreporter.write_line(line)
    terminalreporter.write_line(report.summary_line())
    target = config.getoption("litmus_report")
    if target:
        report.write_json(Path(target))
        terminalreporter.write_line(f"litmus report written to {target}")

"""Run production Spark jobs locally on tiny fixtures and compare with goldens.

Litmus scenarios (``*.litmus.yaml``) run job classes in process with
``run(params)`` on one shared local Sedona session, bind inputs to committed
fixtures and outputs to run-scoped locations, and compare normalized outputs
with committed goldens. Runs are hermetic: credentials are cleared, Python can
only reach loopback, and S3 is an in-process endpoint on loopback.

Use the ``litmus`` command, the pytest plugin, or ``LitmusRunner`` directly::

    from overture_testkit import LitmusRunner, RunnerConfig

    runner = LitmusRunner(RunnerConfig(), spark=my_session)
    result = runner.run("scenarios/merge.litmus.yaml")
    assert result.ok, result.summary()
"""

from overture_testkit.errors import (
    FixtureError,
    GoldenError,
    LitmusError,
    NetworkBlockedError,
    ScenarioError,
    SetupError,
    StageFailedError,
)
from overture_testkit.results import RunReport, ScenarioResult
from overture_testkit.runner import LitmusRunner, RunnerConfig
from overture_testkit.scenario import Scenario, load_scenario
from overture_testkit.session import get_session

__all__ = [
    "FixtureError",
    "GoldenError",
    "LitmusError",
    "LitmusRunner",
    "NetworkBlockedError",
    "RunReport",
    "RunnerConfig",
    "Scenario",
    "ScenarioError",
    "ScenarioResult",
    "SetupError",
    "StageFailedError",
    "get_session",
    "load_scenario",
]

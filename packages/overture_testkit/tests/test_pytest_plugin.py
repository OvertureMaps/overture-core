import json

import pytest

from overture_testkit import pytest_plugin
from overture_testkit.errors import SetupError
from overture_testkit.session import SessionHandle

from .fakes import FakeSpark

SCENARIO = """
version: 1
name: plugin-fake
description: Runs a fake job.
stages:
  - id: make
    job: tests.fakes:RowsJob
    params: {input_uri: "fixture:fixtures/points", output_uri: "output:made"}
expect:
  made: {key: id}
"""

FAKE_SESSION_CONFTEST = """
import pytest

from tests.fakes import FakeSpark


@pytest.fixture(scope="session")
def litmus_spark():
    return FakeSpark()
"""

PROVENANCE = json.dumps({"synthetic": True, "license": "CC0-1.0", "tool": "tests"})


@pytest.fixture
def project(pytester):
    pytester.makepyfile(conftest=FAKE_SESSION_CONFTEST)
    scenario_dir = pytester.mkdir("litmus")
    (scenario_dir / "merge.litmus.yaml").write_text(SCENARIO)
    fixture = scenario_dir / "fixtures" / "points"
    fixture.mkdir(parents=True)
    (fixture / "litmus.json").write_text(PROVENANCE)
    (fixture / "part-0.json").write_text("{}")
    return pytester


def test_scenarios_are_collected_marked_and_updated(project):
    result = project.runpytest("--collect-only", "-q", "-m", "litmus")
    result.stdout.fnmatch_lines(["litmus/merge.litmus.yaml::plugin-fake"])
    assert (
        project.runpytest("-m", "not litmus").ret == pytest.ExitCode.NO_TESTS_COLLECTED
    )

    result = project.runpytest("--litmus-update", "-p", "no:cacheprovider")
    result.assert_outcomes(passed=1)
    result.stdout.fnmatch_lines(
        [
            "*= litmus =*",
            "UPDATED plugin-fake [[]local[]] *",
            "  stage make tests.fakes:RowsJob *",
            "  output made created 1 rows *",
            "litmus: 1 updated in *",
        ]
    )
    golden = project.path / "litmus" / "goldens" / "made.jsonl"
    assert golden.read_text() == '{"id":1,"name":"a"}\n'

    report = project.path / "report.json"
    result = project.runpytest(
        "--litmus-report", str(report), "--litmus-storage", "local"
    )
    result.assert_outcomes(passed=1)
    assert json.loads(report.read_text())["counts"] == {"passed": 1}

    golden.write_text('{"id":1,"name":"b"}\n')
    result = project.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        ["*MISMATCH plugin-fake*", '*~ id=1: name: "b" -> "a"*']
    )
    assert "Traceback" not in result.stdout.str()


def test_invalid_scenario_is_a_collection_error(pytester):
    pytester.mkdir("litmus")
    (pytester.path / "litmus" / "bad.litmus.yaml").write_text(
        "version: 3\nname: x\nstages: [{id: a, job: m:C}]\n"
    )
    result = pytester.runpytest()
    assert result.ret == pytest.ExitCode.INTERRUPTED
    result.stdout.fnmatch_lines(["*bad.litmus.yaml: version: must be 1, got 3*"])


def test_other_collection_errors_keep_the_traceback(pytester, monkeypatch):
    def broken(path):
        raise RuntimeError("loader bug")

    monkeypatch.setattr(pytest_plugin, "load_scenario", broken)
    (pytester.path / "x.litmus.yaml").write_text("version: 1\n")
    result = pytester.runpytest()
    result.stdout.fnmatch_lines(["*RuntimeError: loader bug*"])


def test_setup_failure_fails_instead_of_skipping(project, monkeypatch):
    (project.path / "conftest.py").unlink()

    def broken(offline):
        raise SetupError("Java is not installed")

    monkeypatch.setattr(pytest_plugin, "get_session", broken)
    result = project.runpytest()
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*Litmus setup failed: Java is not installed*"])


def test_default_session_fixture_stops_only_sessions_it_built(project, monkeypatch):
    (project.path / "conftest.py").unlink()
    stopped = []
    offline_flags = []
    spark = FakeSpark()

    def built(offline):
        offline_flags.append(offline)
        return SessionHandle(spark, "built", 0.0)  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(pytest_plugin, "get_session", built)
    monkeypatch.setattr(
        pytest_plugin, "stop_built_session", lambda: stopped.append(True)
    )
    project.runpytest(
        "--litmus-update", "--litmus-online", "--litmus-keep"
    ).assert_outcomes(passed=1)
    assert stopped == [True]
    assert offline_flags == [False]

    monkeypatch.setattr(
        pytest_plugin,
        "get_session",
        lambda offline: SessionHandle(spark, "active", 0.0),  # ty: ignore[invalid-argument-type]
    )
    project.runpytest().assert_outcomes(passed=1)
    assert stopped == [True]


def test_module_scoped_autouse_fixtures_do_not_break_scenarios(project):
    project.makepyfile(
        conftest=FAKE_SESSION_CONFTEST
        + """

@pytest.fixture(scope="module", autouse=True)
def per_module():
    yield
"""
    )
    project.runpytest("--litmus-update").assert_outcomes(passed=1)


def test_invalid_ini_limits(project):
    project.makeini("[pytest]\nlitmus_max_bytes = 0\n")
    result = project.runpytest()
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*litmus_max_bytes must be a positive integer*"])
    project.makeini("[pytest]\nlitmus_max_golden_rows = many\n")
    result = project.runpytest()
    result.stdout.fnmatch_lines(["*litmus_max_golden_rows must be a positive integer*"])

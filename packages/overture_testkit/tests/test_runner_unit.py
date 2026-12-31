import json
import os
import sys
from pathlib import Path

import pytest

from overture_testkit import runner as runner_module
from overture_testkit import session as session_module
from overture_testkit.errors import SetupError, StageFailedError
from overture_testkit.runner import (
    LitmusRunner,
    RunnerConfig,
    inject_session,
    job_succeeded,
    load_job_class,
)
from overture_testkit.session import SessionHandle

from .fakes import EnvJob, FakeResult, FakeSpark, GuardProbeJob
from .helpers import write_fixture, write_scenario

TWO_STAGES = """
version: 1
name: fake-two-stages
stages:
  - id: make
    job: tests.fakes:RowsJob
    params:
      input_uri: fixture:fixtures/points
      output_uri: output:made
      rows: [{{id: 2, name: b}}, {{id: 1, name: a}}]
  - id: copy
    job: tests.fakes:CopyJob
    params:
      input_uri: stage:make.output_uri
      output_uri: output:copied
expect:
  made: {{key: id}}
  copied: {expect_copied}
"""


@pytest.fixture
def fake_spark(monkeypatch):
    spark = FakeSpark(hadoop={"fs.s3a.endpoint": "s3.example.com"})
    monkeypatch.setattr(
        runner_module,
        "get_session",
        lambda explicit, offline: SessionHandle(explicit or spark, "active", 0.01),  # ty: ignore[invalid-argument-type]
    )
    return spark


def scenario_dir(tmp_path, expect_copied="{key: id}", text=TWO_STAGES):
    write_fixture(tmp_path)
    return write_scenario(tmp_path, text.format(expect_copied=expect_copied))


def test_update_then_match_with_stage_bindings(tmp_path, fake_spark):
    path = scenario_dir(tmp_path)
    updated = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert updated.status == "updated", updated.summary()
    assert [o.status for o in updated.outputs] == ["created", "created"]
    golden = (tmp_path / "goldens" / "made.jsonl").read_text()
    assert golden == '{"id":1,"name":"a"}\n{"id":2,"name":"b"}\n'
    assert (tmp_path / "goldens" / "copied.jsonl").read_text() == golden
    make, copy = updated.stages
    assert str(make.params["input_uri"]).startswith("file://")
    assert str(make.params["input_uri"]).endswith("/data/fixtures/fixtures/points")
    assert copy.params["input_uri"] == make.params["output_uri"]
    assert "RowsJob params" in make.log

    again = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert [o.status for o in again.outputs] == ["unchanged", "unchanged"]
    assert again.status == "passed"

    result = LitmusRunner().run(path)
    assert result.status == "passed", result.summary()
    assert [o.status for o in result.outputs] == ["matched", "matched"]
    assert result.session_source == "active"
    assert fake_spark.hadoop.values == {"fs.s3a.endpoint": "s3.example.com"}


def test_mismatch_reports_keyed_diff_and_update_fixes_it(tmp_path, fake_spark):
    path = scenario_dir(tmp_path)
    LitmusRunner(RunnerConfig(update=True)).run(path)
    golden = tmp_path / "goldens" / "made.jsonl"
    golden.write_text('{"id":1,"name":"z"}\n{"id":3,"name":"c"}\n')
    result = LitmusRunner().run(path)
    assert result.status == "mismatch"
    assert result.error_kind == "golden"
    made = result.outputs[0]
    assert made.status == "mismatch"
    assert made.diff is not None
    assert made.diff.to_dict()["counts"] == {"added": 1, "removed": 1, "changed": 1}
    summary = result.summary()
    assert '~ id=1: name: "z" -> "a"' in summary
    assert "outputs differ from goldens: made" in summary

    fixed = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert fixed.status == "updated"
    assert fixed.outputs[0].status == "updated"
    assert fixed.outputs[0].diff is not None and not fixed.outputs[0].diff.matches
    assert LitmusRunner().run(path).status == "passed"


def test_missing_golden_fails_with_update_hint(tmp_path, fake_spark):
    result = LitmusRunner().run(scenario_dir(tmp_path))
    assert result.status == "failed"
    assert result.error_kind == "golden"
    assert "litmus update" in (result.error or "")


BUNDLE = """
version: 1
name: bundle
stages:
  - id: write
    job: tests.fakes:BundleJob
    params:
      output_base_uri: output:bundle
{data_param}
expect:
  bundle: {{}}
  bundle/data: {{key: id}}
"""


@pytest.mark.parametrize(
    "data_param",
    ["      output_data_uri: output:bundle/data", ""],
    ids=["bound", "unbound"],
)
def test_output_sub_paths_resolve_inside_their_output(tmp_path, fake_spark, data_param):
    path = write_scenario(tmp_path, BUNDLE.format(data_param=data_param))
    result = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert result.status == "updated", result.summary()
    params = result.stages[0].params
    base = str(params["output_base_uri"])
    assert base.startswith("file://") and base.endswith("/data/outputs/bundle")
    if data_param:
        assert params["output_data_uri"] == f"{base}/data"
    assert [(o.name, o.uri, o.rows) for o in result.outputs] == [
        ("bundle", base, 1),
        ("bundle/data", f"{base}/data", 2),
    ]
    goldens = tmp_path / "goldens"
    assert (goldens / "bundle.jsonl").read_text() == '{"status":"success"}\n'
    assert (goldens / "bundle" / "data.jsonl").read_text() == '{"id":1}\n{"id":2}\n'
    assert LitmusRunner().run(path).status == "passed"


def test_golden_problems(tmp_path, fake_spark):
    path = scenario_dir(tmp_path, expect_copied="{key: missing_column}")
    result = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert result.status == "failed"
    assert "expect.copied.key names column 'missing_column'" in (result.error or "")

    path = scenario_dir(tmp_path, expect_copied="{max_rows: 1}")
    result = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert "more than 1 rows" in (result.error or "")

    path = scenario_dir(tmp_path, expect_copied="{}")
    result = LitmusRunner(RunnerConfig(update=True, max_golden_rows=1)).run(path)
    assert "more than 1 rows" in (result.error or "")

    path = scenario_dir(tmp_path, expect_copied="{geometry: name}")
    result = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert "column 'name'" in (result.error or "")
    assert result.error_kind == "golden"


def test_update_tolerates_unreadable_old_goldens(tmp_path, fake_spark):
    path = scenario_dir(tmp_path)
    LitmusRunner(RunnerConfig(update=True)).run(path)
    (tmp_path / "goldens" / "made.jsonl").write_text('{"id":1}\n{"id":1}\n')
    result = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert result.status == "updated"
    assert result.outputs[0].diff is None


def test_ignore_drops_columns(tmp_path, fake_spark):
    path = scenario_dir(tmp_path, expect_copied="{key: id, ignore: name}")
    LitmusRunner(RunnerConfig(update=True)).run(path)
    assert (tmp_path / "goldens" / "copied.jsonl").read_text() == '{"id":1}\n{"id":2}\n'
    schema = json.loads((tmp_path / "goldens" / "copied.schema.json").read_text())
    assert [c["name"] for c in schema["columns"]] == ["id"]


@pytest.mark.parametrize(
    ("job", "message"),
    [
        ("tests.fakes:FailingJob", "ValueError: boom"),
        ("tests.fakes:RaisingJob", "run() raised RuntimeError: exploded"),
        ("tests.fakes:MethodResultJob", "unsuccessful JobResult"),
        ("tests.fakes:Missing", "cannot import job"),
        ("tests.fakes:NOT_A_CLASS", "is not a class"),
        ("tests.fakes:NoRun", "has no run(params) method"),
        ("tests.not_a_module:Job", "No module named"),
    ],
)
def test_stage_failures(tmp_path, fake_spark, job, message):
    write_fixture(tmp_path)
    path = write_scenario(
        tmp_path,
        f"""
        version: 1
        name: failing
        stages:
          - id: only
            job: {job}
            params: {{input_uri: "fixture:fixtures/points", output_uri: "output:o"}}
        """,
    )
    result = LitmusRunner().run(path)
    assert result.status == "failed"
    assert result.error_kind == "stage"
    assert message in (result.error or "")
    assert result.stages[0].status == "failed"
    assert isinstance(result.exception, StageFailedError)
    if job.endswith("FailingJob"):
        assert isinstance(result.exception.__cause__, ValueError)
        assert "Traceback" in (result.error or "")
        assert "about to fail" in (result.error or "")
    assert fake_spark.hadoop.values == {"fs.s3a.endpoint": "s3.example.com"}


def test_network_access_fails_the_scenario(tmp_path, fake_spark):
    write_fixture(tmp_path)
    path = write_scenario(
        tmp_path,
        """
        version: 1
        name: network
        stages:
          - id: only
            job: tests.fakes:NetworkJob
            params: {output_uri: "output:o"}
        """,
    )
    result = LitmusRunner().run(path)
    assert result.status == "failed"
    assert result.error_kind == "network"
    assert result.blocked == ["203.0.113.10:443"]
    assert "203.0.113.10:443" in result.summary()


def test_block_network_can_be_disabled(tmp_path, fake_spark):
    path = write_scenario(
        tmp_path,
        """
        version: 1
        name: probe
        stages:
          - id: only
            job: tests.fakes:GuardProbeJob
            params: {output_uri: "output:o"}
        """,
    )
    assert LitmusRunner().run(path).ok
    assert GuardProbeJob.guarded is True
    assert LitmusRunner(RunnerConfig(block_network=False)).run(path).ok
    assert GuardProbeJob.guarded is False


def test_jobs_see_no_real_credentials(tmp_path, fake_spark, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "real-key")
    monkeypatch.setenv("AWS_PROFILE", "prod")
    write_fixture(tmp_path)
    path = write_scenario(
        tmp_path,
        """
        version: 1
        name: env
        stages:
          - id: only
            job: tests.fakes:EnvJob
            params: {output_uri: "output:o"}
        """,
    )
    assert LitmusRunner().run(path).ok
    assert "AWS_ACCESS_KEY_ID" not in EnvJob.seen
    assert "AWS_PROFILE" not in EnvJob.seen
    assert EnvJob.seen["AWS_EC2_METADATA_DISABLED"] == "true"
    assert EnvJob.platform is not None
    import os

    assert os.environ["AWS_ACCESS_KEY_ID"] == "real-key"


def test_keep_and_run_root(tmp_path, fake_spark):
    path = scenario_dir(tmp_path / "scenario")
    runs = tmp_path / "runs"
    result = LitmusRunner(RunnerConfig(update=True, keep=True, run_root=runs)).run(path)
    assert result.run_dir is not None
    run_dir = Path(result.run_dir)
    assert run_dir.parent == runs.resolve()
    assert (run_dir / "data" / "outputs" / "made" / "data.json").is_file()
    assert (run_dir / "logs" / "make.log").read_text().startswith("RowsJob params")
    assert json.loads((run_dir / "result.json").read_text())["status"] == "updated"
    LitmusRunner(RunnerConfig(update=True, run_root=runs)).run(path)
    assert [p.name for p in runs.iterdir()] == [run_dir.name]


def test_invalid_inputs_become_error_results(tmp_path, fake_spark):
    bad = write_scenario(tmp_path / "bad", "version: 2\nname: x\nstages: []\n")
    result = LitmusRunner().run(bad)
    assert result.status == "error" and result.error_kind == "scenario"
    assert result.name == bad.name

    write_fixture(tmp_path / "noprovenance", provenance=False)
    no_provenance = write_scenario(
        tmp_path / "noprovenance",
        """
        version: 1
        name: x
        stages: [{id: a, job: m:C, params: {p: "fixture:fixtures/points"}}]
        """,
    )
    result = LitmusRunner().run(no_provenance)
    assert result.status == "error" and result.error_kind == "fixture"

    big = scenario_dir(tmp_path / "big")
    (tmp_path / "big" / "fixtures" / "points" / "huge.bin").write_bytes(b"x" * 4096)
    result = LitmusRunner(RunnerConfig(max_scenario_bytes=1024)).run(big)
    assert result.status == "error" and result.error_kind == "fixture"
    assert "limit" in (result.error or "")


def test_setup_errors_are_reported(tmp_path, monkeypatch):
    def broken(explicit, offline):
        raise SetupError("no java")

    monkeypatch.setattr(runner_module, "get_session", broken)
    result = LitmusRunner().run(scenario_dir(tmp_path))
    assert result.status == "error"
    assert result.error_kind == "setup"
    assert result.session_source is None


def test_internal_errors_are_reported(tmp_path, fake_spark, monkeypatch):
    def broken(*args, **kwargs):
        raise KeyError("surprise")

    monkeypatch.setattr(runner_module, "compare_output", broken)
    path = scenario_dir(tmp_path)
    LitmusRunner(RunnerConfig(update=True)).run(path)
    result = LitmusRunner().run(path)
    assert result.status == "failed"
    assert result.error_kind == "internal"
    assert "KeyError" in (result.error or "")


def test_run_paths_reports_every_scenario(tmp_path, fake_spark):
    scenario_dir(tmp_path / "one")
    write_scenario(tmp_path / "two", "version: 1\n")
    report = LitmusRunner(RunnerConfig(update=True)).run_paths([tmp_path])
    assert [r.status for r in report.scenarios] == ["updated", "error"]
    assert report.exit_code == 2
    missing = LitmusRunner().run_paths([tmp_path / "nope"])
    assert missing.scenarios[0].error_kind == "scenario"


def test_closing_a_runner_leaves_a_session_it_did_not_start(monkeypatch):
    spark = FakeSpark()
    monkeypatch.setattr(session_module, "_built", spark)
    monkeypatch.setattr(session_module, "active_session", lambda: spark)
    runner = LitmusRunner()
    assert runner.spark() is spark
    assert runner.session_handle is not None
    assert runner.session_handle.source == "active"
    runner.close()
    assert spark._sc._jsc is not None


def test_runner_reuses_its_session_and_close(monkeypatch):
    calls = []
    spark = FakeSpark()

    def fake_get_session(explicit, offline):
        calls.append((explicit, offline))
        return SessionHandle(spark, "built", 0.0)  # ty: ignore[invalid-argument-type]

    stopped = []
    monkeypatch.setattr(runner_module, "get_session", fake_get_session)
    monkeypatch.setattr(
        runner_module, "stop_built_session", lambda: stopped.append(True)
    )
    runner = LitmusRunner(RunnerConfig(offline=False))
    assert runner.spark() is spark
    assert runner.spark() is spark
    assert calls == [(None, False)]
    assert runner.session_handle is not None
    runner.close()
    assert stopped == [True]
    assert runner.session_handle is None
    runner.close()
    assert stopped == [True]


def test_first_line_includes_the_java_exception():
    error = RuntimeError(
        "An error occurred while calling o64.parquet.\n: java.net.ConnectException: refused\n\tat x"
    )
    assert runner_module._first_line(error) == (
        "RuntimeError: An error occurred while calling o64.parquet. "
        ": java.net.ConnectException: refused"
    )
    assert runner_module._first_line(ValueError()) == "ValueError: "


def test_non_utc_sessions_warn(tmp_path, monkeypatch):
    spark = FakeSpark(zone="America/New_York")
    monkeypatch.setattr(
        runner_module,
        "get_session",
        lambda explicit, offline: SessionHandle(spark, "active", 0.0),  # ty: ignore[invalid-argument-type]
    )
    result = LitmusRunner(RunnerConfig(update=True)).run(scenario_dir(tmp_path))
    assert result.ok
    assert result.warnings and "America/New_York" in result.warnings[0]
    assert (
        "  warning: the Spark session time zone is America/New_York" in result.summary()
    )
    assert runner_module.session_warnings(FakeSpark(zone="Etc/UTC")) == []  # ty: ignore[invalid-argument-type]


def test_unset_time_zone_warns_with_sparks_default():
    # Unset, Spark uses its default (the JVM's zone); conf.get(key, None)
    # would return None instead and hide it.
    unset = FakeSpark(zone=None, default_zone="America/New_York")
    warnings = runner_module.session_warnings(unset)  # ty: ignore[invalid-argument-type]
    assert len(warnings) == 1
    assert "time zone is America/New_York" in warnings[0]
    utc_default = FakeSpark(zone=None, default_zone="Etc/UTC")
    assert runner_module.session_warnings(utc_default) == []  # ty: ignore[invalid-argument-type]


def test_unreadable_time_zone_does_not_warn(monkeypatch):
    spark = FakeSpark()

    def broken(key, *args):
        raise RuntimeError("no conf")

    monkeypatch.setattr(spark.conf, "get", broken)
    assert runner_module.effective_time_zone(spark) is None  # ty: ignore[invalid-argument-type]
    assert runner_module.session_warnings(spark) == []  # ty: ignore[invalid-argument-type]


def executable(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\n")
    path.chmod(0o755)
    return path


def test_same_interpreter_follows_symlinks_within_one_venv(tmp_path):
    base = executable(tmp_path / "base" / "bin" / "python3.11")
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "pyvenv.cfg").write_text("home = base\n")
    (venv / "bin" / "python").symlink_to(base)
    (venv / "bin" / "python3").symlink_to(venv / "bin" / "python")
    other = tmp_path / "other"
    (other / "bin").mkdir(parents=True)
    (other / "pyvenv.cfg").write_text("home = base\n")
    (other / "bin" / "python").symlink_to(base)
    driver = str(venv / "bin" / "python")
    assert runner_module.same_interpreter(str(venv / "bin" / "python3"), driver)
    # One file, but outside the venv or in another venv: different packages.
    assert not runner_module.same_interpreter(str(base), driver)
    assert not runner_module.same_interpreter(str(other / "bin" / "python"), driver)
    assert not runner_module.same_interpreter("no-such-python-litmus", driver)


def test_python_worker_warning(tmp_path, monkeypatch):
    other = executable(tmp_path / "bin" / "python3")
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    spark = FakeSpark(python_exec="python3")
    warning = runner_module.python_worker_warning(spark)  # ty: ignore[invalid-argument-type]
    assert warning is not None
    assert f"workers run python3 ({os.path.realpath(other)})" in warning
    assert sys.executable in warning
    assert "PYSPARK_PYTHON" in warning and "uv run" in warning
    missing = FakeSpark(python_exec="python3.99")
    assert "(not found on PATH)" in (runner_module.python_worker_warning(missing) or "")  # ty: ignore[invalid-argument-type]
    assert runner_module.python_worker_warning(FakeSpark()) is None  # ty: ignore[invalid-argument-type]
    spark.sparkContext.pythonExec = None
    assert runner_module.python_worker_warning(spark) is None  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize(
    ("source", "warned"), [("active", True), ("explicit", True), ("built", False)]
)
def test_python_worker_warning_only_for_reused_sessions(
    tmp_path, monkeypatch, source, warned
):
    spark = FakeSpark(python_exec="python3.99")
    monkeypatch.setattr(
        runner_module,
        "get_session",
        lambda explicit, offline: SessionHandle(spark, source, 0.0),  # ty: ignore[invalid-argument-type]
    )
    result = LitmusRunner(RunnerConfig(update=True)).run(scenario_dir(tmp_path))
    assert result.ok
    assert any("PYTHON_VERSION_MISMATCH" in w for w in result.warnings) is warned


def test_load_job_class_and_results():
    assert load_job_class("tests.fakes:RowsJob").__name__ == "RowsJob"
    assert job_succeeded(FakeResult(True))
    assert not job_succeeded(FakeResult(False))
    result = FakeResult(True)
    result.isSuccess = lambda: True
    assert job_succeeded(result)
    assert not job_succeeded(object())


def test_inject_session_sets_platform_only_when_unset():
    class Job:
        spark = None
        spark_platform = "glue"

    job = Job()
    spark = FakeSpark()
    inject_session(job, spark)  # ty: ignore[invalid-argument-type]
    assert job.spark is spark
    assert job.spark_platform == "glue"

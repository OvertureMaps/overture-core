import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from overture_testkit import LitmusRunner, RunnerConfig, StageFailedError
from overture_testkit.runner import session_warnings
from overture_testkit.session import CACHE_DIR_ENV, cache_dir

from .helpers import SYNTHETIC

pytestmark = pytest.mark.spark

PACKAGE_ROOT = Path(__file__).resolve().parents[1]

POINTS = """
version: 1
name: points
stages:
  - id: buffer
    job: tests.spark_jobs:PointsJob
    params:
      input_uri: fixture:fixtures/points
      output_uri: output:buffered
      test_area: "0,0,3,3"
      scale: {scale}
  - id: summary
    job: tests.spark_jobs:SummaryJob
    params:
      input_uri: stage:buffer.output_uri
      output_uri: output:summary
expect:
  buffered:
    key: id
    mask: updated
    geometry: wkb
    sort_arrays: [tags]
  summary:
    format: json
"""


def single_stage(job, storage="local", expect="{}"):
    return f"""
version: 1
name: {job.lower()}
storage: {storage}
stages:
  - id: only
    job: tests.spark_jobs:{job}
    params:
      input_uri: fixture:fixtures/points
      output_uri: output:out
expect:
  out: {expect}
"""


@pytest.fixture(scope="session")
def template(spark, tmp_path_factory):
    """A scenario directory with a committed-style parquet fixture."""
    root = tmp_path_factory.mktemp("template")
    fixture = root / "fixtures" / "points"
    spark.createDataFrame(
        [(i, f"place {i}", i / 3, ["b", "a"], float(i), float(i)) for i in range(5)],
        "id int, name string, score double, tags array<string>, x double, y double",
    ).selectExpr(
        "id", "name", "score", "tags", "ST_AsBinary(ST_Point(x, y)) AS geometry"
    ).coalesce(1).write.parquet(str(fixture))
    (fixture / "litmus.json").write_text(json.dumps(SYNTHETIC))
    # A copy of a real bundle: its own metadata.json, success and data/.
    bundle = root / "fixtures" / "bundle"
    shutil.copytree(fixture, bundle / "data")
    for name in ("litmus.json", "_SUCCESS", "._SUCCESS.crc"):
        (bundle / "data" / name).unlink(missing_ok=True)
    (bundle / "litmus.json").write_text(json.dumps(SYNTHETIC))
    (bundle / "metadata.json").write_text(
        json.dumps(
            {
                "bundle_type": "theme_stage",
                "status": "success",
                "run_id": "20261231T000000",
            }
        )
    )
    (bundle / "success").write_text("")
    return root


@pytest.fixture
def scenario(template, tmp_path):
    def make(text, name="scenario.litmus.yaml"):
        directory = tmp_path / "scenario"
        if not directory.exists():
            shutil.copytree(template, directory)
        path = directory / name
        path.write_text(text)
        return path

    return make


def hadoop_snapshot(spark):
    conf = spark._jsc.hadoopConfiguration()
    keys = [
        "fs.s3a.endpoint",
        "fs.s3a.access.key",
        "fs.s3a.aws.credentials.provider",
        "fs.s3a.impl.disable.cache",
        "fs.s3.impl",
        "fs.s3a.retry.limit",
    ]
    return {key: conf.getRaw(key) for key in keys}


def test_update_then_match_locally(spark, scenario):
    path = scenario(POINTS.format(scale=1))
    before = hadoop_snapshot(spark)
    runner = LitmusRunner(RunnerConfig(update=True))
    updated = runner.run(path)
    assert updated.status == "updated", updated.summary()
    assert updated.session_source == "active"
    assert [o.rows for o in updated.outputs] == [4, 1]
    rows = [
        json.loads(line) for line in (path.parent / "goldens" / "buffered.jsonl").open()
    ]
    assert [row["id"] for row in rows] == [0, 1, 2, 3]
    first = rows[0]
    assert first["geometry"].startswith("POLYGON ((0.5 0, 0.3535534 -0.3535534")
    assert first["wkb"] == "POINT (0 0)"
    assert first["name"] == "Place 0"
    assert first["tags"] == ["a", "b"]
    assert first["attrs"] == {"score": 0.0}
    assert first["updated"] == "<masked>"
    assert first["meta"] == {"seen": "2026-01-02T03:04:05Z", "day": "2026-01-02"}
    assert rows[1]["score"] == 0.333333
    schema = json.loads((path.parent / "goldens" / "buffered.schema.json").read_text())
    types = {c["name"]: c["type"] for c in schema["columns"]}
    assert types["geometry"] == "geometry"
    assert types["attrs"] == "map<string,double>"
    assert types["meta"] == "struct<seen:timestamp,day:date>"
    summary = (path.parent / "goldens" / "summary.jsonl").read_text()
    assert summary == '{"n":4,"total":2.0}\n'

    for _ in range(2):
        result = LitmusRunner().run(path)
        assert result.status == "passed", result.summary()
        assert all(stage.seconds > 0 for stage in result.stages)
    assert hadoop_snapshot(spark) == before


def test_s3_storage_matches_local_goldens(scenario):
    path = scenario(POINTS.format(scale=1))
    assert LitmusRunner(RunnerConfig(update=True)).run(path).ok
    result = LitmusRunner(RunnerConfig(storage="s3")).run(path)
    assert result.status == "passed", result.summary()
    assert result.storage == "s3"
    assert str(result.stages[0].params["input_uri"]).startswith(
        "s3://litmus-local/runs/"
    )


def test_boto3_reaches_only_the_loopback_endpoint(scenario):
    path = scenario(single_stage("Boto3ListingJob", storage="s3"))
    updated = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert updated.ok, updated.summary()
    golden = (path.parent / "goldens" / "out.jsonl").read_text()
    assert golden == '{"parquet_files":1,"success":true}\n'
    local = LitmusRunner(RunnerConfig(storage="local")).run(path)
    assert local.status == "failed"
    assert local.error_kind == "stage"


def test_mismatch_shows_keyed_diff_then_update_fixes_it(scenario):
    path = scenario(POINTS.format(scale=1))
    assert LitmusRunner(RunnerConfig(update=True)).run(path).ok
    path.write_text(POINTS.format(scale=2))
    result = LitmusRunner().run(path)
    assert result.status == "mismatch"
    buffered = result.outputs[0]
    assert buffered.status == "mismatch" and buffered.diff is not None
    assert [change.key for change in buffered.diff.changed] == [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]
    changed = buffered.diff.changed[0]
    assert set(changed.columns) == {"score", "sources"}
    assert [(p.path, p.golden, p.actual) for p in changed.paths] == [
        ("score", 0.333333, 0.666667),
        ("sources[1].score", 0.333333, 0.666667),
    ]
    text = result.summary()
    assert (
        "~ id=1: score: 0.333333 -> 0.666667; sources[1].score: 0.333333 -> 0.666667"
        in text
    )
    assert "output 'summary': 1 added, 1 removed" in text

    updated = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert updated.status == "updated"
    assert [o.status for o in updated.outputs] == ["updated", "updated"]
    assert LitmusRunner().run(path).status == "passed"


@pytest.mark.parametrize("storage", ["local", "s3"])
def test_bundle_shaped_fixture_with_success_marker(scenario, storage):
    text = POINTS.format(scale=1).replace(
        "fixture:fixtures/points", "fixture:fixtures/bundle/data"
    )
    path = scenario(text)
    result = LitmusRunner(RunnerConfig(update=True, storage=storage)).run(path)
    assert result.ok, result.summary()
    assert str(result.stages[0].params["input_uri"]).endswith("/fixtures/bundle/data")
    assert [o.rows for o in result.outputs] == [4, 1]


@pytest.mark.parametrize("storage", ["local", "s3"])
def test_jobs_can_read_a_bundle_fixtures_own_metadata(scenario, storage):
    path = scenario(
        """
version: 1
name: bundle-status
stages:
  - id: status
    job: tests.spark_jobs:BundleStatusJob
    params:
      bundle_uri: fixture:fixtures/bundle
      output_uri: output:status
expect:
  status: {}
"""
    )
    result = LitmusRunner(RunnerConfig(update=True, storage=storage)).run(path)
    assert result.ok, result.summary()
    golden = (path.parent / "goldens" / "status.jsonl").read_text()
    assert (
        golden
        == '{"bundle_type":"theme_stage","complete":true,"rows":5,"status":"success"}\n'
    )


@pytest.mark.parametrize("storage", ["local", "s3"])
def test_output_sub_paths_mirror_a_bundle(scenario, storage, tmp_path):
    path = scenario(
        """
version: 1
name: bundle-writer
stages:
  - id: write
    job: tests.spark_jobs:BundleWriterJob
    params:
      input_uri: fixture:fixtures/points
      output_base_uri: output:bundle
      output_data_uri: output:bundle/data
  - id: read
    job: tests.spark_jobs:SummaryJob
    params:
      input_uri: stage:write.output_data_uri
      output_uri: output:summary
expect:
  bundle/data: {key: id}
  summary: {format: json}
"""
    )
    config = RunnerConfig(
        update=True, storage=storage, keep=True, run_root=tmp_path / "runs"
    )
    result = LitmusRunner(config).run(path)
    assert result.ok, result.summary()
    params = result.stages[0].params
    assert params["output_data_uri"] == f"{params['output_base_uri']}/data"
    assert result.outputs[0].rows == 5
    golden = path.parent / "goldens" / "bundle" / "data.jsonl"
    assert golden.read_text().splitlines()[0] == '{"id":0,"name":"place 0","score":0.0}'
    run_dir = Path(result.run_dir or "")
    if storage == "s3":
        markers = list((run_dir / "s3").rglob("outputs/bundle/success"))
    else:
        markers = list((run_dir / "data" / "outputs" / "bundle").glob("success"))
    assert len(markers) == 1
    assert LitmusRunner(RunnerConfig(storage=storage)).run(path).status == "passed"


def test_failed_job_keeps_its_exception(scenario):
    result = LitmusRunner().run(scenario(single_stage("FailingJob")))
    assert result.status == "failed"
    assert isinstance(result.exception, StageFailedError)
    assert isinstance(result.exception.__cause__, ValueError)
    assert "ValueError: bad input" in (result.error or "")
    assert "checking input" in (result.error or "")
    assert any("Traceback" in line for line in result.exception.traceback_lines)


def test_outbound_connections_are_blocked(scenario):
    result = LitmusRunner().run(scenario(single_stage("OutboundJob")))
    assert result.status == "failed"
    assert result.blocked == ["203.0.113.10:443"]
    assert "NetworkBlockedError" in (result.error or "")


def test_hardcoded_s3_paths_fail_fast_without_aws(spark, scenario):
    before = hadoop_snapshot(spark)
    started = time.perf_counter()
    result = LitmusRunner().run(scenario(single_stage("HardcodedS3Job")))
    assert time.perf_counter() - started < 60
    assert result.status == "failed", result.summary()
    assert result.stages[0].status == "failed"
    assert "Connection refused" in (result.error or "")
    assert hadoop_snapshot(spark) == before
    s3 = LitmusRunner(RunnerConfig(storage="s3")).run(
        scenario(single_stage("HardcodedS3Job"))
    )
    assert s3.status == "failed"


def test_session_reuse_leaves_shared_settings_alone(spark, scenario):
    path = scenario(POINTS.format(scale=1))
    keys = [
        "spark.sql.shuffle.partitions",
        "spark.sql.session.timeZone",
        "spark.master",
    ]
    before = {key: spark.conf.get(key) for key in keys}
    assert LitmusRunner(RunnerConfig(update=True)).run(path).session_source == "active"
    explicit = LitmusRunner(spark=spark)
    result = explicit.run(path)
    assert result.ok and result.session_source == "explicit"
    # UTC, and workers on the driver's interpreter: nothing to warn about.
    assert result.warnings == []
    explicit.close()
    assert {key: spark.conf.get(key) for key in keys} == before
    assert spark.sparkContext._jsc is not None


def test_unset_time_zone_warns_on_a_real_session(spark):
    key = "spark.sql.session.timeZone"
    time_zone = spark._jvm.java.util.TimeZone
    saved_zone = spark.conf.get(key)
    saved_default = time_zone.getDefault()
    try:
        time_zone.setDefault(time_zone.getTimeZone("America/New_York"))
        spark.conf.unset(key)
        assert spark.conf.get(key, None) is None  # what hid the zone before
        warnings = session_warnings(spark, reused=False)
        assert len(warnings) == 1
        assert "time zone is America/New_York" in warnings[0]
    finally:
        time_zone.setDefault(saved_default)
        spark.conf.set(key, saved_zone)
    assert session_warnings(spark, reused=False) == []


def test_keep_downloads_s3_outputs(scenario, tmp_path):
    path = scenario(POINTS.format(scale=1))
    config = RunnerConfig(
        update=True, storage="s3", keep=True, run_root=tmp_path / "runs"
    )
    result = LitmusRunner(config).run(path)
    assert result.ok and result.run_dir is not None
    kept = Path(result.run_dir) / "s3" / "litmus-local" / "runs"
    assert list(kept.glob("*/outputs/buffered/*.parquet"))
    assert (Path(result.run_dir) / "logs" / "buffer.log").read_text()


def test_pytest_plugin_reuses_the_running_session(spark, template, pytester):
    shutil.copytree(template, pytester.path / "litmus")
    (pytester.path / "litmus" / "points.litmus.yaml").write_text(POINTS.format(scale=1))
    pytester.runpytest("--litmus-update").assert_outcomes(passed=1)
    result = pytester.runpytest("--litmus-storage", "s3")
    result.assert_outcomes(passed=1)
    result.stdout.fnmatch_lines(["PASS points [[]s3[]] *(session *s explicit*"])
    assert spark.sparkContext._jsc is not None


def cli(*args, env=None, cwd=PACKAGE_ROOT):
    return subprocess.run(
        [sys.executable, "-m", "overture_testkit.cli", *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


def test_cli_runs_offline_in_a_fresh_process(spark, scenario, tmp_path):
    path = scenario(POINTS.format(scale=1))
    assert LitmusRunner(RunnerConfig(update=True)).run(path).ok
    env = {**os.environ, CACHE_DIR_ENV: str(cache_dir())}
    report = tmp_path / "report.json"
    done = cli(
        "run", str(path.parent), "--storage", "s3", "--report", str(report), env=env
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "PASS points [s3]" in done.stdout
    data = json.loads(report.read_text())
    assert data["scenarios"][0]["session_source"] == "built"

    empty = {**os.environ, CACHE_DIR_ENV: str(tmp_path / "empty-cache")}
    missing = cli("run", str(path.parent), env=empty)
    assert missing.returncode == 3
    assert "litmus warm" in missing.stdout

    # The single-command CI form: start online, then record the JARs.
    online = cli("run", str(path.parent), "--online", env=empty)
    assert online.returncode == 0, online.stdout + online.stderr
    assert list((tmp_path / "empty-cache").glob("jvm-dependencies-*.json"))
    assert cli("run", str(path.parent), env=empty).returncode == 0


EXTRACTED = """
version: 1
name: extracted-places
stages:
  - id: names
    job: tests.spark_jobs:PlaceNamesJob
    params:
      input_uri: fixture:fixtures/places/data/theme=places/type=place
      output_uri: output:names
expect:
  names: {key: id}
"""


def test_extracted_fixture_runs_and_refreshes(tmp_path):
    import pyarrow.parquet as pq

    from overture_testkit.extract import (
        ExtractRequest,
        extract_fixture,
        refresh_fixture,
    )

    from .extract_data import PLACES, bundle, places

    source = bundle(tmp_path / "src", {"theme=places/type=place": places(PLACES)})
    source = source / "theme=places/type=place"
    directory = tmp_path / "scenario"
    fixture = directory / "fixtures" / "places"
    request = ExtractRequest(
        source=str(source), area="10,20,11,21", license="CDLA-Permissive-2.0"
    )
    extract_fixture(request, fixture)
    path = directory / "places.litmus.yaml"
    path.write_text(EXTRACTED)
    updated = LitmusRunner(RunnerConfig(update=True)).run(path)
    assert updated.status == "updated", updated.summary()
    golden = (directory / "goldens" / "names.jsonl").read_text().splitlines()
    assert [json.loads(line)["id"] for line in golden] == ["p1", "p2", "p3", "p5"]
    assert json.loads(golden[0]) == {
        "id": "p1",
        "name": "place p1",
        "point": "POINT (10.1 20.1)",
    }
    assert refresh_fixture(fixture, check=True).status == "matches"

    # A place added to the source changes the goldens by exactly that place.
    (data_file,) = source.glob("*.parquet")
    pq.write_table(places([*PLACES, ("p6", 10.7, 20.7)]), data_file)
    assert refresh_fixture(fixture, accept_source_change=True).status == "updated"
    result = LitmusRunner().run(path)
    assert result.status == "mismatch"
    diff = result.outputs[0].diff
    assert diff is not None
    assert [row["id"] for row in diff.added] == ["p6"]
    assert not (diff.removed or diff.changed or diff.schema_changes)

import json

from overture_testkit.golden import GoldenDiff
from overture_testkit.results import (
    OutputResult,
    RunReport,
    ScenarioResult,
    StageResult,
)


def result(status="passed", kind=None, **kwargs):
    return ScenarioResult(
        name="s",
        path="/x/s.litmus.yaml",
        storage="local",
        status=status,
        error_kind=kind,
        **kwargs,
    )


def test_summary_lists_timings_and_details():
    diff = GoldenDiff("out", 1, 1, added=[{"id": 2}], removed=[{"id": 1}])
    scenario = result(
        "mismatch",
        "golden",
        seconds=1.5,
        session_seconds=0.5,
        session_source="built",
        setup_seconds=0.1,
        stages=[StageResult("a", "m:C", 0.25)],
        outputs=[OutputResult("out", "file:///o", 1, 0.05, "mismatch", diff)],
        error="outputs differ from goldens: out",
        blocked=["10.0.0.1:443"],
        run_dir="/tmp/run",
    )
    lines = scenario.summary().splitlines()
    assert lines[0] == "MISMATCH s [local] 1.50s (session 0.50s built, setup 0.10s)"
    assert "  stage a m:C 0.25s passed" in lines
    assert "  output out mismatch 1 rows 0.05s" in lines
    assert '      + {"id":2}' in lines
    assert "  outputs differ from goldens: out" in lines
    assert "  blocked network connections: 10.0.0.1:443" in lines
    assert lines[-1] == "  kept run directory: /tmp/run"
    short = scenario.summary(details=False)
    assert "outputs differ" not in short and '{"id":2}' not in short
    assert result("error").summary().startswith("ERROR s [local] 0.00s (no session")
    assert not result("error").ok and result("updated").ok


def test_to_dict_is_json():
    scenario = result(
        "updated",
        stages=[StageResult("a", "m:C", 0.123456, params={"p": "file:///x"})],
        outputs=[OutputResult("out", "file:///o", 3, 0.2, "created")],
    )
    data = json.loads(json.dumps(scenario.to_dict()))
    assert data["stages"][0] == {
        "id": "a",
        "job": "m:C",
        "seconds": 0.123,
        "status": "passed",
        "params": {"p": "file:///x"},
        "error": None,
    }
    assert data["outputs"][0]["diff"] is None
    assert "exception" not in data


def test_report_exit_codes_and_json(tmp_path):
    assert RunReport().exit_code == 0
    assert RunReport([result(), result("updated")]).exit_code == 0
    assert RunReport([result("mismatch", "golden")]).exit_code == 1
    assert (
        RunReport([result("failed", "stage"), result("error", "fixture")]).exit_code
        == 2
    )
    assert (
        RunReport([result("error", "scenario"), result("error", "setup")]).exit_code
        == 3
    )
    report = RunReport(
        [result(), result("mismatch", "golden")], update=False, seconds=2.0
    )
    assert report.counts() == {"mismatch": 1, "passed": 1}
    assert report.summary_line() == "litmus: 1 mismatch, 1 passed in 2.00s"
    assert RunReport().summary_line() == "litmus: no scenarios in 0.00s"
    target = tmp_path / "out" / "report.json"
    report.write_json(target)
    data = json.loads(target.read_text())
    assert data["version"] == 1
    assert data["ok"] is False
    assert len(data["scenarios"]) == 2

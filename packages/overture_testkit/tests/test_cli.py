import json
import sys

import pytest

from overture_testkit import cli
from overture_testkit import runner as runner_module
from overture_testkit.errors import SetupError
from overture_testkit.session import SessionHandle

from .fakes import FakeSpark
from .helpers import write_fixture, write_scenario

SCENARIO = """
version: 1
name: cli-fake
stages:
  - id: make
    job: tests.fakes:RowsJob
    params: {input_uri: "fixture:fixtures/points", output_uri: "output:made"}
expect:
  made: {key: id}
"""


@pytest.fixture
def fake_session(monkeypatch):
    spark = FakeSpark()
    monkeypatch.setattr(
        runner_module,
        "get_session",
        lambda explicit, offline: SessionHandle(spark, "built", 0.0),  # ty: ignore[invalid-argument-type]
    )
    stopped = []
    monkeypatch.setattr(
        runner_module, "stop_built_session", lambda: stopped.append(True)
    )
    return stopped


def test_update_run_and_report(tmp_path, fake_session, capsys, monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    write_fixture(tmp_path / "s")
    write_scenario(tmp_path / "s", SCENARIO)
    monkeypatch.chdir(tmp_path)
    assert cli.main(["update"]) == 0
    assert "UPDATED cli-fake" in capsys.readouterr().out
    assert (tmp_path / "s" / "goldens" / "made.jsonl").is_file()
    report = tmp_path / "report.json"
    code = cli.main(
        ["run", "s", "--report", str(report), "-I", str(tmp_path), "--keep"]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "PASS cli-fake [local]" in out
    assert "  stage make tests.fakes:RowsJob" in out
    assert "litmus: 1 passed" in out
    assert json.loads(report.read_text())["ok"] is True
    assert fake_session == [True, True]
    assert str(tmp_path.resolve()) in sys.path

    (tmp_path / "s" / "goldens" / "made.jsonl").write_text('{"id":1,"name":"x"}\n')
    assert cli.main(["run", str(tmp_path / "s")]) == 1
    assert '~ id=1: name: "x" -> "a"' in capsys.readouterr().out
    assert cli.main(["run", "--update", str(tmp_path / "s")]) == 0


def test_invalid_inputs_exit_2(tmp_path, fake_session, capsys):
    write_scenario(tmp_path, "version: 1\nname: x\n")
    assert cli.main(["run", str(tmp_path)]) == 2
    assert "stages: is required" in capsys.readouterr().out
    assert cli.main(["run", str(tmp_path / "missing")]) == 2
    assert cli.main(["run", "--max-bytes", "0", str(tmp_path)]) == 2
    assert "must be positive" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        cli.main(["run", "--storage", "gcs"])
    with pytest.raises(SystemExit):
        cli.main([])


def test_setup_errors_exit_3(tmp_path, monkeypatch, capsys):
    def broken(explicit, offline):
        raise SetupError("Java missing")

    monkeypatch.setattr(runner_module, "get_session", broken)
    write_fixture(tmp_path)
    write_scenario(tmp_path, SCENARIO)
    assert (
        cli.main(
            ["run", str(tmp_path), "--storage", "local", "--online", "--allow-network"]
        )
        == 3
    )
    assert "Java missing" in capsys.readouterr().out


def test_warm(monkeypatch, capsys):
    monkeypatch.setattr(cli, "warm", lambda: 4.25)
    assert cli.main(["warm"]) == 0
    assert "started in 4.25s" in capsys.readouterr().out

    def broken():
        raise SetupError("no network")

    monkeypatch.setattr(cli, "warm", broken)
    assert cli.main(["warm"]) == 3
    assert "no network" in capsys.readouterr().err

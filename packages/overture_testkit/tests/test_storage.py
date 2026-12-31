import os
import sys
from pathlib import Path

import pytest

from overture_testkit.errors import SetupError
from overture_testkit.fixtures import resolve_fixtures
from overture_testkit.hermetic import FAKE_ACCESS_KEY, hermetic_environment
from overture_testkit.storage import (
    FAKE_BUCKET,
    LocalStorage,
    S3Storage,
    make_storage,
    remove_tree,
    s3a_settings,
)

from .helpers import write_fixture


def test_local_storage(tmp_path):
    write_fixture(tmp_path / "scenario", files={"part-0.json": "{}"})
    fixtures = resolve_fixtures(tmp_path / "scenario", ["fixtures/points"])
    storage = make_storage("local", tmp_path / "run", "abc")
    assert isinstance(storage, LocalStorage)
    storage.stage(list(fixtures.values()))
    uri = storage.fixture_uri("fixtures/points/part-0.json")
    assert uri.startswith("file://")
    assert Path(uri[len("file://") :]).read_text() == "{}"
    assert (
        storage.output_uri("out")
        == (tmp_path / "run" / "data" / "outputs" / "out").as_uri()
    )
    # Hive-style directories stay unescaped: Hadoop does not decode %3D.
    assert storage.fixture_uri("fixtures/points/theme=a").endswith("/theme=a")
    assert storage.environment() == {}
    settings = storage.hadoop_settings()
    assert settings["fs.s3a.endpoint"].startswith("http://127.0.0.1:")
    assert settings["fs.s3a.retry.limit"] == "0"
    storage.keep()
    storage.close()


def test_s3a_settings():
    settings = s3a_settings("http://127.0.0.1:9000")
    assert settings["fs.s3a.endpoint"] == "http://127.0.0.1:9000"
    assert settings["fs.s3a.access.key"] == FAKE_ACCESS_KEY
    assert settings["fs.s3a.impl.disable.cache"] == "true"
    assert "fs.s3a.retry.limit" not in settings


def test_s3_storage_round_trip(tmp_path):
    write_fixture(
        tmp_path / "scenario",
        files={
            "data/part-0.json": "{}",
            "success": "",
            "metadata.json": '{"status": "success"}',
        },
    )
    fixtures = list(
        resolve_fixtures(tmp_path / "scenario", ["fixtures/points"]).values()
    )
    for attempt in ("one", "two"):  # moto keeps the bucket between servers
        storage = make_storage("s3", tmp_path / attempt, attempt)
        assert isinstance(storage, S3Storage)
        try:
            storage.stage(fixtures)
            assert storage.fixture_uri("fixtures/points") == (
                f"s3://{FAKE_BUCKET}/runs/{attempt}/fixtures/fixtures/points"
            )
            assert (
                storage.output_uri("o")
                == f"s3://{FAKE_BUCKET}/runs/{attempt}/outputs/o"
            )
            assert storage.hadoop_settings()["fs.s3a.endpoint"] == storage.endpoint
            env = storage.environment()
            assert env["AWS_ENDPOINT_URL"] == storage.endpoint
            with hermetic_environment(env):
                import boto3

                listed = boto3.client("s3").list_objects_v2(Bucket=FAKE_BUCKET)
            keys = sorted(item["Key"] for item in listed["Contents"])
            assert f"runs/{attempt}/fixtures/fixtures/points/data/part-0.json" in keys
            assert f"runs/{attempt}/fixtures/fixtures/points/success" in keys
            # close() deleted the previous run's objects
            assert all(key.startswith(f"runs/{attempt}/") for key in keys)
            assert f"runs/{attempt}/fixtures/fixtures/points/metadata.json" in keys
            assert not any(key.endswith("litmus.json") for key in keys)
            storage.keep()
            kept = (
                tmp_path / attempt / "s3" / FAKE_BUCKET / "runs" / attempt / "fixtures"
            )
            assert (kept / "fixtures" / "points" / "success").is_file()
        finally:
            storage.close()
    import logging

    assert logging.getLogger("werkzeug").level == logging.NOTSET


def test_s3_storage_needs_moto(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "moto.server", None)
    with pytest.raises(SetupError, match=r"overture-testkit\[s3\]"):
        S3Storage(tmp_path, "x")


def test_remove_tree(tmp_path):
    (tmp_path / "a" / "b").mkdir(parents=True)
    remove_tree(tmp_path / "a")
    remove_tree(tmp_path / "a")
    assert not os.path.exists(tmp_path / "a")

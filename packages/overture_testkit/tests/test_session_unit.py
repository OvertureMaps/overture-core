import json

import pytest

from overture_testkit import session as session_module
from overture_testkit.errors import SetupError
from overture_testkit.session import (
    CACHE_DIR_ENV,
    SessionHandle,
    cache_dir,
    cached_jars,
    check_spark_installed,
    get_session,
    hadoop_overrides,
    is_alive,
    java_available,
    record_jars,
    stop_built_session,
    validate_session,
)

from .fakes import FakeSpark


def test_cache_dir_precedence(monkeypatch, tmp_path):
    monkeypatch.setenv(CACHE_DIR_ENV, str(tmp_path / "explicit"))
    assert cache_dir() == tmp_path / "explicit"
    monkeypatch.delenv(CACHE_DIR_ENV)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    assert cache_dir() == tmp_path / "xdg" / "overture-testkit"
    monkeypatch.delenv("XDG_CACHE_HOME")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    assert cache_dir() == tmp_path / "home" / ".cache" / "overture-testkit"


class FakeSparkConf:
    def __init__(self, jars):
        self.jars = jars

    def get(self, key, default=None):
        return self.jars if key == "spark.jars" else default


class FakeContextWithConf:
    def __init__(self, jars):
        self._conf = FakeSparkConf(jars)

    def getConf(self):
        return self._conf


def test_record_and_read_cached_jars(monkeypatch, tmp_path):
    monkeypatch.setenv(CACHE_DIR_ENV, str(tmp_path / "cache"))
    packages = ["org.example:a:1", "org.example:b:2"]
    with pytest.raises(SetupError, match="litmus warm"):
        cached_jars(packages)
    jar_a = tmp_path / "a.jar"
    jar_b = tmp_path / "b.jar"
    jar_a.write_text("a")
    jar_b.write_text("b")

    class Spark:
        sparkContext = FakeContextWithConf(f"{jar_a.as_uri()},{jar_b}")

    manifest = record_jars(Spark(), packages)  # ty: ignore[invalid-argument-type]
    assert manifest is not None
    assert json.loads(manifest.read_text())["packages"] == packages
    assert cached_jars(list(reversed(packages))) == [jar_a.as_uri(), str(jar_b)]
    jar_b.unlink()
    with pytest.raises(SetupError, match=r"b.jar is missing"):
        cached_jars(packages)

    class NoJars:
        sparkContext = FakeContextWithConf(None)

    assert record_jars(NoJars(), ["x:y:1"]) is None  # ty: ignore[invalid-argument-type]
    manifest.write_text("{not json")
    with pytest.raises(SetupError, match="No cached JVM dependencies"):
        cached_jars(packages)


def test_check_spark_installed(monkeypatch):
    monkeypatch.setattr(session_module, "find_spec", lambda name: None)
    with pytest.raises(SetupError, match="pyspark and apache-sedona"):
        check_spark_installed()
    monkeypatch.setattr(session_module, "find_spec", lambda name: object())
    monkeypatch.setattr(session_module, "java_available", lambda: False)
    with pytest.raises(SetupError, match="Java 17"):
        check_spark_installed()
    monkeypatch.setattr(session_module, "java_available", lambda: True)
    check_spark_installed()


def test_java_available(monkeypatch, tmp_path):
    java = tmp_path / "bin" / "java"
    java.parent.mkdir()
    java.write_text("")
    monkeypatch.setenv("JAVA_HOME", str(tmp_path))
    assert java_available()
    monkeypatch.setenv("JAVA_HOME", str(tmp_path / "nope"))
    monkeypatch.setattr(session_module.shutil, "which", lambda name: None)
    assert not java_available()


def test_validate_session():
    validate_session(FakeSpark())  # ty: ignore[invalid-argument-type]
    with pytest.raises(SetupError, match="only runs on a local Spark session"):
        validate_session(FakeSpark(master="yarn"))  # ty: ignore[invalid-argument-type]
    with pytest.raises(SetupError, match="no Sedona SQL functions"):
        validate_session(FakeSpark(sedona=False))  # ty: ignore[invalid-argument-type]
    stopped = FakeSpark()
    stopped.stop()
    with pytest.raises(SetupError, match="has been stopped"):
        validate_session(stopped)  # ty: ignore[invalid-argument-type]

    class BrokenCatalog(FakeSpark):
        def __init__(self):
            super().__init__()

            class Catalog:
                def functionExists(self, name):
                    raise RuntimeError("no catalog")

            self.catalog = Catalog()

    with pytest.raises(SetupError, match="Sedona"):
        validate_session(BrokenCatalog())  # ty: ignore[invalid-argument-type]


def test_is_alive():
    assert not is_alive(None)
    spark = FakeSpark()
    assert is_alive(spark)  # ty: ignore[invalid-argument-type]
    spark.stop()
    assert not is_alive(spark)  # ty: ignore[invalid-argument-type]


def test_get_session_prefers_explicit_then_active(monkeypatch):
    explicit = FakeSpark()
    handle = get_session(explicit)  # ty: ignore[invalid-argument-type]
    assert handle == SessionHandle(explicit, "explicit", handle.seconds)  # ty: ignore[invalid-argument-type]
    assert not handle.owned
    active = FakeSpark()
    monkeypatch.setattr(session_module, "active_session", lambda: active)
    assert get_session().source == "active"


def test_get_session_builds_when_nothing_runs(monkeypatch):
    built = FakeSpark()
    monkeypatch.setattr(session_module, "active_session", lambda: None)
    monkeypatch.setattr(session_module, "build_session", lambda offline: built)
    handle = get_session()
    assert handle.source == "built" and handle.owned
    monkeypatch.setattr(session_module, "active_session", lambda: built)
    reused = get_session()
    assert reused.source == "active" and not reused.owned
    stop_built_session()
    assert not is_alive(built)  # ty: ignore[invalid-argument-type]
    stop_built_session()


def test_hadoop_overrides_restore_previous_values():
    spark = FakeSpark(hadoop={"fs.s3a.endpoint": "real", "keep": "1"})
    with hadoop_overrides(spark, {"fs.s3a.endpoint": "http://127.0.0.1:1", "new": "x"}):  # ty: ignore[invalid-argument-type]
        assert spark.hadoop.values == {
            "fs.s3a.endpoint": "http://127.0.0.1:1",
            "keep": "1",
            "new": "x",
        }
    assert spark.hadoop.values == {"fs.s3a.endpoint": "real", "keep": "1"}
    with pytest.raises(RuntimeError):
        with hadoop_overrides(spark, {"keep": "2"}):  # ty: ignore[invalid-argument-type]
            raise RuntimeError
    assert spark.hadoop.values["keep"] == "1"

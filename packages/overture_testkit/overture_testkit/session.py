"""The process-wide local Spark session the scenarios run on.

``get_session`` prefers, in order: a session the caller passes explicitly, an
already-active session (for example a consumer's own session-scoped pytest
fixture), and finally one the testkit builds with
``overture_spark.getSparkSedonaSession(SparkPlatform.LOCAL, ...)`` and
``LOCAL_SPARK_CONF``. A session the testkit builds is reused by every later
scenario in the process. The testkit never changes a session's settings,
except Hadoop filesystem settings for the duration of one run, which
``hadoop_overrides`` restores.

pyspark is imported only inside functions here, so the module imports without
a JVM or Spark installed.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlparse

from overture_testkit.errors import SetupError
from overture_testkit.hermetic import (
    closed_loopback_port,
    offline_java_options,
    pyspark_python_defaults,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

APP_NAME = "litmus"
"""Spark application name of sessions the testkit builds."""

LOCAL_SPARK_CONF: dict[str, str] = {
    "spark.master": "local[2]",
    "spark.sql.shuffle.partitions": "2",
    "spark.default.parallelism": "2",
    "spark.ui.enabled": "false",
    "spark.ui.showConsoleProgress": "false",
    "spark.driver.bindAddress": "127.0.0.1",
    "spark.driver.host": "127.0.0.1",
    "spark.sql.session.timeZone": "UTC",
}
"""Spark settings of sessions the testkit builds: small, loopback-only, UTC."""

SEDONA_PROBE_FUNCTION = "ST_GeomFromWKB"
"""A Sedona SQL function whose presence shows Sedona is registered."""

CACHE_DIR_ENV = "LITMUS_CACHE_DIR"
"""Environment variable that overrides ``cache_dir``."""

WARM_HINT = (
    "Run `litmus warm` once with network access to cache the JVM dependencies "
    "(Sedona, GeoTools, hadoop-aws) for this Spark and Sedona, then retry."
)

SessionSource = Literal["explicit", "active", "built"]

_built: SparkSession | None = None


@dataclass(frozen=True)
class SessionHandle:
    """A Spark session and where it came from.

    Attributes:
        spark: The session.
        source: ``explicit`` if the caller passed it, ``active`` if it was
            already running, ``built`` if the testkit started it.
        seconds: Time taken to get it, including any startup.
    """

    spark: SparkSession
    source: SessionSource
    seconds: float

    @property
    def owned(self) -> bool:
        """Whether the testkit started the session and should stop it."""
        return self.source == "built"


def java_available() -> bool:
    """Whether a ``java`` executable is on ``JAVA_HOME`` or ``PATH``."""
    java_home = os.environ.get("JAVA_HOME")
    if java_home and (Path(java_home) / "bin" / "java").exists():
        return True
    return shutil.which("java") is not None


def check_spark_installed() -> None:
    """Check that pyspark, Sedona and Java are installed.

    Raises:
        SetupError: Naming what is missing and how to install it.
    """
    missing = [
        name
        for name, module in (("pyspark", "pyspark"), ("apache-sedona", "sedona"))
        if find_spec(module) is None
    ]
    if missing:
        raise SetupError(
            f"Litmus needs {' and '.join(missing)} to run Spark scenarios: install "
            "the Spark stack your jobs use (for example your project's dev extra) "
            "in this environment."
        )
    if not java_available():
        raise SetupError(
            "Litmus needs Java to run Spark scenarios: install Java 17 and set "
            "JAVA_HOME or put java on PATH."
        )


def is_alive(spark: SparkSession | None) -> bool:
    """Whether a session exists and has not been stopped."""
    if spark is None:
        return False
    context = getattr(spark, "_sc", None)
    return context is not None and getattr(context, "_jsc", None) is not None


def active_session() -> SparkSession | None:
    """The running Spark session, if there is one.

    Returns:
        The thread's active session, else the process's instantiated session,
        else the session the testkit built; ``None`` if none is running or
        pyspark is not installed.
    """
    if find_spec("pyspark") is None:
        return None
    from pyspark.sql import SparkSession

    instantiated: object = getattr(SparkSession, "_instantiatedSession", None)
    candidates: list[SparkSession | None] = [
        SparkSession.getActiveSession(),
        instantiated if isinstance(instantiated, SparkSession) else None,
        _built,
    ]
    for candidate in candidates:
        if candidate is not None and is_alive(candidate):
            return candidate
    return None


def validate_session(spark: SparkSession) -> None:
    """Check that a session can run scenarios.

    Raises:
        SetupError: If the session is stopped, not local, or lacks Sedona.
    """
    if not is_alive(spark):
        raise SetupError("The Spark session has been stopped.")
    from overture_spark import isLocalSpark

    if not isLocalSpark(spark):
        master = spark.conf.get("spark.master", None)
        raise SetupError(
            f"Litmus only runs on a local Spark session; this session's master is "
            f"{master!r}."
        )
    try:
        has_sedona = spark.catalog.functionExists(SEDONA_PROBE_FUNCTION)
    except Exception:  # any failure means Sedona is not usable
        has_sedona = False
    if not has_sedona:
        raise SetupError(
            "The Spark session has no Sedona SQL functions: build it with "
            "overture_spark.getSparkSedonaSession, or register Sedona with "
            "sedona.spark.SedonaContext.create(spark)."
        )


def build_session(*, offline: bool = True, app_name: str = APP_NAME) -> SparkSession:
    """Start a local Sedona session with ``LOCAL_SPARK_CONF``.

    Sets ``PYSPARK_PYTHON`` and ``PYSPARK_DRIVER_PYTHON`` to this interpreter
    where they are unset, so Python workers match the driver.

    Offline, the session loads the JARs that ``litmus warm`` recorded for the
    installed Spark and Sedona, without resolving anything, and the JVM's
    HTTP(S) goes through a closed loopback port. Online, Spark resolves its
    packages as usual and the resolved JARs are recorded for offline runs.

    Args:
        offline: Use only recorded JARs and block JVM downloads.
        app_name: Spark application name.

    Returns:
        The new session.

    Raises:
        SetupError: If Spark, Sedona or Java is missing or the session fails
            to start.
    """
    check_spark_installed()
    from overture_spark import SparkPlatform, getSparkSedonaSession

    conf = dict(LOCAL_SPARK_CONF)
    packages = jvm_packages()
    if offline:
        conf["spark.jars.packages"] = ""
        conf["spark.jars"] = ",".join(cached_jars(packages))
        conf["spark.driver.extraJavaOptions"] = offline_java_options(
            closed_loopback_port()
        )
    os.environ.update(pyspark_python_defaults())
    try:
        spark = getSparkSedonaSession(
            SparkPlatform.LOCAL, app_name, extra_spark_conf=conf
        )
    except Exception as exc:
        hint = WARM_HINT if offline else "Check the Java and Spark installation."
        raise SetupError(
            f"Could not start a local Spark session: {type(exc).__name__}: {exc}\n{hint}"
        ) from exc
    if not offline:
        record_jars(spark, packages)
    return spark


def cache_dir() -> Path:
    """Directory where the testkit records resolved JVM dependencies.

    Returns:
        ``$LITMUS_CACHE_DIR`` if set, else ``overture-testkit`` under
        ``$XDG_CACHE_HOME`` or ``~/.cache``.
    """
    explicit = os.environ.get(CACHE_DIR_ENV)
    if explicit:
        return Path(explicit)
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    return Path(base) / "overture-testkit"


def jvm_packages() -> list[str]:
    """The Maven coordinates ``getSparkSedonaSession`` requests locally.

    Raises:
        SetupError: If pyspark's Hadoop or the Sedona version is unsupported.
    """
    from overture_spark import HadoopAwsInstaller, SparkPlatform, SparkSedona

    try:
        spark_version = SparkSedona.getPySparkVersion()
        return (
            SparkSedona.getSedonaJarPackages(
                spark_platform=SparkPlatform.LOCAL,
                scala_version="2.13" if spark_version.startswith("4") else "2.12",
                py_spark_version=spark_version,
                sedona_version=SparkSedona.getSedonaVersion(),
            )
            + HadoopAwsInstaller().install()
        )
    except Exception as exc:
        raise SetupError(f"Cannot work out Spark's JVM dependencies: {exc}") from exc


def _manifest_path(packages: list[str]) -> Path:
    digest = hashlib.sha256(",".join(sorted(packages)).encode()).hexdigest()[:16]
    return cache_dir() / f"jvm-dependencies-{digest}.json"


def record_jars(spark: SparkSession, packages: list[str]) -> Path | None:
    """Record the JARs a session resolved for its packages.

    Args:
        spark: A session started with ``spark.jars.packages``.
        packages: The coordinates it was started with.

    Returns:
        The manifest written, or ``None`` if the session lists no JARs.
    """
    jars = spark.sparkContext.getConf().get("spark.jars") or ""
    paths = [jar for jar in jars.split(",") if jar]
    if not paths:
        return None
    path = _manifest_path(packages)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"packages": packages, "jars": paths}, indent=2) + "\n",
        encoding="utf-8",
    )
    return path


def cached_jars(packages: list[str]) -> list[str]:
    """The recorded JARs for *packages*, checked to exist.

    Raises:
        SetupError: If nothing was recorded or a recorded JAR is gone.
    """
    path = _manifest_path(packages)
    try:
        document: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        document = None
    jars = document.get("jars") if isinstance(document, dict) else None
    if not isinstance(jars, list) or not jars:
        raise SetupError(
            f"No cached JVM dependencies for {', '.join(packages)}.\n{WARM_HINT}"
        )
    found: list[str] = []
    for jar in jars:
        local = (
            Path(urlparse(str(jar)).path)
            if str(jar).startswith("file:")
            else Path(str(jar))
        )
        if not local.is_file():
            raise SetupError(f"Cached JVM dependency {local} is missing.\n{WARM_HINT}")
        found.append(str(jar))
    return found


def get_session(
    spark: SparkSession | None = None, *, offline: bool = True
) -> SessionHandle:
    """Return the session to run scenarios on.

    Args:
        spark: A session to use as is, after validation.
        offline: When a session must be built, block JVM downloads.

    Returns:
        The explicit session, else the running one, else a new one.

    Raises:
        SetupError: If the session is unusable or cannot be started.
    """
    global _built
    started = time.perf_counter()
    if spark is not None:
        validate_session(spark)
        return SessionHandle(spark, "explicit", time.perf_counter() - started)
    existing = active_session()
    if existing is not None:
        # Even a session the testkit built earlier is "active" here: only the
        # caller that built it owns it and may stop it.
        validate_session(existing)
        return SessionHandle(existing, "active", time.perf_counter() - started)
    _built = build_session(offline=offline)
    validate_session(_built)
    return SessionHandle(_built, "built", time.perf_counter() - started)


def stop_built_session() -> None:
    """Stop the session the testkit built, if it is still running."""
    global _built
    if is_alive(_built) and _built is not None:
        _built.stop()
    _built = None


@contextmanager
def hadoop_overrides(
    spark: SparkSession, settings: Mapping[str, str]
) -> Generator[None, None, None]:
    """Set Hadoop configuration entries for a block, then restore them.

    Entries that were unset are unset again; others get their raw previous
    value back.

    Args:
        spark: The session whose Hadoop configuration to change.
        settings: Entries to set.

    Yields:
        Nothing; the settings apply inside the block.
    """
    conf = cast(Any, spark)._jsc.hadoopConfiguration()
    previous = {name: conf.getRaw(name) for name in settings}
    for name, value in settings.items():
        conf.set(name, value)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                conf.unset(name)
            else:
                conf.set(name, value)


def warm(app_name: str = "litmus-warm") -> float:
    """Start and stop a session online, caching and recording its JVM JARs.

    Spark resolves its packages into the Ivy cache, and the resolved JARs are
    recorded under ``cache_dir`` so offline sessions can load them directly.

    Args:
        app_name: Spark application name.

    Returns:
        Seconds taken to start the session.

    Raises:
        SetupError: If the session cannot be started.
    """
    started = time.perf_counter()
    spark = build_session(offline=False, app_name=app_name)
    seconds = time.perf_counter() - started
    try:
        validate_session(spark)
    finally:
        spark.stop()
    return seconds

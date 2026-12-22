"""Cluster-side Spark/Sedona runtime for Overture jobs.

Installed and imported **on** the Spark cluster (Glue / Databricks / Wherobots /
local) and runs **inside** the executor. This is deliberately separate from the
Airflow orchestration layer:

- Orchestration (launch, cluster sizing, asset staging) lives in the external,
  Overture-agnostic ``overture-airflow-provider``.
- This package is the cluster-execution-time side: it builds the configured
  Sedona ``SparkSession`` (``getSparkSedonaSession``), resolves Sedona/GeoTools
  JAR coordinates (``SparkSedona``), and detects the platform
  (``SparkPlatform.autodetect``). ``SparkSedonaJob`` (in ``job.py``) is the base
  class user jobs subclass; the provider's runners import those job classes and
  call ``run()``.

Rule of thumb: launches a job via Airflow/AWS APIs -> provider/factory; runs inside
the Spark job -> here.

``pyspark``/``apache-sedona`` are only imported lazily, inside
``getSparkSedonaSession()``, the one function that actually builds a Spark
session. Everything else in this module (platform detection, version/JAR
helpers) is plain Python, so it — and the tests that only exercise it — never
pays the JVM cost of installing/starting Spark. Callers that do need a real
session install the ``sql-spark`` extra.
"""

import os
import sys
from enum import IntEnum, auto
from importlib.util import find_spec
from typing import TYPE_CHECKING, Dict, List, Self, cast

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


# Default cap on the plan string Spark renders for the UI and event log, to
# reduce the risk of a runaway plan exhausting driver memory (Spark's own
# default is effectively unlimited). Truncates only the string, not the plan.
# Applied only when unset, so cluster/--conf values and extra_spark_conf win.
# Well above normal plans so debugging output is intact.
MAX_PLAN_STRING_LENGTH_KEY = "spark.sql.maxPlanStringLength"
MAX_PLAN_STRING_LENGTH = "100000000"


class PackageNotFoundError(Exception):
    """A required Python distribution is not installed.

    Attributes:
        package_name: Name of the missing distribution.
    """

    def __init__(self, package_name: str) -> None:
        super().__init__(
            f"Package '{package_name}' is not installed or could not be found."
        )
        self.package_name = package_name


def get_package_version(package_name: str) -> str:
    """Return the installed version of a distribution.

    Raises:
        PackageNotFoundError: If the distribution is not installed.
    """
    from importlib.metadata import PackageNotFoundError as _DistNotFound
    from importlib.metadata import version

    try:
        return version(package_name)
    except _DistNotFound:
        raise PackageNotFoundError(package_name)


class SparkPlatform(IntEnum):
    """Platform a Spark job runs on."""

    GLUE = auto()
    DATABRICKS = auto()
    WHEROBOTS = auto()
    LOCAL = auto()

    @classmethod
    def autodetect(cls) -> "SparkPlatform":
        """Detect the current platform, falling back to ``LOCAL``."""
        if cls.isRunningInGlue():
            return SparkPlatform.GLUE
        elif cls.isRunningInDatabricks():
            return SparkPlatform.DATABRICKS
        elif cls.isRunningInWherobots():
            return SparkPlatform.WHEROBOTS
        else:
            return SparkPlatform.LOCAL

    @classmethod
    def from_str(cls, name: str) -> Self:
        """Return the platform named *name*, ignoring case.

        Raises:
            ValueError: If no platform has that name.
        """
        # Normalize the input name to uppercase
        normalized_name = name.upper()
        if normalized_name in cls.__members__:
            return cls[normalized_name]
        raise ValueError(f"{name} is not a valid platform")

    @classmethod
    def isRunningInDatabricks(cls) -> bool:
        """Whether the Databricks runtime variable and ``pyspark.dbutils`` are present."""
        if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
            return False
        return find_spec("pyspark.dbutils") is not None

    @classmethod
    def isRunningInDatabricksNotebook(cls) -> bool:
        """Whether ``__main__`` has the ``dbutils`` object a Databricks notebook injects."""
        # dbutils is injected into the *notebook's* execution namespace
        # (__main__ when run through Databricks' REPL), not into whichever
        # module happens to define this classmethod. A bare `dbutils` name
        # lookup here only ever resolves against overture_spark's own
        # globals, so it always raises NameError and always returns False,
        # even inside a real Databricks notebook.
        main = sys.modules.get("__main__")
        return main is not None and hasattr(main, "dbutils")

    @classmethod
    def isRunningInGlue(cls) -> bool:
        """Whether the AWS Glue runtime library ``awsglue`` is importable."""
        try:
            return find_spec("awsglue.utils") is not None
        except ModuleNotFoundError:
            return False

    @classmethod
    def isRunningInWherobots(cls) -> bool:
        """Whether Wherobots environment variables, paths or modules are present."""
        marker_env_vars = (
            "WHEROBOTS_RUNTIME_VERSION",
            "WHEROBOTS_RUNTIME",
            "WHEROBOTS_ENV",
            "WHEROBOTS_CLUSTER_ID",
            "WHEROBOTS_JOB_ID",
        )
        if any(os.getenv(var) for var in marker_env_vars):
            return True

        marker_paths = (
            "/home/wherobots/run-scripts/run_submit.py",
            "/opt/conda/envs/wherobots",
        )
        if any(os.path.exists(path) for path in marker_paths):
            return True

        if "wherobots" in (sys.prefix or "").lower():
            return True

        try:
            return find_spec("wherobots.db") is not None
        except ModuleNotFoundError:
            return False


class SparkSedona:
    """Resolve Spark, Sedona and GeoTools versions and Maven coordinates."""

    @classmethod
    def getPySparkVersion(cls) -> str:
        """Return the installed ``pyspark`` version.

        Raises:
            PackageNotFoundError: If ``pyspark`` is not installed.
        """
        return get_package_version("pyspark")

    @classmethod
    def getSedonaVersion(cls) -> str:
        """Return the installed ``apache-sedona`` version.

        Raises:
            PackageNotFoundError: If ``apache-sedona`` is not installed.
        """
        return get_package_version("apache-sedona")

    @classmethod
    def getSparkVersionForSedona(
        cls, py_spark_version: str, sedona_version: str
    ) -> str:
        """Return the Spark ``major.minor`` used in the Sedona artifact name.

        Spark 3.3 and earlier map to ``3.0`` when Sedona is 1.6 or earlier.

        Args:
            py_spark_version: Spark version; if empty, the installed one.
            sedona_version: Sedona version; if empty, the installed one.

        Raises:
            RuntimeError: If the Spark major version is not 3.
        """
        # https://sedona.apache.org/latest-snapshot/setup/install-python/#prepare-sedona-spark-jar
        spark_v = py_spark_version or cls.getPySparkVersion()
        sparkMajorVersion, sparkMinorVersion = spark_v.split(".")[:2]
        sedona_v = sedona_version or cls.getSedonaVersion()
        sedonaMajorVersion, sedonaMinorVersion = sedona_v.split(".")[:2]
        if sparkMajorVersion != "3":
            raise RuntimeError("I'm only supporting spark 3")
        if (
            int(sparkMinorVersion) <= 3
            and int(sedonaMajorVersion) == 1
            and int(sedonaMinorVersion) <= 6
        ):
            sparkMajorMinorVersion = f"{sparkMajorVersion}.0"
        else:
            sparkMajorMinorVersion = f"{sparkMajorVersion}.{sparkMinorVersion}"
        return sparkMajorMinorVersion

    @classmethod
    def getGeotoolsWrapperVersion(cls, sedona_version: str) -> str:
        """Return the GeoTools version paired with a Sedona ``major.minor``.

        Raises:
            RuntimeError: If the Sedona minor version is not supported.
        """
        # see https://repo1.maven.org/maven2/org/datasyslab/geotools-wrapper/
        # Keyed by Sedona major.minor; new minors must be added deliberately
        # (and the apache-sedona upper bound in pyproject.toml raised with them).
        geotoolsVersionMap = {
            "1.5": "28.2",
            "1.6": "28.2",
            "1.7": "28.5",
            "1.8": "33.1",
            "1.9": "33.5",
        }
        majorMinor = ".".join(sedona_version.split(".")[:2])
        try:
            return geotoolsVersionMap[majorMinor]
        except KeyError:
            raise RuntimeError(
                f"Unsupported apache-sedona version {sedona_version}; "
                f"supported minors: {', '.join(geotoolsVersionMap)}"
            ) from None

    @classmethod
    def getSedonaJarPackages(
        cls,
        spark_platform: SparkPlatform,
        scala_version: str,
        py_spark_version: str,
        sedona_version: str,
    ) -> List[str]:
        """Return the Maven coordinates of the Sedona and GeoTools JARs.

        Args:
            spark_platform: Target platform. ``LOCAL`` uses the unshaded artifact.
            scala_version: Scala binary version, such as ``2.12``.
            py_spark_version: Spark version.
            sedona_version: Sedona version.

        Returns:
            The coordinates, or an empty list on Databricks, where the cluster
            setup provides the JARs.
        """
        if spark_platform == SparkPlatform.DATABRICKS:
            # on databricks, sedona packages need to be configured in cluster setup
            return []

        suffix = "-shaded" if spark_platform != SparkPlatform.LOCAL else ""
        packages = [
            f"org.apache.sedona:sedona-spark{suffix}-{cls.getSparkVersionForSedona(py_spark_version=py_spark_version, sedona_version=sedona_version)}_{scala_version}:{sedona_version}",
            f"org.datasyslab:geotools-wrapper:{sedona_version}-{cls.getGeotoolsWrapperVersion(sedona_version=sedona_version)}",
        ]
        return packages


def getSparkSedonaSession(
    spark_platform: SparkPlatform | None = None,
    app_name: str = "SparkSedonaApp",
    extra_spark_conf: Dict[str, str] | None = None,
    extra_packages: List[str] | None = None,
) -> "SparkSession":
    """Return a Spark session with Sedona registered.

    Args:
        spark_platform: Target platform; autodetected when omitted.
        app_name: Spark application name.
        extra_spark_conf: Additional Spark configuration entries.
        extra_packages: Additional Maven coordinates, used only on ``LOCAL``.

    Returns:
        The Sedona-enabled session. In a Databricks notebook, it is built on
        the notebook's existing session.

    Raises:
        RuntimeError: If ``extra_spark_conf`` is given in a Databricks
            notebook, or the local JAR versions cannot be resolved.
    """
    # Lazy: this is the one call site that actually needs pyspark/sedona
    # installed and starts a JVM, see the module docstring.
    from pyspark.sql import SparkSession
    from sedona.spark import KryoSerializer, SedonaContext, SedonaKryoRegistrator

    spark_platform = spark_platform or SparkPlatform.autodetect()
    extra_spark_conf = extra_spark_conf or {}
    extra_packages = [] if extra_packages is None else extra_packages
    if (
        spark_platform == SparkPlatform.DATABRICKS
        and SparkPlatform.isRunningInDatabricksNotebook()
    ):
        if len(extra_spark_conf) > 0:
            raise RuntimeError(
                "You need to set extra spark configuration when configuring the databricks cluster"
            )
        # Databricks injects `spark` into __main__'s namespace
        spark = sys.modules["__main__"].spark
    else:
        # init a new spark session
        builder = SparkSession.builder.appName(app_name)
        if spark_platform == SparkPlatform.LOCAL:
            hadoopAwsHelper = HadoopAwsInstaller()
            jars = (
                SparkSedona.getSedonaJarPackages(
                    spark_platform=spark_platform,
                    py_spark_version=SparkSedona.getPySparkVersion(),
                    sedona_version=SparkSedona.getSedonaVersion(),
                    scala_version="2.12",
                )
                + hadoopAwsHelper.install()
                + extra_packages
            )
            (
                builder.master("local[*]")  # * = use all available cores
                .config("spark.serializer", KryoSerializer.getName)
                .config("spark.kryo.registrator", SedonaKryoRegistrator.getName)
                .config(
                    "spark.jars.repositories",
                    "https://artifacts.unidata.ucar.edu/repository/unidata-all",
                )
                .config("spark.jars.packages", ",".join(jars))
                .config(
                    "spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
                )
            )
        else:  # pragma: no cover - non-local platforms need a real cluster to exercise
            # sedona jars for other (non-local) spark platforms are configured in SparkSedonaOperator*
            pass
        builder.config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        for k, v in extra_spark_conf.items():
            builder.config(k, v)
        spark = builder.getOrCreate()

    # A builder default would override launch-time (--conf / cluster) values,
    # so fill the default in afterwards, only when nothing has set it.
    if spark.conf.get(MAX_PLAN_STRING_LENGTH_KEY, None) is None:
        spark.conf.set(MAX_PLAN_STRING_LENGTH_KEY, MAX_PLAN_STRING_LENGTH)

    spark = SedonaContext.create(spark)
    is_glue = spark_platform == SparkPlatform.GLUE
    if is_glue:  # pragma: no cover - needs a real Glue job runtime
        from awsglue.context import GlueContext  # ty: ignore[import-not-found]

        return cast("SparkSession", GlueContext(spark).spark_session)
    return spark


def isLocalSpark(spark: "SparkSession") -> bool:
    """Whether the session's master is ``local``."""
    master = spark.conf.get("spark.master")
    return bool(master and master.startswith("local"))


class HadoopAwsInstaller:
    """Find the ``hadoop-aws`` package matching pyspark's bundled Hadoop.

    Attributes:
        jarPath: pyspark's ``jars`` directory, or ``None`` if pyspark is not found.
    """

    def __init__(self) -> None:
        # Resolve pyspark's own install location via its module spec instead
        # of site.getsitepackages(), which only looks at the interpreter's
        # site-packages directories and returns nothing outside a venv (e.g.
        # a system-Python install, or pyspark installed via --user). That
        # left _getInstalledVersion() unable to find the bundled jars, and
        # install() silently built an invalid "hadoop-aws:None" coordinate.
        pyspark_spec = find_spec("pyspark")
        locations = pyspark_spec.submodule_search_locations if pyspark_spec else None
        if locations is not None and len(locations) > 0:
            self.jarPath = os.path.join(locations[0], "jars")
        else:
            self.jarPath = None

    def install(self) -> list[str]:
        """Return the ``hadoop-aws`` Maven coordinate for Spark to fetch.

        Nothing is downloaded or installed by this call.

        Raises:
            RuntimeError: If the bundled Hadoop version cannot be determined.
        """
        hadoopVersion = self._getInstalledVersion()
        if not bool(hadoopVersion):
            raise RuntimeError(
                "Could not determine the installed Hadoop version from "
                "pyspark's bundled jars; is pyspark installed?"
            )
        return [f"org.apache.hadoop:hadoop-aws:{hadoopVersion}"]

    def _getInstalledVersion(self) -> str | None:
        if not bool(self.jarPath):
            return None
        for root, dirs, files in os.walk(self.jarPath):
            for file in files:
                if file.startswith("hadoop-client-api-"):
                    return os.path.splitext(file)[0].replace("hadoop-client-api-", "")
        return None


from overture_spark.entity_violations import (  # noqa: E402
    EntityViolationsUpdate as EntityViolationsUpdate,
    FIRST_SOURCE_RECORD_ID_CONTEXT as FIRST_SOURCE_RECORD_ID_CONTEXT,
    VIOLATION_COUNT_METRIC as VIOLATION_COUNT_METRIC,
    identify_by_first_source as identify_by_first_source,
    invalid_geometry_check as invalid_geometry_check,
    merge_violations as merge_violations,
    one_row_per_key_sql as one_row_per_key_sql,
    RowCheck as RowCheck,
    ViolatingEntityIdentifier as ViolatingEntityIdentifier,
    report_and_drop_failing_rows as report_and_drop_failing_rows,
    report_failing_rows as report_failing_rows,
    separate_passing_and_failing_rows as separate_passing_and_failing_rows,
    violation_counts as violation_counts,
    unpersist_row_check_cache as unpersist_row_check_cache,
    write_violation_partitions as write_violation_partitions,
)
from overture_spark.iceberg import (  # noqa: E402
    create_iceberg_table as create_iceberg_table,
    get_spark_schema as get_spark_schema,
    maintain_iceberg_table as maintain_iceberg_table,
    verify_namespace_exists as verify_namespace_exists,
)

import os
import sys
import tempfile
import unittest
from importlib.machinery import ModuleSpec
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from typing_extensions import override

from overture_spark import *  # noqa: F403

try:
    import boto3
    import pyspark  # noqa: F401
    from moto import mock_aws
    from moto.server import ThreadedMotoServer
    from sedona.spark import KryoSerializer, SedonaKryoRegistrator
except ImportError:
    boto3 = cast("Any", None)
    pyspark = None
    ThreadedMotoServer = cast("Any", None)
    KryoSerializer = cast("Any", None)
    SedonaKryoRegistrator = cast("Any", None)

    def mock_aws(fn):
        """No-op stand-in so @mock_aws still defines cleanly when moto isn't
        installed; the class-level skipif below skips the test itself
        before this ever runs."""
        return fn


needs_spark = pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)


class TestSparkPlatform(unittest.TestCase):
    def testConstruction(self):
        self.assertEqual(SparkPlatform.LOCAL, SparkPlatform.from_str("local"))
        self.assertEqual(SparkPlatform.DATABRICKS, SparkPlatform.from_str("databricks"))
        self.assertEqual(SparkPlatform.GLUE, SparkPlatform.from_str("glue"))
        self.assertEqual(SparkPlatform.WHEROBOTS, SparkPlatform.from_str("wherOBOTS"))

    def testFromStrRejectsUnknownName(self):
        with self.assertRaises(ValueError):
            SparkPlatform.from_str("not-a-platform")

    @patch("overture_spark.SparkPlatform.isRunningInGlue", return_value=True)
    def testAutoDetectGlue(self, _mock_glue):
        self.assertEqual(SparkPlatform.GLUE, SparkPlatform.autodetect())

    @patch("overture_spark.SparkPlatform.isRunningInGlue", return_value=False)
    @patch("overture_spark.SparkPlatform.isRunningInDatabricks", return_value=True)
    def testAutoDetectDatabricks(self, _mock_databricks, _mock_glue):
        self.assertEqual(SparkPlatform.DATABRICKS, SparkPlatform.autodetect())

    @patch("overture_spark.SparkPlatform.isRunningInGlue", return_value=False)
    @patch("overture_spark.SparkPlatform.isRunningInDatabricks", return_value=False)
    @patch("overture_spark.SparkPlatform.isRunningInWherobots", return_value=True)
    def testAutoDetectWherobots(self, _mock_wherobots, _mock_databricks, _mock_glue):
        self.assertEqual(SparkPlatform.WHEROBOTS, SparkPlatform.autodetect())

    @patch("overture_spark.SparkPlatform.isRunningInGlue", return_value=False)
    @patch("overture_spark.SparkPlatform.isRunningInDatabricks", return_value=False)
    @patch("overture_spark.SparkPlatform.isRunningInWherobots", return_value=False)
    def testAutoDetect(self, _mock_wherobots, _mock_databricks, _mock_glue):
        self.assertEqual(SparkPlatform.LOCAL, SparkPlatform.autodetect())

    def testIs(self):
        self.assertFalse(SparkPlatform.isRunningInGlue())
        self.assertFalse(SparkPlatform.isRunningInDatabricks())
        self.assertFalse(SparkPlatform.isRunningInDatabricksNotebook())

    @patch.dict(os.environ, {"DATABRICKS_RUNTIME_VERSION": "14.3"}, clear=False)
    @patch("overture_spark.find_spec", return_value=True)
    def testIsRunningInDatabricksWhenRuntimeVersionSet(self, _mock_find_spec):
        self.assertTrue(SparkPlatform.isRunningInDatabricks())

    def testIsRunningInDatabricksNotebookWhenDbutilsDefined(self):
        import __main__ as _main

        _main.dbutils = object()
        try:
            self.assertTrue(SparkPlatform.isRunningInDatabricksNotebook())
        finally:
            del _main.dbutils

    @patch("overture_spark.sys.prefix", "/opt/conda/envs/wherobots-py")
    @patch("overture_spark.os.path.exists", return_value=False)
    @patch("overture_spark.find_spec", return_value=None)
    def testIsRunningInWherobotsWhenPrefixContainsWherobots(
        self, _mock_find_spec, _mock_exists
    ):
        self.assertTrue(SparkPlatform.isRunningInWherobots())

    @patch.dict(os.environ, {"WHEROBOTS_RUNTIME": "1"}, clear=False)
    @patch("overture_spark.os.path.exists", return_value=False)
    @patch("overture_spark.find_spec", return_value=None)
    def testIsRunningInWherobotsWhenEnvMarkerPresent(
        self, _mock_find_spec, _mock_exists
    ):
        self.assertTrue(SparkPlatform.isRunningInWherobots())

    @patch("overture_spark.os.path.exists")
    @patch("overture_spark.find_spec", return_value=None)
    def testIsRunningInWherobotsWhenPathPresent(self, _mock_find_spec, mock_exists):
        mock_exists.side_effect = lambda p: (
            p == "/home/wherobots/run-scripts/run_submit.py"
        )
        self.assertTrue(SparkPlatform.isRunningInWherobots())

    @patch("overture_spark.find_spec")
    def testIsRunningInWherobotsWhenModuleIsPresent(self, mock_find_spec):
        mock_find_spec.return_value = ModuleSpec("wherobots.db", loader=None)

        self.assertTrue(SparkPlatform.isRunningInWherobots())

    @patch("overture_spark.sys.prefix", "/tmp/venv")
    @patch("overture_spark.os.path.exists", return_value=False)
    @patch("overture_spark.find_spec")
    def testIsNotRunningInWherobotsWhenModuleIsMissing(
        self, mock_find_spec, _mock_exists
    ):
        mock_find_spec.return_value = None

        self.assertFalse(SparkPlatform.isRunningInWherobots())


class TestGetPackageVersion(unittest.TestCase):
    def testRaisesPackageNotFoundErrorForMissingPackage(self):
        with self.assertRaises(PackageNotFoundError):
            get_package_version("definitely-not-a-real-package-xyz")


class TestGetSparkVersionForSedonaRejectsSpark2(unittest.TestCase):
    def testRejectsNonSpark3(self):
        with self.assertRaises(RuntimeError):
            SparkSedona.getSparkVersionForSedona("2.4.8", "1.6.1")


class TestGetSparkVersionForSedonaSpark4(unittest.TestCase):
    def testKeepsSpark4Minor(self):
        self.assertEqual("4.0", SparkSedona.getSparkVersionForSedona("4.0.1", "1.8.0"))
        self.assertEqual("4.1", SparkSedona.getSparkVersionForSedona("4.1.0", "1.9.0"))


class TestGetGeotoolsWrapperVersion(unittest.TestCase):
    def testResolvesByMinorVersion(self):
        self.assertEqual("28.5", SparkSedona.getGeotoolsWrapperVersion("1.7.0"))
        self.assertEqual("33.5", SparkSedona.getGeotoolsWrapperVersion("1.9.4"))

    def testRejectsUnknownMinor(self):
        with self.assertRaises(RuntimeError):
            SparkSedona.getGeotoolsWrapperVersion("1.10.0")


class TestHadoopAwsInstallerNoPyspark(unittest.TestCase):
    """No real pyspark needed: find_spec is mocked directly, so this runs in
    the routine not-spark lane and validates the fix without a JVM."""

    @patch("overture_spark.find_spec", return_value=None)
    def testNoJarPathWhenPysparkNotInstalled(self, _mock_find_spec):
        installer = HadoopAwsInstaller()
        self.assertIsNone(installer.jarPath)

    @patch("overture_spark.find_spec", return_value=None)
    def testInstallRaisesWhenPysparkNotInstalled(self, _mock_find_spec):
        installer = HadoopAwsInstaller()
        with self.assertRaisesRegex(RuntimeError, "pyspark"):
            installer.install()

    def testInstallRaisesWhenNoMatchingJarFound(self):
        empty_jars_dir = tempfile.mkdtemp()
        fake_spec = ModuleSpec("pyspark", loader=None)
        fake_spec.submodule_search_locations = [os.path.dirname(empty_jars_dir)]
        with patch("overture_spark.find_spec", return_value=fake_spec):
            installer = HadoopAwsInstaller()
            installer.jarPath = empty_jars_dir  # no hadoop-client-api-* jar here
            with self.assertRaisesRegex(RuntimeError, "pyspark"):
                installer.install()


@pytest.mark.spark
@needs_spark
class TestGetSparkSedonaSessionDatabricksNotebook(unittest.TestCase):
    """Only the raise path (extra_spark_conf set while running in a
    Databricks notebook) is covered here — that's reachable without a real
    Spark session, unlike the rest of getSparkSedonaSession. It still needs
    pyspark/apache-sedona importable (see the function's lazy-import note),
    hence the sql-spark extra."""

    @patch(
        "overture_spark.SparkPlatform.isRunningInDatabricksNotebook",
        return_value=True,
    )
    def testRaisesWhenExtraConfProvidedInNotebook(self, _mock_notebook):
        with self.assertRaises(RuntimeError):
            getSparkSedonaSession(
                spark_platform=SparkPlatform.DATABRICKS,
                extra_spark_conf={"spark.some.conf": "value"},
            )

    @patch("sedona.spark.SedonaContext.SedonaContext.create", side_effect=lambda s: s)
    @patch(
        "overture_spark.SparkPlatform.isRunningInDatabricksNotebook",
        return_value=True,
    )
    def testUsesSparkSessionInjectedIntoMainByNotebook(
        self, _mock_notebook, mock_sedona_create
    ):
        import __main__ as _main

        fake_spark = MagicMock()
        fake_spark.conf.get.return_value = None
        _main.spark = fake_spark
        try:
            result = getSparkSedonaSession(spark_platform=SparkPlatform.DATABRICKS)
        finally:
            del _main.spark

        mock_sedona_create.assert_called_once_with(fake_spark)
        self.assertIs(fake_spark, result)
        fake_spark.conf.set.assert_called_once_with(
            "spark.sql.maxPlanStringLength", MAX_PLAN_STRING_LENGTH
        )

    @patch("sedona.spark.SedonaContext.SedonaContext.create", side_effect=lambda s: s)
    @patch(
        "overture_spark.SparkPlatform.isRunningInDatabricksNotebook",
        return_value=True,
    )
    def testNotebookKeepsExistingPlanStringLength(
        self, _mock_notebook, _mock_sedona_create
    ):
        import __main__ as _main

        fake_spark = MagicMock()
        fake_spark.conf.get.return_value = "5000"
        _main.spark = fake_spark
        try:
            getSparkSedonaSession(spark_platform=SparkPlatform.DATABRICKS)
        finally:
            del _main.spark

        fake_spark.conf.set.assert_not_called()


@pytest.mark.spark
@needs_spark
class TestGetSparkSedonaSessionGlue(unittest.TestCase):
    @patch("sedona.spark.SedonaContext.SedonaContext.create", side_effect=lambda s: s)
    @patch("pyspark.sql.SparkSession.builder")
    def testBuildsGlueContextFromSparkContext(self, mock_builder, _mock_sedona):
        glue = MagicMock()
        spark = mock_builder.appName.return_value.getOrCreate.return_value
        with patch.dict(sys.modules, {"awsglue": MagicMock(), "awsglue.context": glue}):
            result = getSparkSedonaSession(spark_platform=SparkPlatform.GLUE)

        glue.GlueContext.assert_called_once_with(spark.sparkContext)
        self.assertIs(glue.GlueContext.return_value.spark_session, result)


@pytest.mark.spark
@needs_spark
class TestSparkSedona(unittest.TestCase):
    DEFAULT_SCALA_VERSION = "2.12"

    def testPySparkVersion(self):
        self.assertIn(
            ".".join(SparkSedona.getPySparkVersion().split(".")[:2]),
            ["3.3", "3.4", "3.5"],
            "Unsupported pyspark version",
        )

    def testPythonVersion(self):
        self.assertEqual(3, sys.version_info.major)
        self.assertIn(sys.version_info.minor, [8, 9, 10, 11, 12, 13])

    def testSedonaVersion(self):
        self.assertIn(
            SparkSedona.getSedonaVersion(),
            ["1.6.1", "1.7.0", "1.7.2", "1.8.0", "1.8.1", "1.9.0", "1.9.1"],
            "Unsupported apache-sedona version",
        )

    def testSparkVersionsForSedona(self):
        self.assertEqual("3.0", SparkSedona.getSparkVersionForSedona("3.0", "1.6.1"))
        self.assertEqual("3.0", SparkSedona.getSparkVersionForSedona("3.1.2", "1.6.1"))
        self.assertEqual("3.0", SparkSedona.getSparkVersionForSedona("3.2", "1.6.1"))
        self.assertEqual("3.0", SparkSedona.getSparkVersionForSedona("3.3.4", "1.6.1"))
        self.assertEqual("3.3", SparkSedona.getSparkVersionForSedona("3.3.4", "1.7.2"))
        self.assertEqual("3.4", SparkSedona.getSparkVersionForSedona("3.4", "1.6.1"))
        self.assertEqual("3.5", SparkSedona.getSparkVersionForSedona("3.5.1", "1.6.1"))

    def testSedonaJarPackages(self):
        self.assertEqual(
            0,
            len(
                SparkSedona.getSedonaJarPackages(
                    spark_platform=SparkPlatform.DATABRICKS,
                    scala_version=self.DEFAULT_SCALA_VERSION,
                    py_spark_version="3.3.0",
                    sedona_version="1.6.1",
                )
            ),
        )
        self.assertEqual(
            2,
            len(
                SparkSedona.getSedonaJarPackages(
                    spark_platform=SparkPlatform.LOCAL,
                    scala_version=self.DEFAULT_SCALA_VERSION,
                    py_spark_version="3.3.0",
                    sedona_version="1.6.1",
                )
            ),
        )
        self.assertTrue(
            "shaded"
            in SparkSedona.getSedonaJarPackages(
                scala_version=self.DEFAULT_SCALA_VERSION,
                spark_platform=SparkPlatform.GLUE,
                py_spark_version="3.3.0",
                sedona_version="1.6.1",
            )[0]
        )
        self.assertFalse(
            "shaded"
            in SparkSedona.getSedonaJarPackages(
                scala_version=self.DEFAULT_SCALA_VERSION,
                spark_platform=SparkPlatform.LOCAL,
                py_spark_version="3.3.0",
                sedona_version="1.6.1",
            )[0]
        )


@pytest.mark.spark
@needs_spark
class TestLocalSparkSedonaSession(unittest.TestCase):
    @classmethod
    @override
    def setUp(self):
        self.spark = getSparkSedonaSession(
            spark_platform=SparkPlatform.LOCAL,
            app_name="LocalTest",
            extra_spark_conf={
                "spark.driver.memory": "2g",
                "spark.executor.memory": "1g",
            },
        )

        # Create a temporary view with coordinates
        data = [(1.0, 2.0), (3.0, 4.0), (5.0, 6.0)]
        columns = ["longitude", "latitude"]
        df = self.spark.createDataFrame(data, columns)
        df.createOrReplaceTempView("coordinates")

    @classmethod
    @override
    def tearDown(self):
        self.spark.stop()

    def testDefaultSparkProperties(self):
        self.assertEqual(
            KryoSerializer.getName, self.spark.conf.get("spark.serializer")
        )
        self.assertEqual(
            SedonaKryoRegistrator.getName,
            self.spark.conf.get("spark.kryo.registrator"),
        )
        self.assertEqual(
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
            self.spark.conf.get("spark.hadoop.fs.s3.impl"),
        )
        jars = cast("str", self.spark.conf.get("spark.jars.packages"))
        self.assertTrue(":sedona-spark" in jars)
        self.assertTrue(":geotools-wrapper:" in jars)
        self.assertTrue(":hadoop-aws:" in jars)

    def testCustomSparkProperties(self):
        self.assertEqual("2g", self.spark.conf.get("spark.driver.memory"))
        self.assertEqual("1g", self.spark.conf.get("spark.executor.memory"))

    def testSessionSparkProperty(self):
        self.spark.conf.set("spark.sql.shuffle.partitions", "123")
        self.assertEqual("123", self.spark.conf.get("spark.sql.shuffle.partitions"))

    def testIsLocalSpark(self):
        self.assertTrue(isLocalSpark(self.spark))

    def testSedonaSql(self):
        self.spark.sql(
            "SELECT ST_Point(longitude, latitude) AS point FROM coordinates"
        ).createOrReplaceTempView("points")

        points_df = self.spark.sql("SELECT ST_AsText(point) AS wkt FROM points")
        points = points_df.collect()
        actual_points = [row["wkt"] for row in points]
        expected_points = ["POINT (1 2)", "POINT (3 4)", "POINT (5 6)"]
        self.assertEqual(expected_points, actual_points)


@pytest.mark.spark
@needs_spark
class TestHadoopAwsInstaller(unittest.TestCase):
    @classmethod
    @override
    def setUp(self):
        self.hadoopAwsInstaller = HadoopAwsInstaller()
        self.jarPackages = self.hadoopAwsInstaller.install()
        self.hadoopVersion = self.hadoopAwsInstaller._getInstalledVersion()

    def testVersion(self):
        self.assertIsNotNone(self.hadoopVersion)

    def testJarPackages(self):
        self.assertEqual(1, len(self.jarPackages))
        self.assertEqual(
            f"org.apache.hadoop:hadoop-aws:{self.hadoopVersion}", self.jarPackages[0]
        )


@pytest.mark.spark
@needs_spark
class TestMockS3WithDummyAuth(unittest.TestCase):
    @classmethod
    @override
    def setUp(self):
        self.motoServer = ThreadedMotoServer(port=0)
        self.motoServer.start()
        host, port = self.motoServer.get_host_and_port()
        self.motoServerEndpoint = f"http://{host}:{port}"
        self.spark = getSparkSedonaSession(
            spark_platform=SparkPlatform.LOCAL,
            app_name="MockS3DummyAuth",
            extra_spark_conf={
                "spark.hadoop.fs.s3a.endpoint": f"{self.motoServerEndpoint}",
                "spark.hadoop.fs.s3a.access.key": "dummy_for_moto",
                "spark.hadoop.fs.s3a.secret.key": "dummy_for_moto",
                "spark.hadoop.fs.s3.impl.disable.cache": "true",
                "spark.hadoop.fs.s3a.impl.disable.cache": "true",
            },
        )

    @classmethod
    @override
    def tearDown(self):
        self.spark.stop()
        self.motoServer.stop()

    @mock_aws
    def testS3AccessFromSpark(self):
        s3_client = boto3.client(
            "s3", region_name="us-east-1", endpoint_url=self.motoServerEndpoint
        )
        bucket = "mock-bucket"
        s3_client.create_bucket(Bucket=bucket)
        s3_client.put_object(
            Bucket=bucket, Key="data/test.csv", Body="id,name\n1,Alice\n2,Bob"
        )

        s3_path = "s3://mock-bucket/data/test.csv"
        df = self.spark.read.csv(s3_path, header=True, inferSchema=True)
        df.show()

        self.assertEqual(df.count(), 2)
        self.assertEqual(df.columns, ["id", "name"])

        data = df.collect()
        self.assertEqual(data[0]["id"], 1)
        self.assertEqual(data[0]["name"], "Alice")
        self.assertEqual(data[1]["id"], 2)
        self.assertEqual(data[1]["name"], "Bob")


@pytest.mark.spark
@needs_spark
class TestMockS3NoAuth(unittest.TestCase):
    @classmethod
    @override
    def setUp(self):
        self.motoServer = ThreadedMotoServer(port=0)
        self.motoServer.start()
        host, port = self.motoServer.get_host_and_port()
        self.motoServerEndpoint = f"http://{host}:{port}"
        self.spark = getSparkSedonaSession(
            spark_platform=SparkPlatform.LOCAL,
            app_name="MockS3NoAuth",
            extra_spark_conf={
                "spark.hadoop.fs.s3a.endpoint": f"{self.motoServerEndpoint}",
                "spark.hadoop.fs.s3.impl.disable.cache": "true",
                "spark.hadoop.fs.s3a.impl.disable.cache": "true",
                "spark.hadoop.fs.s3a.aws.credentials.provider": (
                    "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider"
                ),
            },
        )

    @classmethod
    @override
    def tearDown(self):
        self.spark.stop()
        self.motoServer.stop()

    @mock_aws
    def testS3AccessFromSpark(self):
        s3_client = boto3.client(
            "s3", region_name="us-east-1", endpoint_url=self.motoServerEndpoint
        )
        bucket = "mock-bucket"
        s3_client.create_bucket(Bucket=bucket, ACL="public-read")
        s3_client.put_object(
            Bucket=bucket,
            Key="data/test.csv",
            Body="id,name\n1,Alice\n2,Bob",
            ACL="public-read",
        )

        s3_path = "s3://mock-bucket/data/test.csv"
        df = self.spark.read.csv(s3_path, header=True, inferSchema=True)
        df.show()

        self.assertEqual(df.count(), 2)
        self.assertEqual(df.columns, ["id", "name"])

        data = df.collect()
        self.assertEqual(data[0]["id"], 1)
        self.assertEqual(data[0]["name"], "Alice")
        self.assertEqual(data[1]["id"], 2)
        self.assertEqual(data[1]["name"], "Bob")


if __name__ == "__main__":
    unittest.main()

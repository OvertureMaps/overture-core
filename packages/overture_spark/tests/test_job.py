import unittest
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import Mock, patch

import pytest
from typing_extensions import override

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

from overture_spark.contract import (
    ContractValidationError,
    JobContract,
    config_param,
    input_param,
)
from overture_spark.job import (
    JobResult,
    MissingParameterError,
    SparkSedonaJob,
    UndeclaredParameterError,
    is_unset,
    pretty_print_elapsed_time,
)
from overture_spark.plan import PlanTooLargeError

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None


@pytest.mark.spark
@pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)
class TestInvalidJob(unittest.TestCase):
    def testInvalidJob(self):
        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                self.spark.sql("SELECT ST_NotExistingSedonaFunction(1, 1)").show()

        result = JobTest().run()
        self.assertFalse(result.isSuccess)
        self.assertTrue(result.elapsed > 0.0)
        self.assertIsNotNone(result.exception)
        self.assertIsNotNone(result.exception_traceback)


@pytest.mark.spark
@pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)
class TestRealSedonaJob(unittest.TestCase):
    def testJobWithoutParameters(self):
        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                self.spark.sql("SELECT ST_Point(1, 2)").show()

        result = JobTest().run()
        self.assertTrue(result.isSuccess)
        self.assertTrue(result.elapsed > 0.0)
        self.assertIsNone(result.exception)
        self.assertTrue(result.exception_traceback == [])

    def testJobWithParameters(self):
        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                long = self.get_param("long")
                lat = self.get_param("lat")
                point = f"{long}, {lat}"

                data = [
                    ("1", "POINT (30 10)"),
                    ("2", "POINT (10 30)"),
                    ("3", "POINT (20 20)"),
                    ("4", "LINESTRING (30 10, 10 30, 40 40)"),
                ]

                columns = ["id", "geometry"]
                df = self.spark.createDataFrame(data, columns)
                df.show()

                self.spark.sql(f"SELECT ST_Point({point})").show()
                self.log_data("point", point)

        result = JobTest().run(params={"long": 1, "lat": 2})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("1, 2", result.data["point"])
        self.assertTrue(result.elapsed > 0.0)
        self.assertIsNone(result.exception)
        self.assertTrue(result.exception_traceback == [])


class JobBaseMockSpark(SparkSedonaJob):
    """Base for tests that exercise SparkSedonaJob's plain-Python logic
    (params, logging) without a real Spark session — a plain ``Mock()``
    stands in for ``self.spark`` since these tests never call into it, so
    they don't need pyspark installed at all."""

    def __init__(self):
        SparkSedonaJob.__init__(self)
        self.spark = Mock()


class TestSparkSessionGuard(unittest.TestCase):
    class JobTest(SparkSedonaJob):
        @override
        def execute_job(self):
            pass

    def testSparkPropertyRaisesBeforeInitialization(self):
        with self.assertRaisesRegex(
            RuntimeError,
            "Spark session is not initialized",
        ):
            _ = self.JobTest().spark

    def testSparkPropertySetterStoresAndClearsSession(self):
        job = self.JobTest()
        session = cast("SparkSession", Mock())

        job.spark = session
        self.assertIs(job.spark, session)

        job.spark = None
        with self.assertRaises(RuntimeError):
            _ = job.spark

    def testRunDoesNotInitializeAnInjectedSession(self):
        job = self.JobTest()
        job.spark = cast("SparkSession", Mock())

        with patch.object(
            job,
            "init_spark_for_platform",
            side_effect=AssertionError("must not reinitialize"),
        ):
            result = job.run()

        self.assertTrue(result.isSuccess)

    def testRunCapturesInitializationFailureInJobResult(self):
        with patch.object(
            SparkSedonaJob,
            "init_spark_for_platform",
            side_effect=RuntimeError("spark init failed"),
        ):
            result = self.JobTest().run()

        self.assertFalse(result.isSuccess)
        assert isinstance(result.exception, RuntimeError)
        self.assertEqual("spark init failed", str(result.exception))


class TestJobParameters(unittest.TestCase):
    def testMissingParameterWithoutDefault(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.get_param("missing")

        result = JobTest().run()
        self.assertFalse(result.isSuccess)
        assert isinstance(result.exception, MissingParameterError)
        self.assertEqual("missing", result.exception.param_name)

    def testMissingParameterWithDefault(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                p = self.get_param("missing", default_value="123")

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertIsNone(result.exception)

    def testMissingParameterWithEmptyDefault(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.get_param("missing", default_value=" ")

        result = JobTest().run()
        self.assertFalse(result.isSuccess)
        assert isinstance(result.exception, MissingParameterError)
        self.assertEqual("missing", result.exception.param_name)

    def testOverrideDefaultValue(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.get_param("provided", default_value=123)

        result = JobTest().run({"provided": 456})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertIsNone(result.exception)
        self.assertEqual(456, result.params["provided"])


class _ParamJob(JobBaseMockSpark):
    def __init__(self, params):
        super().__init__()
        self.result.params = params

    @override
    def execute_job(self):
        pass


@pytest.mark.parametrize("value", [None, "", "  ", "none", "None", " NULL "])
def test_unset_param_uses_default_or_raises(value):
    assert is_unset(value)
    job = _ParamJob({"p": value})
    assert job.get_param("p", "dflt", is_required=False) == "dflt"
    with pytest.raises(MissingParameterError):
        job.get_param("p")


@pytest.mark.parametrize("value", ["nonesuch", "0", 0, False])
def test_set_param_is_returned(value):
    assert not is_unset(value)
    assert _ParamJob({"p": value}).get_param("p", "dflt") == value


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("s3://bucket/key", "s3a://bucket/key"),
        ("s3a://bucket/key", "s3a://bucket/key"),
        ("prefix/s3://bucket/key", "prefix/s3://bucket/key"),
        ("file:///tmp/key", "file:///tmp/key"),
    ],
)
def test_get_param_converts_only_leading_s3_uri(value, expected):
    assert _ParamJob({"p": value}).get_param("p") == expected


@pytest.mark.parametrize(
    "params, expected",
    [
        ({"flag": "true"}, True),
        ({"flag": " TRUE "}, True),
        ({"flag": "False"}, False),
        ({"flag": True}, True),
        ({"flag": False}, False),
        ({"flag": "none"}, True),
        ({}, True),
    ],
)
def test_get_bool_param(params, expected):
    assert _ParamJob(params).get_bool_param("flag", True) is expected


@pytest.mark.parametrize("value", ["ture", "1", "yes"])
def test_get_bool_param_rejects_other_values(value):
    with pytest.raises(ValueError, match="flag"):
        _ParamJob({"flag": value}).get_bool_param("flag", False)


class TestGetTestAreaParam(unittest.TestCase):
    """get_test_area_param() returns "" for an unset param (see is_unset),
    and joins a bbox that a DAG with render_template_as_native_obj=True
    literal_evals into a list of floats.
    """

    def testUnset(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("", result.data["test_area"])

    def testNoneSentinelString(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run({"test_area": "None"})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("", result.data["test_area"])

    def testLowercaseNoneSentinel(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run({"test_area": "none"})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("", result.data["test_area"])

    def testBboxString(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run({"test_area": "-1,-1,2,2"})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("-1,-1,2,2", result.data["test_area"])

    def testNativeObjBboxList(self):
        """A DAG with render_template_as_native_obj=True literal_evals a
        templated bbox into a list of floats instead of leaving it a string."""

        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run({"test_area": [-1.0, -1.0, 2.0, 2.0]})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("-1.0,-1.0,2.0,2.0", result.data["test_area"])

    def testNativeObjBboxTuple(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("test_area", self.get_test_area_param())

        result = JobTest().run({"test_area": (-1.0, -1.0, 2.0, 2.0)})
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("-1.0,-1.0,2.0,2.0", result.data["test_area"])

    def testInvalidFormatRaises(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.get_test_area_param()

        result = JobTest().run({"test_area": "1,2,3"})
        self.assertFalse(result.isSuccess)
        self.assertIsInstance(result.exception, ValueError)


class TestLogData(unittest.TestCase):
    def testLogString(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("k", "v")

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual("v", result.data["k"])

    def testLogInt(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("k", 123)

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual(123, result.data["k"])

    def testLogDict(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log_data("k", {"abc": 123})

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertEqual({"abc": 123}, result.data["k"])


class TestJobResult(unittest.TestCase):
    def testLogAppendsMessage(self):
        result = JobResult()
        result.log("hello")
        self.assertEqual(["hello"], result.messages)

    def testToJsonIncludesExceptionAsString(self):
        result = JobResult()
        result.exception = ValueError("boom")
        result.exception_traceback = ["Traceback...", "ValueError: boom"]
        result.params = {"a": 1}
        result.data = {"b": 2}
        as_json = result.to_json()
        self.assertEqual("boom", as_json["exception"])
        self.assertEqual(
            ["Traceback...", "ValueError: boom"], as_json["exception_traceback"]
        )
        self.assertEqual({"a": 1}, as_json["params"])
        self.assertEqual({"b": 2}, as_json["data"])

    def testToJsonExceptionIsNoneWhenNoException(self):
        self.assertIsNone(JobResult().to_json()["exception"])


class TestPrettyPrintElapsedTime(unittest.TestCase):
    def testFormatsHoursMinutesSecondsMilliseconds(self):
        self.assertEqual("01:02:03.004", pretty_print_elapsed_time(3723004))


class TestLog(unittest.TestCase):
    """SparkSedonaJob.log() itself, distinct from TestLogData's log_data()."""

    def testLogStringMessage(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log("plain message")

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertTrue(any("plain message" in m for m in result.messages))

    def testLogDictMessage(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.log({"k": "v"})

        result = JobTest().run()
        self.assertTrue(result.isSuccess, msg="\n".join(result.exception_traceback))
        self.assertIn({"k": "v"}, result.messages)


class TestRunInvalidParams(unittest.TestCase):
    def testInvalidJsonParamsMarksJobFailed(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                pass

        result = JobTest().run("not-json")
        self.assertFalse(result.isSuccess)
        self.assertIn("Cannot parse params", str(result.exception))

    def testUncontractedJobStartsSparkBeforeParsingParams(self):
        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                pass

        with patch.object(
            SparkSedonaJob, "init_spark_for_platform", autospec=True
        ) as init:
            result = JobTest().run("not-json")

        init.assert_called_once()
        self.assertIn("Cannot parse params", str(result.exception))


class _ContractJob(SparkSedonaJob):
    CONTRACT = JobContract(
        input_param("input_path", kind="parquet"),
        config_param("run_id"),
        config_param("limit", "integer", default=10),
        config_param("dry_run", "boolean", default=False),
        config_param("token", required=False, secret=True),
    )

    def __init__(self):
        super().__init__()
        self.seen: dict[str, Any] = {}

    @override
    def execute_job(self):
        self.seen = {
            "input_path": self.get_param("input_path"),
            "limit": self.get_param("limit", default_value=99),
            "dry_run": self.get_bool_param("dry_run", True),
            "token": self.get_param("token", is_required=False),
        }


class TestContractRun:
    def test_validated_params_reach_the_job(self, capsys):
        job = _ContractJob()
        job.spark = cast("SparkSession", Mock())
        result = job.run(
            '{"input_path": "s3://b/in", "run_id": "r1", "limit": "5", '
            '"dry_run": "True", "token": "hunter2"}'
        )

        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert result.params == {
            "input_path": "s3://b/in",
            "run_id": "r1",
            "limit": 5,
            "dry_run": True,
            "token": "hunter2",
        }
        assert job.seen == {
            "input_path": "s3a://b/in",
            "limit": 5,
            "dry_run": True,
            "token": "hunter2",
        }
        out = capsys.readouterr().out
        assert '"token": "***"' in out
        assert "hunter2" not in out

    def test_contract_defaults_win_over_get_param_defaults(self):
        job = _ContractJob()
        job.spark = cast("SparkSession", Mock())
        result = job.run({"input_path": "/tmp/in", "run_id": "r1"})

        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert job.seen == {
            "input_path": "/tmp/in",
            "limit": 10,
            "dry_run": False,
            "token": None,
        }

    def test_invalid_params_fail_before_spark_and_execute_job(self):
        job = _ContractJob()
        with (
            patch.object(
                job,
                "init_spark_for_platform",
                side_effect=AssertionError("must not start Spark"),
            ),
            patch.object(
                job, "execute_job", side_effect=AssertionError("must not run")
            ),
        ):
            result = job.run({"input_path": "in", "limit": "ten", "extra": 1})

        assert not result.isSuccess
        assert isinstance(result.exception, ContractValidationError)
        assert result.exception.problems == (
            "input_path: expected a URI with a scheme or an absolute path, got 'in'",
            "run_id: missing required config parameter",
            "limit: expected an integer, got 'ten'",
            "extra: unknown parameter; declare it in the contract or set allow_unknown=True",
        )
        assert result.params == {"input_path": "in", "limit": "ten", "extra": 1}

    def test_invalid_json_does_not_show_secret_values(self):
        job = _ContractJob()
        job.spark = cast("SparkSession", Mock())
        result = job.run('{"run_id": "r1", "token": "hunter2",}')

        assert not result.isSuccess
        message = str(result.exception)
        assert message.startswith("Cannot parse params, invalid json (Expecting")
        assert "not shown because the job declares secret parameters" in message
        assert "hunter2" not in "\n".join([message, *result.exception_traceback])

    def test_valid_params_start_spark_after_validation(self):
        job = _ContractJob()
        calls = []

        def init_spark(*args, **kwargs):
            calls.append(dict(job.result.params))
            job.spark = cast("SparkSession", Mock())
            return job

        with patch.object(job, "init_spark_for_platform", side_effect=init_spark):
            result = job.run({"input_path": "/in", "run_id": "r1"})

        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert calls == [result.params]

    def test_get_param_rejects_undeclared_names(self):
        class JobTest(_ContractJob):
            @override
            def execute_job(self):
                self.get_param("test_area", "", is_required=False)

        job = JobTest()
        job.spark = cast("SparkSession", Mock())
        result = job.run({"input_path": "/in", "run_id": "r1"})

        assert not result.isSuccess
        assert isinstance(result.exception, UndeclaredParameterError)
        assert result.exception.param_name == "test_area"
        assert "not declared in JobTest.CONTRACT" in str(result.exception)

    def test_allow_unknown_passes_and_warns_on_undeclared_names(self):
        class JobTest(SparkSedonaJob):
            CONTRACT = JobContract(config_param("run_id"), allow_unknown=True)

            @override
            def execute_job(self):
                self.log_data("legacy", self.get_param("legacy"))

        job = JobTest()
        job.spark = cast("SparkSession", Mock())
        result = job.run({"run_id": "r1", "legacy": "x"})

        assert result.isSuccess, "\n".join(result.exception_traceback)
        assert result.data["legacy"] == "x"
        assert any(
            "WARNING: parameter 'legacy' is not declared in JobTest.CONTRACT" in m
            for m in result.messages
        )


class TestCheckPlanSize(unittest.TestCase):
    class _Job(JobBaseMockSpark):
        @override
        def execute_job(self):
            pass

    @staticmethod
    def _df(chars):
        df = Mock()
        analyzed = df._jdf.queryExecution.return_value.analyzed.return_value
        analyzed.toString.return_value = "a" * chars
        return df

    def testUnderLimitLogsSizeOnly(self):
        job = self._Job()
        self.assertEqual(10, job.check_plan_size(self._df(10), max_chars=100))
        self.assertTrue(any("plan size: 10 chars" in m for m in job.result.messages))
        self.assertFalse(any("WARNING" in m for m in job.result.messages))

    def testOverLimitWarnsByDefault(self):
        job = self._Job()
        self.assertEqual(
            200, job.check_plan_size(self._df(200), max_chars=100, name="final")
        )
        self.assertTrue(any("WARNING: final plan" in m for m in job.result.messages))

    def testOverLimitRaisesWhenFail(self):
        with self.assertRaises(PlanTooLargeError):
            self._Job().check_plan_size(self._df(200), max_chars=100, fail=True)

    def testFailRunMarksJobFailed(self):
        class JobTest(JobBaseMockSpark):
            @override
            def execute_job(self):
                self.check_plan_size(TestCheckPlanSize._df(200), 100, fail=True)

        result = JobTest().run()
        self.assertFalse(result.isSuccess)
        self.assertIsInstance(result.exception, PlanTooLargeError)


class TestCheckOutputWritable(unittest.TestCase):
    class _ConcreteJob(JobBaseMockSpark):
        @override
        def execute_job(self):
            pass

    def _fs_mock(self, job):
        jvm = job.spark._jvm
        return jvm.org.apache.hadoop.fs.FileSystem.get.return_value

    def testCreatesMissingDirectoryAndWritesProbeFile(self):
        job = self._ConcreteJob()
        fs = self._fs_mock(job)
        fs.exists.return_value = False
        fs.mkdirs.return_value = True
        stream = fs.create.return_value

        job.check_output_writable("s3://bucket/prefix")

        jvm = cast("Any", job.spark._jvm)
        jvm.java.net.URI.assert_called_once_with("s3a://bucket/prefix")
        fs.mkdirs.assert_called_once()
        stream.write.assert_called_once_with(0)
        stream.close.assert_called_once()
        fs.delete.assert_called_once()

    def testLeavesS3SchemeInsideOutputPathUnchanged(self):
        job = self._ConcreteJob()
        fs = self._fs_mock(job)
        fs.exists.return_value = True

        job.check_output_writable("/tmp/prefix/s3://bucket/key")

        jvm = cast("Any", job.spark._jvm)
        jvm.java.net.URI.assert_called_once_with("/tmp/prefix/s3://bucket/key")

    def testRaisesPermissionErrorWhenMkdirsFails(self):
        job = self._ConcreteJob()
        fs = self._fs_mock(job)
        fs.exists.return_value = False
        fs.mkdirs.return_value = False

        with self.assertRaises(PermissionError):
            job.check_output_writable("s3://bucket/prefix")

    def testRaisesPermissionErrorWhenWriteFails(self):
        job = self._ConcreteJob()
        fs = self._fs_mock(job)
        fs.exists.return_value = True
        stream = fs.create.return_value
        stream.write.side_effect = OSError("disk full")

        with self.assertRaises(PermissionError):
            job.check_output_writable("s3://bucket/prefix")
        fs.delete.assert_called_once()

    def testRaisesRuntimeErrorWhenSparkUninitialized(self):
        class _UninitializedJob(SparkSedonaJob):
            @override
            def execute_job(self):
                pass

        with self.assertRaises(RuntimeError):
            _UninitializedJob().check_output_writable("s3://bucket/prefix")


@pytest.mark.spark
@pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)
class TestInitSparkForPlatformInvalidConf(unittest.TestCase):
    """init_spark_for_platform imports pyspark.sql.SQLContext at the top of
    the method (see its lazy-import note in job.py), so this needs the
    sql-spark extra even though the invalid-JSON error it raises here never
    reaches a real Spark session."""

    def testInvalidExtraSparkConfRaisesBeforeBuildingSession(self):
        class JobTest(SparkSedonaJob):
            @override
            def execute_job(self):
                pass

        job = JobTest()
        with self.assertRaises(Exception):
            job.init_spark_for_platform(extra_spark_conf="not-json")


if __name__ == "__main__":
    unittest.main()

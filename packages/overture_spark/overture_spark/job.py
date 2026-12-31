"""Base class for Spark/Sedona jobs, with job results and parameter handling."""

from __future__ import annotations

import json
import time
import traceback
from abc import ABC, abstractmethod
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

from overture_spark import SparkPlatform, getSparkSedonaSession
from overture_spark.contract.model import JobContract, is_unset
from overture_spark.hadoop_fs import to_s3a
from overture_spark.plan import DEFAULT_MAX_PLAN_CHARS, PlanTooLargeError, plan_size
from overture_spark.test_area import filter_df_to_area, validate_area

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession, SQLContext


def pretty_print_elapsed_time(elapsed_ms: float) -> str:
    """
    Converts and pretty-prints the elapsed time from milliseconds to
    hours, minutes, seconds, and milliseconds.
    """
    seconds, milliseconds = divmod(elapsed_ms, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{int(hours):02}:{int(minutes):02}:{int(seconds):02}.{int(milliseconds):03}"


class MissingParameterError(Exception):
    """A required job parameter is unset.

    Attributes:
        param_name: Name of the missing parameter.
    """

    def __init__(self, param_name: str) -> None:
        super().__init__(f"Missing required parameter: '{param_name}'")
        self.param_name = param_name


class UndeclaredParameterError(LookupError):
    """A job read a parameter that its strict ``CONTRACT`` does not declare.

    Attributes:
        param_name: Name of the undeclared parameter.
    """

    def __init__(self, param_name: str, job_name: str) -> None:
        super().__init__(
            f"Parameter '{param_name}' is not declared in {job_name}.CONTRACT; "
            "declare it, or set allow_unknown=True while migrating"
        )
        self.param_name = param_name


class JobResult:
    """
    Base class for storing the results of a job.

    Attributes:
        isSuccess (bool): Indicates if the job was successful.
        messages (list of str): List to store messages logged during the job.
        elapsed (float): Time in milliseconds taken by the job.
        exception (Exception): Exception that was raised during the job, if any.
        params (dict): Parameters with which the job was run.
    """

    def __init__(self) -> None:
        self.isSuccess: bool = False
        self.messages: list[Any] = []
        self.elapsed: float = 0.0
        self.exception: Exception | None = None
        self.exception_traceback: list[str] = []
        self.params: dict[str, Any] = {}
        self.data: dict[str, Any] = {}

    def log(self, message: Any) -> None:
        """
        Adds a message to the result's messages

        Args:
            message (str): The message to log.
        """
        self.messages.append(message)

    def to_json(self) -> dict[str, Any]:
        """
        Converts the result object to a dict that can be serialized as JSON string.
        """
        return {
            "isSuccess": self.isSuccess,
            "messages": self.messages,
            "elapsed": self.elapsed,
            "exception": str(self.exception) if self.exception else None,
            "exception_traceback": self.exception_traceback,
            "params": self.params,
            "data": self.data,
        }


class SparkSedonaJob(ABC):
    """Cluster-side base class for Overture Spark/Sedona jobs.

    Subclass and implement ``execute_job()``. The platform runner (Glue script,
    Databricks notebook, Wherobots runner — supplied by ``overture-airflow-provider``)
    instantiates the subclass and calls ``run()`` on the executor; ``run()``
    lazily builds the configured Sedona ``SparkSession`` via
    ``init_spark_for_platform()`` (platform autodetected) unless one was injected.

    This class knows nothing about Airflow or job submission — that is the
    provider/factory's responsibility. It only defines how a job executes once it is
    already running on a cluster.

    Attributes:
        CONTRACT: Optional declaration of the parameters the job accepts. When
            set, ``run()`` validates parameters against it before building a
            Spark session, and ``get_param`` rejects undeclared names. See
            ``overture_spark.contract``.
    """

    CONTRACT: ClassVar[JobContract | None] = None

    def __init__(self) -> None:
        self.spark_platform: SparkPlatform | None = None
        self._spark: SparkSession | None = None
        self.start: float = 0.0
        self.result: JobResult = self.get_result()
        self.sql: SQLContext | None = None

    @property
    def spark(self) -> "SparkSession":
        """Return the initialized Spark session.

        Raises:
            RuntimeError: If initialization or session injection has not completed.
        """
        if self._spark is None:
            raise RuntimeError(
                "Spark session is not initialized; call init_spark_for_platform() first"
            )
        return self._spark

    @spark.setter
    def spark(self, value: SparkSession | None) -> None:
        self._spark = value

    def init_spark_for_platform(
        self,
        spark_platform: SparkPlatform | None = None,
        extra_spark_conf: str | dict[str, str] = "{}",
    ) -> Self:
        """Build the Spark session and SQL context for the job.

        Args:
            spark_platform: Target platform; autodetected when omitted.
            extra_spark_conf: Spark configuration as a dict or JSON object string.

        Returns:
            This job.

        Raises:
            Exception: If ``extra_spark_conf`` is not valid JSON.
        """
        # Lazy: this is the only place SparkSedonaJob touches pyspark directly,
        # matching getSparkSedonaSession's lazy-import convention.
        from pyspark.sql import SQLContext

        self.spark_platform = spark_platform or SparkPlatform.autodetect()
        if isinstance(extra_spark_conf, str):
            try:
                self.log("Parsing extra_spark_conf json")
                extra_spark_conf_dict = json.loads(extra_spark_conf)
            except Exception as parse_exc:
                raise Exception(
                    f"Cannot parse extra_spark_conf, invalid json: [{extra_spark_conf}]"
                ) from parse_exc
        else:
            extra_spark_conf_dict = extra_spark_conf
        self.spark = getSparkSedonaSession(
            spark_platform=self.spark_platform, extra_spark_conf=extra_spark_conf_dict
        )
        self.sql = SQLContext(
            sparkContext=self.spark.sparkContext, sparkSession=self.spark
        )

        return self

    def get_result(self) -> JobResult:
        """Create the job's result object; override to use a subclass."""
        # Default implementation of initializing a result
        # This can be overridden by child classes
        return JobResult()

    def log(self, message: Any) -> None:
        """Logs a message into the result object and prints it to stdout."""
        # TODO: where (else) do we want to log these?
        timestamp = datetime.now().isoformat()
        if isinstance(message, dict) or isinstance(message, list):
            print(timestamp)
            print(json.dumps(message, indent=4))
            self.result.messages.append(message)
        else:
            message_w_timestamp = f"[{timestamp}] {message}"
            self.result.messages.append(message_w_timestamp)
            print(message_w_timestamp)

    def log_data(self, key: str, value: Any, is_secret: bool = False) -> None:
        """Adds a key-value pair of information to the result object and also prints it."""
        if not is_secret:
            print(
                f"[{datetime.now().isoformat()}] {key}: {json.dumps(value, indent=4)}"
            )
        self.result.data[key] = value

    def check_output_writable(self, output_path: str) -> None:
        """Verify that the output path is writable before starting processing.

        Args:
            output_path: The output URI or local path to verify.

        Raises:
            RuntimeError: If the Spark session is not initialized.
            PermissionError: If the output directory or write probe cannot be created.
        """
        spark = self.spark
        output_path = to_s3a(output_path)
        self.log(f"Checking output path is writable: {output_path}")
        jvm = cast("Any", spark._jvm)
        uri = jvm.java.net.URI(output_path)
        conf = cast("Any", spark._jsc).hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
        dir_path = jvm.org.apache.hadoop.fs.Path(output_path.rstrip("/"))
        if not fs.exists(dir_path):
            # Mirror Spark's behavior by ensuring the output directory exists.
            # If we cannot create it, treat this as a permissions / writability failure.
            if not fs.mkdirs(dir_path):
                raise PermissionError(f"Cannot create output directory: {output_path}")
        test_file = jvm.org.apache.hadoop.fs.Path(dir_path, "_write_precheck")
        try:
            stream = fs.create(test_file, True)
            try:
                stream.write(0)
            finally:
                stream.close()
        except Exception as exc:
            # Include the underlying exception details to make debugging easier.
            self.log(
                f"Failed to verify output path writability for {output_path}: "
                f"{exc.__class__.__name__}: {exc}"
            )
            raise PermissionError(
                f"Output path is not writable: {output_path}. "
                f"Underlying error: {exc.__class__.__name__}: {exc}"
            ) from exc
        finally:
            try:
                fs.delete(test_file, False)
            except Exception:
                pass

    def check_plan_size(
        self,
        df: DataFrame,
        max_chars: int = DEFAULT_MAX_PLAN_CHARS,
        fail: bool = False,
        name: str = "DataFrame",
    ) -> int:
        """Opt-in guard: measure df's plan before an expensive action.

        Logs a warning when the plan string exceeds ``max_chars``, or raises
        ``PlanTooLargeError`` when ``fail`` is set, so a runaway plan fails
        fast instead of killing the driver hours in. The size is the true plan
        string length even when ``spark.sql.maxPlanStringLength`` truncates the
        string. Measuring renders the plan on the driver, so call it once
        before the final write, not on every action. Returns the measured size.
        """
        size = plan_size(df)
        self.log(f"{name} plan size: {size:,} chars (limit {max_chars:,})")
        if size > max_chars:
            if fail:
                raise PlanTooLargeError(size, max_chars)
            self.log(
                f"WARNING: {name} plan exceeds {max_chars:,} chars; the driver "
                "may run out of memory rendering it"
            )
        return size

    @abstractmethod
    def execute_job(self) -> None:
        """
        Abstract method that defines the main logic of the job which should be implemented by child classes.
        """

    def run(self, params: dict[str, Any] | str = "{}") -> JobResult:
        """Run `execute_job` and capture the outcome.

        A session is built first if none exists. When the class sets
        ``CONTRACT``, parameters are validated before the session is built
        and replaced by the validated values, with defaults applied; invalid
        parameters fail the run with a ``ContractValidationError``. Exceptions
        are not raised; they are recorded on the returned result.

        Args:
            params: Job parameters as a dict or JSON object string.

        Returns:
            The job result; check ``isSuccess``.
        """
        try:
            self.start = time.time()
            contract = self.CONTRACT
            if contract is None:
                if self._spark is None:
                    self.init_spark_for_platform()
                self.log(f"Starting job {self.__class__.__name__}")
                self.result.params = self._parse_params(params)
                print(json.dumps(self.result.params, indent=4))
            else:
                # Check parameters before paying for a Spark session.
                self.log(f"Starting job {self.__class__.__name__}")
                self.result.params = self._parse_params(
                    params, hide_text=any(spec.secret for spec in contract)
                )
                self.log("Validating params against the job contract")
                self.result.params = contract.validate(self.result.params)
                print(json.dumps(contract.redact(self.result.params), indent=4))
                if self._spark is None:
                    self.init_spark_for_platform()
            self.log("Executing job...")
            self.execute_job()
            self.result.isSuccess = True
        except Exception as e:
            self.result.exception = e
            self.result.exception_traceback = traceback.format_exc().splitlines()
            self.log("Job failed, see result.exception for details")
        finally:
            end = time.time()
            self.result.elapsed = (end - self.start) * 1000  # Convert to milliseconds
            self.log(f"Elapsed: {pretty_print_elapsed_time(self.result.elapsed)}")

        return self.result

    def _parse_params(
        self, params: dict[str, Any] | str, hide_text: bool = False
    ) -> dict[str, Any]:
        if not isinstance(params, str):
            return params
        try:
            self.log("Parsing params json")
            return json.loads(params)
        except Exception as parse_exc:
            if hide_text:
                # The text may hold secret values; json's message has only the position.
                raise Exception(
                    f"Cannot parse params, invalid json ({parse_exc}); text of "
                    f"{len(params)} chars not shown because the job declares "
                    "secret parameters"
                ) from None
            raise Exception(
                f"Cannot parse params, invalid json: [{params}]"
            ) from parse_exc

    def get_param(
        self,
        param_name: str,
        default_value: Any = None,
        is_required: bool = True,
    ) -> Any:
        """Return a job parameter.

        On a job with a ``CONTRACT``, the contract's default has already been
        applied, so it wins over ``default_value``. Reading a name the
        contract does not declare raises, or with ``allow_unknown`` logs a
        warning.

        Args:
            param_name: The parameter name to read.
            default_value: The value to use when the parameter is unset.
            is_required: Whether to raise when the parameter and default are unset.

        Returns:
            The parameter value, or ``default_value`` when the parameter is unset.

        Raises:
            MissingParameterError: If the parameter is required and remains unset.
            UndeclaredParameterError: If the job's ``CONTRACT`` does not
                declare the parameter and does not allow unknown parameters.
        """
        contract = self.CONTRACT
        if contract is not None and param_name not in contract:
            if not contract.allow_unknown:
                raise UndeclaredParameterError(param_name, self.__class__.__name__)
            self.log(
                f"WARNING: parameter '{param_name}' is not declared in "
                f"{self.__class__.__name__}.CONTRACT"
            )
        params = (self.result.params if self.result else None) or {}
        value: Any = params.get(param_name)
        if is_unset(value):
            value = default_value
        if is_unset(value):
            if is_required:
                raise MissingParameterError(param_name)
            return default_value

        if isinstance(value, str):
            value = to_s3a(value.strip())
        return value

    def get_bool_param(self, param_name: str, default_value: bool) -> bool:
        """Read a "true"/"false" param in any case; raise ValueError on
        anything else, so a typo like "ture" fails instead of reading as
        false."""
        value = self.get_param(param_name, str(default_value), is_required=False)
        text = str(value).lower()
        if text not in ("true", "false"):
            raise ValueError(
                f"Parameter '{param_name}' must be 'true' or 'false', got {value!r}"
            )
        return text == "true"

    def get_test_area_param(self) -> str:
        """Optional dev/testing geographic scope.

        Returns the validated 'test_area' param — a bbox
        'min_lon,min_lat,max_lon,max_lat' or a (MULTI)POLYGON WKT — or ""
        for the full planet, including when the param is unset (see
        is_unset). A DAG with render_template_as_native_obj=True
        literal_evals a templated bbox into a list of floats, which is
        joined back into a bbox string.
        """
        test_area = self.get_param("test_area", default_value="", is_required=False)
        if isinstance(test_area, (list, tuple)):
            test_area = ",".join(str(v) for v in test_area)
        if test_area is None:
            test_area = ""
        validate_area(test_area)  # fail fast on a malformed area
        return str(test_area)

    def apply_test_area_filter(
        self,
        df: DataFrame,
        geometry_col: str = "geometry",
        is_wkb: bool = True,
        test_area: str | None = None,
    ) -> DataFrame:
        """Filter df to the job's test_area param; no-op when the param is unset.

        Rows with NULL geometry are kept and invalid geometries do not raise
        (see overture_spark.test_area docs).
        """
        test_area = self.get_test_area_param() if test_area is None else test_area
        if test_area:
            self.log(
                f"Applying test_area filter {test_area} on column '{geometry_col}'"
            )
        return filter_df_to_area(
            df, test_area, geometry_col=geometry_col, is_wkb=is_wkb
        )

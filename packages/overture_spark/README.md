# overture-spark

[![PyPI](https://img.shields.io/pypi/v/overture-spark.svg)](https://pypi.org/project/overture-spark/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-spark.svg)](https://pypi.org/project/overture-spark/)

Portable, framework-agnostic runtime helpers for Overture's Spark jobs.

Documentation: <https://labs.overturemaps.org/overture-core/overture_spark/>

## Writing a job

```python
from overture_spark.job import SparkSedonaJob


class CollectionJob(SparkSedonaJob):
    def execute_job(self) -> None:
        path = self.get_param("input_path")
        self.log(f"Processing {path}")
        df = self.apply_test_area_filter(self.spark.read.parquet(path))
        # ... your logic
```

`get_param` treats `None` and text that is empty, `none` or `null` (any case, after stripping) as unset: an optional param returns its default, and a required one raises `MissingParameterError`. Jobs that read `self.result.params` directly use the same rule through `is_unset(value)`. `get_bool_param(name, default)` returns true for `true` and false for `false`, in any case, and raises `ValueError` on anything else.

`getSparkSedonaSession` (in `overture_spark/__init__.py`) is the one call in this package that actually needs a real Spark/Sedona session — it, and everything downstream of it, imports `pyspark`/`apache-sedona` lazily and only there. Platform detection, version/JAR helpers, and `SparkSedonaJob`'s parameter/logging logic are plain Python and importable without either installed.

## Declaring a job contract

A job can declare the parameters it accepts as a `CONTRACT`, giving each a role: `config` values determine results, `input` values name data the job reads, and `output` values name where it writes. Airflow DAGs and local test scenarios then call the job through the same checked interface, and test tools can bind inputs to fixtures, redirect outputs and record config.

```python
from overture_spark.contract import JobContract, config_param, input_param, output_param
from overture_spark.job import SparkSedonaJob


class CollectionJob(SparkSedonaJob):
    CONTRACT = JobContract(
        input_param("input_path", kind="parquet", description="Features to process"),
        output_param("output_path", kind="parquet"),
        config_param("run_id", description="Run timestamp, e.g. 20261231T000000"),
        config_param("max_features", "integer", default=1000),
        config_param("dry_run", "boolean", default=False),
        config_param("test_area", required=False),
        config_param("api_token", required=False, secret=True),
    )

    def execute_job(self) -> None:
        df = self.spark.read.parquet(self.get_param("input_path"))
        df = self.apply_test_area_filter(df).limit(self.get_param("max_features"))
        if not self.get_param("dry_run"):
            df.write.parquet(self.get_param("output_path"))
```

With a contract, `run(params)` validates the parameters before it builds a Spark session, and fails with a `ContractValidationError` listing every missing, mistyped and unknown parameter. `execute_job` then sees validated values: defaults applied, unset optional parameters as `None`, and text converted to the declared type, so `"5"` becomes `5`, `"True"` becomes `True` and JSON text becomes a list or dict. A `string` also accepts what a DAG with `render_template_as_native_obj=True` makes of number text: a number becomes `str(value)`, and a list or tuple of numbers, such as a bbox `test_area`, is joined with commas. A job therefore gets the same values whether Airflow rendered them as template text, rendered them natively, or a local scenario passed them directly. The types are `string`, `integer`, `number`, `boolean`, `array`, `object` and `uri` (a string with a scheme, such as `s3://` or `file:`, or an absolute path). Unset values follow the `is_unset` rule above. Secret values are masked in the logged parameters and in errors, and secret defaults are never exported.

Parameters the contract doesn't declare are rejected, and `get_param` raises `UndeclaredParameterError` for an undeclared name, because such a parameter could never have been passed. `get_bool_param`, `get_test_area_param` and `apply_test_area_filter` read through `get_param`, so a job that filters by test area declares `test_area`. While migrating a job, `JobContract(..., allow_unknown=True)` passes undeclared parameters through unchanged and logs a warning when the job reads one. Jobs without a contract behave as before.

Tools can read a contract without starting Spark:

```bash
python -m overture_spark.contract mypkg.jobs:CollectionJob
python -m overture_spark.contract --json-schema mypkg.jobs:CollectionJob
```

The first prints `{"job": "mypkg.jobs:CollectionJob", "contract": {...}}`, with a `null` contract for a job that declares none; `describe_job("mypkg.jobs:CollectionJob")` returns the same data in Python. The second prints a JSON Schema (2020-12) of the validated values, with roles in `x-overture-role` and `x-overture-kind` annotations, and fails if the job has no contract. Both record the format version: `contract_version` and `x-overture-contract-version` are `1`. Each command imports the job's module, so it needs the job's package installed, but it doesn't import `pyspark` itself.

## Iceberg table adapters

The Iceberg registry in `overture_core.iceberg.tables.toml` owns durable table identity and schema metadata. `overture_spark.iceberg.schema` translates registered fields into PySpark `StructType` values. `overture_spark.iceberg.tables` verifies namespaces and renders registered fields, partitioning, and table properties as Iceberg DDL.

For example, `overture_spark.entity_violations` owns Violation Store MERGE SQL and Spark row-execution helpers beyond generic table conversion; it does not re-declare the registered table names or schemas.

`verify_namespace_exists(spark, table_name)`, `one_row_per_key_sql(view_name)`, and `violation_counts(violations)` are exported from `overture_spark` for generic Iceberg setup and Violation Store count/migration callers.

## Reaching S3 from Python

Spark's S3A can have per-bucket credentials (`fs.s3a.bucket.<bucket>.*`) that boto3 and PyArrow don't see. Resolve them on the driver, ship the picklable `S3Access` to Python workers, and build clients there:

```python
from overture_spark.s3 import pyarrow_s3_filesystem, resolve_s3_access, s3_client

access = resolve_s3_access(spark, "s3a://bucket/prefix")  # driver only


def write_partition(batches):
    filesystem = pyarrow_s3_filesystem(access)  # paths are "bucket/key"
    s3 = s3_client(access)
    ...
```

`resolve_s3_access` returns S3A's assumed role (`assumed.role.arn`), else its static keys (`access.key`/`secret.key`, with `session.token` if set), plus `endpoint.region`, each preferring the per-bucket setting; a bucket's own keys also win over a global role. Clients assume the role with the Wherobots external ID (`WBC_STINT_ASSUME_ROLE_EXTERNAL_ID`, if set) and refresh it; with nothing configured (e.g. Glue) they use the default credential chain. `boto3_session` and `pyarrow_s3_filesystem` are cached per process; `s3_client(access, **client_kwargs)` builds an S3 client from the cached session and is safe to call from several threads. `boto3`/`pyarrow` are imported lazily: install them yourself or with `overture-spark[s3]`.

## Small file operations on the driver

For a params file, a bundle's file list, or a scratch prefix, go through Spark's Hadoop FileSystem instead of boto3. It already has S3A's credentials on every platform:

```python
from overture_spark.hadoop_fs import delete_prefix, list_files, read_json, write_text

params = read_json(spark, "s3://bucket/params.json")
write_text(spark, "s3://bucket/run-1/_DONE", "")
files = list_files(spark, "s3://bucket/bundle/")
delete_prefix(spark, "s3://bucket/tmp/run-1/")
```

URIs starting with `s3://` are passed to Hadoop as `s3a://`.

`read_text` decodes UTF-8; `read_json` is `json.loads` over it. `write_text` writes UTF-8, replacing any file at the URI. Keep text reads and writes small because their contents pass through py4j.

`file_size(spark, uri)` returns the file's length in bytes without reading its contents. `copy_local_file(spark, local_path, uri)` copies a file from the driver's local disk, replacing any file at the destination and leaving the source in place. It raises `FileNotFoundError` if `local_path` is missing or names a directory.

`list_files` returns sorted, Hadoop-qualified URIs of every file under the URI, recursively (`s3://b/p` lists `s3a://b/p/...`, `/tmp/x` lists `file:/tmp/x/...`), or `[]` if it doesn't exist. `delete_prefix` deletes a path recursively, not a string prefix (`s3://b/tmp/run` leaves `tmp/run-2/`), and is a no-op if the URI doesn't exist. On S3A, deleting the last object under a parent creates an empty directory marker for the parent (`parent/`).

## Guarding plan size

A plan that grows with the number of unions, joins or `withColumn` calls can kill the driver: Spark renders the whole plan as one string for the UI and event log, and past the JVM's ~2 GB array limit the driver OOMs, however small the data. Guard it in unit tests:

```python
from overture_spark.plan import assert_plan_size, plan_size

# Raises PlanTooLargeError (an AssertionError) past the limit
assert_plan_size(build_checks(df), max_chars=200_000)
```

`plan_size(df)` is the length of the analyzed plan string in UTF-16 code units (the JVM's `String.length`, so a non-BMP character counts as 2); the error message reports the measured size and the limit. When `spark.sql.maxPlanStringLength` truncates the string, `plan_size` recovers the true size from Spark's `... N more characters` suffix (or its `Truncated plan of N characters` message at caps of 30 or lower), so the guards work under any cap. Jobs can opt in to the same check before an expensive action such as the final write:

```python
self.check_plan_size(df, name="final output")  # logs a warning past 10M chars
self.check_plan_size(df, max_chars=1_000_000, fail=True)  # raises PlanTooLargeError
```

Measuring renders the plan string on the driver, so it is never run automatically: call it once, not on every action.

`getSparkSedonaSession` also defaults `spark.sql.maxPlanStringLength` to `100000000` (100M chars) when nothing has set it, to bound the plan string Spark renders for the UI and event log and reduce the risk of driver OOM. A cluster or `--conf` value is kept, and `extra_spark_conf={"spark.sql.maxPlanStringLength": "..."}` overrides it. Only the string is truncated, not the plan or the event log, so it doesn't fix plan growth. Its effect on a plan string over 2 GB is not validated.

## Testing locally

```bash
cd packages/overture_spark
uv sync --extra dev
uv run pytest -v -m "not spark"
```

Tests marked `@pytest.mark.spark` need a real Spark/Sedona session (a JVM, plus Sedona's native JAR resolution), so they're excluded from the routine `pytest` run above and from `overture-spark[dev]`. Install the `sql-spark` extra to run them:

```bash
uv sync --extra dev --extra sql-spark
uv run pytest -v --cov --cov-fail-under=95
```

CI mirrors this split: the routine `Test Python` workflow runs `pytest -m "not spark"` for this package (no coverage gate, since the Spark-only code paths aren't exercised), and the `SQL Engines` workflow's `spark (overture_spark)` job installs the `sql-spark` extra and Java, then runs the full suite with the 95% coverage floor.

## Publishing

See [`PACKAGE_VERSIONING.md`](https://github.com/OvertureMaps/overture-core/blob/main/PACKAGE_VERSIONING.md) for how a version bump here turns into a PyPI release.

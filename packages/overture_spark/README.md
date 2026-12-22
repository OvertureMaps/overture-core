# overture-spark

[![PyPI](https://img.shields.io/pypi/v/overture-spark.svg)](https://pypi.org/project/overture-spark/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-spark.svg)](https://pypi.org/project/overture-spark/)

Portable, framework-agnostic runtime helpers for Overture's Spark jobs. Moved from `tf-data-platform`'s `overture_spark` module (see [ops-team#535](https://github.com/OvertureMaps/ops-team/issues/535), [ops-team#536](https://github.com/OvertureMaps/ops-team/issues/536)); other `overture_spark` modules follow in later PRs (see [ops-team#532](https://github.com/OvertureMaps/ops-team/issues/532)).

Documentation: <https://labs.overturemaps.org/overture-core/overture_spark/>

It contains:

- `SparkSedonaJob` (in `job.py`) — cluster-side base class for jobs: platform detection, parameter parsing, logging, and the Sedona `SparkSession` lifecycle. Subclass it and implement `execute_job()`.
- `bbox` — the field order of the Overture `bbox` struct (`BBOX_FIELDS`, the order GeoParquet 1.1 requires) and `bbox_from_geometry_sql`, the Spark SQL that builds the struct from a Sedona geometry with float32 bounds rounded outward and clamped to WGS84 limits when the input is within them.
- `test_area` — helpers for a job's optional `test_area` param (a bbox or WKT polygon that scopes a dev/test run to a small region instead of the full planet). The param's contract (parsing and validation) comes from `overture_core.test_area`; this module adds the Spark SQL that filters a DataFrame to the area.
- `s3` — S3 credentials for Python clients (boto3, PyArrow) that need the same access as Spark's S3A, e.g. on Wherobots, where only S3A gets the storage-integration role. Also `unzip_to_s3`, which extracts a ZIP on S3 to another S3 prefix, streaming each entry (Deflate64 included) in a single pass; it needs `overture-spark[zip]`.
- `hadoop_fs` — driver-side file operations through Spark's Hadoop FileSystem, so they use S3A's credentials.
- `plan` — `plan_size` / `assert_plan_size` guards against runaway Spark query plans (see [Guarding plan size](#guarding-plan-size)).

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

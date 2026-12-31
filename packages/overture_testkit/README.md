# overture-testkit

[![PyPI](https://img.shields.io/pypi/v/overture-testkit.svg)](https://pypi.org/project/overture-testkit/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-testkit.svg)](https://pypi.org/project/overture-testkit/)

Litmus: run production Spark jobs locally on tiny committed fixtures, in seconds, and see whether their output changed.

Documentation: <https://labs.overturemaps.org/overture-core/overture_testkit/>

A scenario (`*.litmus.yaml`) names one or more stages. Each stage is a job class, such as a `SparkSedonaJob` subclass, that the testkit imports and runs in process with `run(params)` on one shared local Sedona session. Inputs bind to fixtures committed beside the scenario, outputs bind to run-scoped locations, and each expected output is normalized and compared with committed goldens. Runs need no AI models, no cluster and no cloud account: a warm stage scenario takes a few seconds end to end.

Scenarios, fixtures and goldens live beside the job code in the consuming repository. This package is the harness: a pytest plugin, a `litmus` command and a small Python API. It has no Airflow dependency and does not install Spark; use the pyspark and apache-sedona your jobs already pin.

## Quick start

```sh
pip install overture-testkit          # or overture-testkit[s3] for `storage: s3`
litmus warm                           # once per machine or CI cache: resolve and record Spark's JVM JARs
litmus update path/to/scenarios       # run, then write goldens; review and commit them
litmus run path/to/scenarios          # run, then compare with goldens
pytest                                # the plugin collects *.litmus.yaml under your test paths
```

Spark needs Java 17 on `JAVA_HOME` or `PATH`.

### Pinning from git before a release

Until a release is on PyPI, a uv project can pin a commit of this repository:

```toml
[project]
dependencies = [
    "overture-spark>=1.7.1,<2.0.0",
    "overture-testkit @ git+https://github.com/OvertureMaps/overture-core@<sha>#subdirectory=packages/overture_testkit",
]

[tool.uv]
# The testkit's own [tool.uv.sources] would otherwise pull overture-spark,
# and through it overture-core and overture-serverless, from the same commit.
override-dependencies = ["overture-spark>=1.7.1,<2.0.0"]
```

uv applies a git dependency's `[tool.uv.sources]`, and this package's sources point overture-spark at `../overture_spark` so the monorepo tests its packages together. Without the override, overture-spark, overture-core and overture-serverless all resolve to development builds from the pinned commit; with it, all three come from your index again. Use the overture-spark range you already pin. PyPI installs are unaffected: published wheels carry no uv sources.

## Scenario format

```yaml
version: 1                      # required; the schema version
name: places-merge-basic        # required; the test name
description: Basic merge of two matched places.
storage: local                  # local (default) or s3
goldens: goldens                # goldens directory, relative to this file (default: goldens)
stages:
  - id: merge                   # unique; letters, digits, _ and -
    job: overture_places.places_merge:PlacesMergeJob
    params:
      matched_uri: fixture:fixtures/matched        # a committed fixture
      merged_uri: output:merged                    # a fresh run-scoped location
      run_id: "20261112T000000"                    # literals: strings, numbers, booleans, null, lists, mappings
      merge_type: basic
      test_area: "10,10,20,20"
  - id: summarize
    job: overture_places.places_summary:SummaryJob
    params:
      input_uri: stage:merge.merged_uri            # an earlier stage's resolved parameter
      output_uri: output:summary
expect:
  merged:
    key: [id]                   # columns that identify a row; enables keyed diffs
    ignore: [ingest_time]       # dropped before comparison
    mask: [run_id]              # non-null values become "<masked>"
    float_precision: 6          # decimal places (default 6)
    geometry: [geometry]        # columns written as WKT (Sedona geometry and a binary "geometry" column are detected)
    wkt_precision: 7            # WKT decimal places (default 7)
    sort_arrays: [sources]      # or true for every array
    format: parquet             # parquet (default), json, csv or orc
    options: {}                 # Spark reader options
    max_rows: 1000              # golden row cap for this output
  summary: {}
```

Parameter values are literals or bindings:

- `fixture:<path>` is a path relative to the scenario directory, inside a fixture (see below). It resolves to the staged copy's URI in the active storage mode.
- `output:<name>` resolves to a fresh run-scoped location, and `output:<name>/<sub/path>` to a path inside it. Each reference may be bound only once, and nothing exists at it before the job writes.
- `stage:<id>.<param>` reuses an earlier stage's resolved parameter, in the same run.

Sub-paths let a scenario mirror the production bundle layout, where a job gets a bundle's root and its `data/` directory:

```yaml
stages:
  - id: merge
    job: overture_places.places_merge:PlacesMergeJob
    params:
      matched_uri: fixture:fixtures/matched/data
      output_base_uri: output:merged                # <run>/outputs/merged
      output_data_uri: output:merged/data           # <run>/outputs/merged/data
expect:
  merged/data: {key: [id]}
```

Sub-paths are POSIX-style and relative. Each segment starts with a letter, digit or `_` and contains only letters, digits, `.`, `_`, `=` and `-`, so `type=place` and `part-0.parquet` are fine. Absolute paths, empty segments (`a//b`, a trailing `/`) and `.` or `..` segments are rejected. An `expect` key names an output, `merged`, or any path inside one, `merged/data`, whether or not a parameter binds that path, so a job that only gets `output_base_uri` can still have `merged/data` compared. Both work in local and `s3` storage.

Validation is strict: unknown or duplicate keys, bindings that point nowhere, unquoted dates, and literal remote URIs (`s3://`, `gs://`, `https://` and so on) are errors that name the file and field. Keep one scenario per directory, or give scenarios that share a directory their own `goldens` directory.

## Running scenarios

### pytest

Installing the package registers the `litmus` pytest plugin. It collects every `*.litmus.yaml` under your test paths as one test, marked `litmus`, that runs on the session-scoped `litmus_spark` session. If a Spark session is already running, for example from your own session-scoped fixture, the plugin reuses it and never changes its settings. To hand your session over explicitly, override the fixture:

```python
# conftest.py
import pytest


@pytest.fixture(scope="session")
def litmus_spark(spark):
    return spark
```

Options:

- `--litmus-update` rewrites goldens instead of comparing with them.
- `--litmus-storage local|s3` overrides every scenario's storage mode.
- `--litmus-keep` keeps each run directory, with outputs and job logs.
- `--litmus-online` lets a session the plugin starts download missing JVM dependencies.
- `--litmus-report out.json` writes a JSON report.

The `litmus_max_bytes` and `litmus_max_golden_rows` ini options set the limits. A missing Java or Spark installation fails the scenarios with a setup message; it never skips them. The terminal summary lists every scenario's stage and output timings.

### Command line

```sh
litmus run [paths...] [--update] [--storage local|s3] [--keep] [--report out.json]
litmus update [paths...]          # same as run --update
litmus warm
```

`run` searches the paths (default: the current directory) for scenarios, adds the current directory and any `-I/--import-path` to `sys.path` so job modules import, and prints each scenario's timings. It exits 0 when everything passed or updated, 1 for a mismatch or failure, 2 for an invalid scenario or fixture, and 3 when Java, Spark or the cached JVM dependencies are unavailable.

### Python

```python
from overture_testkit import LitmusRunner, RunnerConfig

# spark is optional: without it the runner reuses or starts a local session.
runner = LitmusRunner(RunnerConfig(storage="local"), spark=my_session)
result = runner.run("scenarios/merge/merge.litmus.yaml")
assert result.ok, result.summary()
runner.close()  # stops the session only if the runner started it
```

## Sessions

The testkit reuses a session you pass in, else the running session, else it starts one with `overture_spark.getSparkSedonaSession(SparkPlatform.LOCAL, ...)`: `local[2]`, two shuffle partitions, parallelism 2, no UI, bound to 127.0.0.1, UTC. That session is shared by every scenario in the process. Before starting it, the testkit sets `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to the current interpreter unless they are already set, so Python workers match the driver.

A reused session must be local and have Sedona registered; otherwise scenarios fail with a setup message. The only settings the testkit changes on it are the Hadoop S3 filesystem entries for the duration of a run, which it restores afterwards.

Results carry warnings, printed with the scenario's summary and kept in the JSON report, for settings that can make runs differ between machines without failing them:

- the session's effective time zone is not UTC. Unset, `spark.sql.session.timeZone` follows the machine's zone, so set it to UTC in your session fixture;
- a reused session's Python workers (`SparkContext.pythonExec`) are not the driver's interpreter. PySpark fixes the worker interpreter when the session is created, from `PYSPARK_PYTHON` or else `python3` on `PATH`. A session created before `PYSPARK_PYTHON` was set, for example under `.venv/bin/python -m pytest` without an activated environment, can start workers on another Python version, and Python UDFs then fail with `PYTHON_VERSION_MISMATCH`. Set `PYSPARK_PYTHON` before the session is created, or run pytest with `uv run`.

## Storage modes and the hermetic guarantee

`storage: local` stages fixtures in a temporary run directory and gives jobs `file://` URIs. `storage: s3` (install `overture-testkit[s3]`) starts moto's S3-compatible server on a random loopback port, uploads fixtures to the fake `litmus-local` bucket, and gives jobs `s3://` URIs. Spark reaches it through S3A and boto3 through `AWS_ENDPOINT_URL`, both with dummy keys. Use it for jobs that build `s3://` paths or call boto3.

During every run:

- every `AWS_*` variable is removed, the AWS config and credentials files point at an empty file, the EC2 metadata service is disabled and boto3's cached default session is dropped; all of it is restored afterwards;
- a socket guard makes Python refuse connections and name lookups for anything but loopback, and fails the scenario with the blocked address;
- S3A points at loopback with dummy keys and no filesystem cache, so even a session built with real credentials cannot reach real S3. In `local` mode the endpoint is a closed port, so a hardcoded `s3://` path fails in under a second.

## Offline runs and `litmus warm`

Sessions the testkit starts are offline by default. `litmus warm` (or any online start) lets Spark resolve its Sedona, GeoTools and hadoop-aws packages into the Ivy cache and records the resolved JAR paths under `~/.cache/overture-testkit` (or `$XDG_CACHE_HOME`, or `$LITMUS_CACHE_DIR`). Offline sessions load those JARs directly, without resolving anything, and route the JVM's HTTP(S) to non-loopback hosts through a closed loopback port. If nothing was recorded for the installed Spark and Sedona, or a recorded JAR is gone, the run fails and asks you to run `litmus warm`. Run it again after upgrading pyspark, apache-sedona or overture-spark.

In CI, `litmus run --online` (or `litmus update --online`) is the single-command form: a session it starts may download what is missing, and it records the JARs for later offline runs. Use it wherever commands cannot be chained, such as a reusable workflow that runs the action without a shell, where `litmus warm && litmus run` does not work. With pytest, pass `--litmus-online`. Where you can run two steps, `litmus warm` followed by offline runs keeps the tests themselves from downloading anything.

## Fixtures and licences

A fixture is a directory inside the scenario directory with a `litmus.json` provenance file, plus whatever the job reads: data files, a completion marker (`success`, as in an Overture bundle, or Spark's `_SUCCESS`), and for a copy of a real bundle its own `metadata.json` and `data/`:

```text
fixtures/matched/
    litmus.json          # provenance, below; never staged
    metadata.json        # the bundle's own metadata, staged as data
    success              # completion marker
    data/
        part-00000.parquet
```

`litmus.json` records where the data came from and under what licence:

```json
{
  "synthetic": true,
  "license": "CC0-1.0",
  "tool": "scripts/make_points.py",
  "description": "Five places around one bounding-box edge."
}
```

`synthetic` is required; extracted data (`"synthetic": false`) also needs a `source`. `license` and a `creator` or `tool` are required.

A `fixture:` binding may point at the fixture directory or at a file or directory inside it, and resolves to the fixture whose `litmus.json` is nearest above it. Each run stages a copy of the whole fixture without `litmus.json`; every other file, `metadata.json` included, is staged as data, and jobs cannot modify the committed files. Bind a bundle-shaped fixture as `fixture:fixtures/matched` for a job that takes a bundle, or `fixture:fixtures/matched/data` for a job that reads its data, since Spark would read `success` or `metadata.json` next to the data files as data.

Litmus prototypes kept provenance in `metadata.json`. A fixture whose `metadata.json` holds provenance fields but has no `litmus.json` fails with a message to rename it to `litmus.json`.

Public repositories get only synthetic or openly licensed data. Keep fixtures tiny: a scenario directory, fixtures and goldens included, may hold at most 5 MB by default (`--max-bytes`, `litmus_max_bytes`), and the run fails with the largest files listed when it is bigger.

## Goldens

For each expected output, the testkit reads the result, normalizes it, and keeps two files in the goldens directory:

- `<output>.jsonl`: one canonical JSON object per line, sorted by the key columns and then by the whole row;
- `<output>.schema.json`: the columns, types and nullability.

An expected sub-path keeps its goldens in a subdirectory: `merged/data` has `goldens/merged/data.jsonl` and `goldens/merged/data.schema.json`.

Normalization sorts column names and map keys, rounds floats (NaN and infinities become strings), writes geometries as fixed-precision WKT whether they arrive as Sedona geometry, WKB or WKT, writes timestamps as ISO 8601 UTC with a `Z`, other binary values as `base64:` strings and decimals as strings, masks the `mask` columns and sorts the `sort_arrays` arrays.

A comparison reports schema differences and a row diff: with `key`, rows are matched by key and each changed row lists the leaf paths that differ, golden and actual values side by side; without it, rows are compared as a multiset. Leaf paths descend into struct fields and map keys (`.name`, or `["opening hours"]` for keys that aren't identifiers) and array elements, matched by position (`[1]`), and `<absent>` marks a field or element one side lacks:

```text
~ id="cafe": confidence: 0.9688 -> 0.92; sources[1].resource: "operating_status_signal" -> "operating_status_feed"
```

A summary shows up to 10 rows per category and 8 paths per row; the JSON report keeps each changed row's whole columns, its leaf paths and their count. Key values must be unique. To accept a change, run `litmus update` or `pytest --litmus-update`, review the golden diff in git, and commit it. Outputs are capped at 1000 rows by default (`--max-golden-rows`, `litmus_max_golden_rows`, or `max_rows` per output).

## Limits

This is tier 1: single-repository stage scenarios in one process. It does not extract real-data fixtures, run stages in other environments or subprocesses, provide local Iceberg catalogs, check DAGs or run Airflow. `stage:` bindings only reach earlier stages of the same scenario. The socket guard covers Python; the JVM is held to loopback by the S3A settings and, for sessions the testkit starts, the proxy settings. Python UDF workers start from the JVM's environment, so `storage: s3` boto3 calls must run on the driver.

## Releasing

The first PyPI release of `overture-testkit` needs the one-time trusted-publisher setup described in [PACKAGE_VERSIONING.md](https://github.com/OvertureMaps/overture-core/blob/main/PACKAGE_VERSIONING.md#trusted-publishing-setup-one-time-per-package), for the `pypi-overture_testkit` and `testpypi-overture_testkit` environments.

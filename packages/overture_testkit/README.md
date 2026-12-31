# overture-testkit

[![PyPI](https://img.shields.io/pypi/v/overture-testkit.svg)](https://pypi.org/project/overture-testkit/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-testkit.svg)](https://pypi.org/project/overture-testkit/)

Litmus: run production Spark jobs locally on tiny committed fixtures, in seconds, and see whether their output changed.

Documentation: <https://labs.overturemaps.org/overture-core/overture_testkit/>

A scenario (`*.litmus.yaml`) names one or more stages. Each stage is a job class, such as a `SparkSedonaJob` subclass, that the testkit imports and runs in process with `run(params)` on one shared local Sedona session. Inputs bind to fixtures committed beside the scenario, outputs bind to run-scoped locations, and each expected output is normalized and compared with committed goldens. Runs need no AI models, no cluster and no cloud account: a warm stage scenario takes a few seconds end to end.

Scenarios, fixtures and goldens live beside the job code in the consuming repository. This package is the harness: a pytest plugin, a `litmus` command and a small Python API. It has no Airflow dependency and does not install Spark; use the pyspark and apache-sedona your jobs already pin. Fixtures can be synthetic, or tiny slices of real data extracted from a pinned source with `litmus fixture extract` (see [Extracting real-data fixtures](#extracting-real-data-fixtures)).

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
# The testkit's own [tool.uv.sources] would otherwise pull overture-core and
# overture-spark, and through it overture-serverless, from the same commit.
override-dependencies = ["overture-core>=3.1.0,<4.0.0", "overture-spark>=1.7.1,<2.0.0"]
```

uv applies a git dependency's `[tool.uv.sources]`, and this package's sources point overture-core and overture-spark at `../overture_core` and `../overture_spark` so the monorepo tests its packages together. Without the overrides, overture-spark, overture-core and overture-serverless all resolve to development builds from the pinned commit; with them, all three come from your index again. Use the overture-core and overture-spark ranges you already pin. PyPI installs are unaffected: published wheels carry no uv sources.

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
litmus fixture extract SOURCE OUTPUT --area AREA --license SPDX [options]
litmus fixture refresh FIXTURE [--check]
```

`run` searches the paths (default: the current directory) for scenarios, adds the current directory and any `-I/--import-path` to `sys.path` so job modules import, and prints each scenario's timings. It exits 0 when everything passed or updated, 1 for a mismatch or failure, 2 for an invalid scenario or fixture, and 3 when Java, Spark or the cached JVM dependencies are unavailable.

`fixture extract` and `fixture refresh` exit 0 when the fixture was written, left unchanged or (with `--check`) matched, 1 when `--check` found different data or the source changed since extraction, 2 for an invalid request (an unpinned source, a bad area, an unacknowledged licence, a selection over a limit), and 3 when the engine cannot read the source (a missing `extract` extra, credentials, access or a failed query).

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

## Extracting real-data fixtures

Synthetic rows only go so far. `litmus fixture extract` cuts a tiny slice of real data out of an exact, read-only source, keeps the rows the slice depends on, and records where every row came from, so the fixture can be recreated or checked later. Extraction is a deliberate step run with read-only credentials; it never happens during a scenario run, and scenario runs stay hermetic. It needs the `extract` extra:

```sh
pip install "overture-testkit[extract]"   # DuckDB, pyarrow, boto3 and fsspec
```

### Walkthrough

Extract the places around one city block from a pinned Overture release, reading the public release bucket anonymously (see the Overture documentation for the current release):

```sh
litmus fixture extract \
    s3://overturemaps-us-west-2/release/<YYYY-MM-DD.N>/theme=places/type=place/ \
    scenarios/places-merge/fixtures/places \
    --area=-73.9870,40.7570,-73.9850,40.7590 \
    --license CDLA-Permissive-2.0 \
    --anonymous \
    --description "Places around one Midtown block"
```

It prints the rows and size it wrote, and leaves:

```text
scenarios/places-merge/fixtures/places/
    litmus.json                                   # provenance, below
    data/theme=places/type=place/part-00000.parquet
```

Bind it in the scenario. `data/` mirrors the source's path below its data root, so bind the dataset itself when the job reads one dataset (as it reads `.../theme=places/type=place/` in production), or `data` when it reads a bundle's data directory and its partitions:

```yaml
params:
  places_uri: fixture:fixtures/places/data/theme=places/type=place
```

Run `litmus update`, review the new goldens and the fixture together, and commit them.

A source inside an Overture bundle (`.../version=<v>/run=<r>/data/...`) also gets the bundle's own `metadata.json` and `success`, staged as data like any other file. They describe the whole bundle, not the slice. Bind `fixture:<fixture>` for a job that takes the bundle, and `fixture:<fixture>/data` for one that reads its data.

### Sources and pins

The source is a Parquet dataset or a bundle data prefix, on S3 or on local disk, and it must name immutable data:

- floating references are rejected: a path segment or `key=value` value such as `latest`, `default`, `current` or `main`, and glob characters;
- the path must carry a pin: `version=<v>` and `run=<r>` segments (a pipeline bundle), or a `release/<YYYY-MM-DD.N>` segment pair (a published release). For an S3 prefix without one, `--pin-object-versions` records each object's version ID, and refreshes read exactly those versions; the bucket must keep versions.

Only `*.parquet` files are read; names starting with `_` or `.` are skipped. The listing of every dataset read (paths, sizes, ETags or SHA-256s, versions) is fingerprinted in `litmus.json`, so a refresh can tell when the data behind a pin changed. Local sources are handy for prototyping, but only S3 sources make a fixture refreshable on another machine.

### Area, buffer and columns

`--area` takes a `test_area` string, validated by `overture_core.test_area`: a bbox `min_lon,min_lat,max_lon,max_lat` or a `POLYGON`/`MULTIPOLYGON` WKT. Write a bbox with a leading minus as `--area=-73.99,...`. `--buffer-degrees` grows it: a bbox stays a box, a polygon is buffered.

The engine first filters on the `bbox` struct (`xmin`, `xmax`, `ymin`, `ymax`, as in Overture data), so Parquet statistics skip most row groups, then each row's `geometry` (WKB or WKT) is tested against the buffered area. Invalid geometries are kept when their envelope intersects it, and rows without a readable geometry are kept on the bbox test alone. Both columns are detected; name others with `--bbox-column` and `--geometry-column`. A source with only a geometry column is scanned in full, so use one only for small datasets.

`--columns id,names,geometry` keeps only those columns of the source; columns needed to filter, order or close the selection are read but not written. Rows are written in order of `--order-by` (default `id`), then by their full content, so every extraction of the same data writes the same rows in the same order.

### Size and row limits

Each limit fails the extraction; nothing is silently truncated or half-written:

| Option | Default | Fails when |
|---|---|---|
| `--max-scan-rows` | 100000 | the engine returns more rows for the area before the geometry test |
| `--max-rows` | 1000 | the fixture would hold more rows, closure rows included |
| `--max-bytes` | 5 MB | the fixture directory would be larger (the scenario directory limit) |

`--limit N` keeps only the first N rows of the area, in order, which is the reproducible way to take a sample of a dense area.

### Closure hooks

An area cuts relationships a stage may rely on: a road segment in the area references connectors outside it. A closure hook looks at the rows already selected and asks for more rows by value, from the same dataset or another one below the data root, and hooks run until none asks for anything new:

```sh
litmus fixture extract \
    s3://<bucket>/transportation/version=<v>/run=<r>/data/theme=transportation/type=segment/ \
    fixtures/roads --area=... --license ODbL-1.0 --profile <read-only-profile> \
    --closure transportation-connectors
```

The built-in `transportation-connectors` hook adds, from the sibling `type=connector` dataset, every connector a selected segment references in `connectors[].connector_id` (or the older `connector_ids`). Closure datasets keep all their columns.

A hook is a callable that takes a `ClosureInput` (the dataset path, its URI and the newly added rows as a pyarrow table) and returns `ClosureRequest`s. Name it on the command line as `module:attribute`, or register it as an entry point so it has a short name:

```python
# my_package/litmus_hooks.py
from overture_testkit.extract import ClosureHook, ClosureInput, ClosureRequest


def _parents(selected: ClosureInput) -> list[ClosureRequest]:
    parents = {p for p in selected.rows.column("parent_division_id").to_pylist() if p}
    return [
        ClosureRequest(
            selected.dataset, "id", tuple(sorted(parents)), "parent divisions"
        )
    ]


# required_columns are read even when --columns leaves them out.
parent_divisions = ClosureHook(
    "parent-divisions", _parents, required_columns=("parent_division_id",)
)
```

```toml
# pyproject.toml
[project.entry-points."overture_testkit.closure_hooks"]
parent-divisions = "my_package.litmus_hooks:parent_divisions"
```

Every hook's name, reasons and queries are recorded in `litmus.json`.

### Engines and credentials

`--engine duckdb` (the default) runs in process. It reads exactly the listed files, local or on S3, and never downloads DuckDB extensions: S3 is read through boto3, with `--anonymous` for public buckets, `--profile` for private ones, or else the default credential chain. The region comes from `--region`, else the profile, else the bucket itself; `--endpoint-url` points at an S3-compatible store. Neither bucket names nor regions have defaults.

`--engine athena` is for sources too large to scan from a laptop. Athena reads Glue tables, so map every dataset the extraction reads to its table with `--athena-table <dataset-uri>=<database>.<table>`; the table's location must hold the dataset, and `key=value` segments below it become partition filters. Athena writes query results to S3, so `--athena-workgroup` and `--athena-output s3://...` are required and have no defaults. Each query is an `UNLOAD` to a fresh prefix under `--athena-output`, which the engine reads back and never deletes; give that location a lifecycle rule. Athena needs credentials (`--profile`), and refreshes need the workgroup and output again.

### Provenance

`litmus.json` holds `synthetic: false`, the `source`, the `license`, the `tool` and `tool_version`, the `created` time, `license_restricted`, and an `extract` section with:

- `request`: everything needed to extract the fixture again;
- `pin`, `data_root`, `bundle_root` and `bundle_files`;
- `area`: the area, buffer, buffered WKT and envelope;
- `columns`: the bbox, geometry, kept and order columns;
- `engine`: the engine, its version and how S3 was reached (never a profile name), or Athena's workgroup, results location and tables;
- `parts`: per dataset, its file, row count, content digest, source listing fingerprint, the queries run and, for closure datasets, why their rows were added;
- `files`: every file's size and SHA-256, and the total `rows`.

### Refreshing and checking

```sh
litmus fixture refresh fixtures/places            # extract again; rewrite only if the data changed
litmus fixture refresh fixtures/places --check    # extract to a temporary directory and compare
```

Both re-run the recorded request with the recorded engine, anonymous access, region and Athena tables; pass options to override them. Data is compared row by row, by `id` when there is one, so a new pyarrow writing different bytes for the same rows is not a change. `--check` exits 1 and lists the differences when the data no longer matches. When a source's objects no longer match their recorded listing, both stop with exit 1: re-extracting from a moved pin would silently change what the fixture means. Pass `--accept-source-change` to re-extract anyway. A refresh keeps fields you added to `litmus.json`, and its `description` and `creator`.

After a refresh, run the scenarios: goldens should change only where the new data explains it.

### Licensing and review

Every extraction needs `--license` with the data's SPDX identifier or expression. Licences on the open allowlist (`CC0-1.0`, `PDDL-1.0`, `CDLA-Permissive-1.0`, `CDLA-Permissive-2.0`, `CC-BY-4.0`, `CC-BY-SA-4.0`, `ODC-By-1.0`, `ODbL-1.0`, `MIT`, `Apache-2.0`) pass; an expression passes only if every licence in it does. Anything else may not be redistributable, and extraction stops unless you pass `--accept-restricted-license`, which records `license_restricted: true` and prints a warning. **Data that cannot be redistributed must never be committed to a public repository**; keep such fixtures in private repositories or out of version control. Share-alike and attribution licences such as ODbL still carry their terms into the repository.

When reviewing a fixture, check its `litmus.json`: the source is pinned, the licence is right for the repository, the area and closure match what the scenario needs, and the size is small. Review a refresh like any other data change: the differences it printed, then the golden diff.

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

This is tier 1: single-repository stage scenarios in one process. Real-data fixtures are extracted in a separate, deliberate step, never during a run. It does not run stages in other environments or subprocesses, provide local Iceberg catalogs, check DAGs or run Airflow. `stage:` bindings only reach earlier stages of the same scenario. The socket guard covers Python; the JVM is held to loopback by the S3A settings and, for sessions the testkit starts, the proxy settings. Python UDF workers start from the JVM's environment, so `storage: s3` boto3 calls must run on the driver.

## Releasing

The first PyPI release of `overture-testkit` needs the one-time trusted-publisher setup described in [PACKAGE_VERSIONING.md](https://github.com/OvertureMaps/overture-core/blob/main/PACKAGE_VERSIONING.md#trusted-publishing-setup-one-time-per-package), for the `pypi-overture_testkit` and `testpypi-overture_testkit` environments.

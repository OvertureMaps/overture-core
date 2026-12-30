# overture-telemetry

[![PyPI](https://img.shields.io/pypi/v/overture-telemetry.svg)](https://pypi.org/project/overture-telemetry/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-telemetry.svg)](https://pypi.org/project/overture-telemetry/)

Unified telemetry and metrics recording for Overture pipelines.

Documentation: <https://labs.overturemaps.org/overture-core/overture_telemetry/>

This package provides a single interface for recording pipeline metrics across all stages (feed ingest, matching, corpus load, merge, theme promote) with a pluggable storage backend.

## Installation

Spark clusters provide `pyspark` and Sedona, so they aren't base dependencies. Elsewhere, install the extra:

```bash
pip install "overture-telemetry[sql-spark]"
```

## Usage

### Record a single metric

```python
from overture_telemetry import TelemetryEmitter

emitter = TelemetryEmitter(
    spark=spark,
    stage="feed_ingest",
    snapshot="meta-places-2026-03-04",
    theme="places",
)

# Fire-and-forget: writes immediately
emitter.record(metric_id="IngestInputCount", value=1_250_000)

# With dimensions
emitter.record(
    metric_id="IngestFilterDiscardCount",
    value=342,
    primary_partition="meta-places",
    sub_partition="invalid_geometry",
)
```

### Batch write a DataFrame of MetricRecords

```python
# Useful when metric templates produce a full DataFrame of results,
# or when reading matcher artifact files for post-processing
emitter.record_dataframe(metrics_df)
```

`record_dataframe()` validates the schema, enriches missing columns (stage, snapshot, timestamp) from the emitter context, and writes each `(stage, metric_id, snapshot)` found in the rows separately. Rows that carry their own `stage` or `snapshot` replace that partition, not the emitter's.

## MetricRecord schema

Every metric is stored as a `MetricRecord`:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `metric_id` | `str` | yes | What's being measured (e.g., `IngestInputCount`) |
| `stage` | `str` | yes | Pipeline stage: `feed_ingest`, `matching`, `corpus_load`, `merge`, `theme_promote` |
| `value` | `float` | yes | The numeric metric value |
| `timestamp` | `datetime` | yes | When the metric was calculated |
| `snapshot` | `str` | yes | Dataset + version (e.g., `meta-places-2026-03-04`) |
| `theme` | `str` | no | Theme (e.g., `places`, `addresses`) |
| `type` | `str` | no | Type within theme (e.g., `place`) |
| `location_id` | `str` | no | Geographic identifier (country, H3 cell) |
| `primary_partition` | `str` | no | Primary slicing dimension |
| `sub_partition` | `str` | no | Secondary slicing dimension |
| `metadata` | `str` | no | Additional context |
| `baseline_snapshot` | `str` | no | Snapshot the metric was compared against |

## Storage

Metrics are written to a per-environment Iceberg table in the `pipeline_metrics`
S3 Tables namespace: `pipeline_metrics.{environment}_pipeline_metrics`, registered
as `pipeline_metrics` in `overture_core`'s Iceberg registry. S3 Tables
auto-registers tables into the Glue Data Catalog, so query engines see the table
immediately after a write, with no Glue Crawler required.

The environment is resolved from the `environment` constructor arg, the Spark
conf `spark.overture.metrics.environment`, or the `OVERTURE_METRICS_ENVIRONMENT`
environment variable, in that order, and defaults to `dev`. The table is
partitioned by `(stage, metric_id, snapshot)`, matching the write-time overwrite
filter, so each write replaces only its own `(stage, metric_id, snapshot)` rows
and reruns (e.g. task retries) are idempotent.

### Parquet copy

Pass `metrics_path` to also write each metric to `<metrics_path>/metric_id=<id>/` as parquet, with the same rows as the table.

```python
emitter = TelemetryEmitter(
    spark=spark,
    stage="feed_ingest",
    snapshot="meta-places-20261013T000000",
    metrics_path=output_bundle.metrics_uri,
)
```

Writes of the same metric under one `(stage, snapshot)` overwrite each other's rows, so make `snapshot` identify the bundle.

Layout: one folder per emitted `metric_id` (variants like `_count` and `_percentage` get their own), with `metric_id` only in the folder name. A write replaces only the folders of the ids it writes, so other metric folders survive. The parquet copy is written before the table.

Pass `write_iceberg=False` to write only the parquet copy (e.g. release candidate metrics). It needs `metrics_path`.

## Pluggable backends

The storage backend is injectable. The default is `IcebergMetricsWriter`. To use a custom writer:

```python
from overture_telemetry.writers.base import MetricsWriter


class MyWriter(MetricsWriter):
    def write(self, spark, df, stage, metric_id, snapshot):
        # custom write logic
        ...


emitter = TelemetryEmitter(
    spark=spark, stage="merge", snapshot="snap", writer=MyWriter()
)
```

## Testing locally

```bash
cd packages/overture_telemetry
uv sync --extra dev
uv run pytest -v -m "not spark"
```

Tests marked `spark` need a real Spark session (a JVM). Install the `sql-spark` extra to run them:

```bash
uv sync --extra dev --extra sql-spark
uv run pytest -v --cov --cov-fail-under=95
```

CI mirrors this split: `Test Python` runs `pytest -m "not spark"`, and the `SQL Engines` workflow runs the full suite with the 95% coverage floor.

## Publishing

See [`PACKAGE_VERSIONING.md`](https://github.com/OvertureMaps/overture-core/blob/main/PACKAGE_VERSIONING.md) for how a version bump here turns into a PyPI release.

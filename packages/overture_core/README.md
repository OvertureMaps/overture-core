# overture_core

[![PyPI](https://img.shields.io/pypi/v/overture-core?color=4051CC&labelColor=001A39)](https://pypi.org/project/overture-core/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-core?color=4051CC&labelColor=001A39)](https://pypi.org/project/overture-core/)
[![uv](https://img.shields.io/badge/managed%20with-uv-0EC1BD?labelColor=001A39)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/license-MIT-05A5AF?labelColor=001A39)](https://github.com/OvertureMaps/overture-core/blob/main/packages/overture_core/LICENSE)

Shared, framework-agnostic business logic for the Overture data platform: helpers and portable job classes built on [`overture-serverless`](https://labs.overturemaps.org/overture-core/overture_serverless/).

Documentation: <https://labs.overturemaps.org/overture-core/overture_core/>

## Install

```sh
uv add overture-core
uv add 'overture-core[stac]'  # with an extra
```

Heavier dependencies are optional extras, so consumers on constrained runtimes (for example MWAA's pinned `pyarrow`) stay installable. Quote the extra in shells like zsh that glob brackets. For local development, run `uv sync --extra dev`, then `uv run pytest`.

| Extra | Needed for |
| --- | --- |
| `stac` | The `stac` jobs and catalog helpers that need `overture-stac` (modules that don't import it work without the extra) |
| `azure` | `cloud.azure` |
| `maproulette` | The MapRoulette client in `apis` |
| `compression` | `deflate64` |
| `test-area` | `test_area` with a WKT area (a bbox needs no extra) |
| `iceberg` | `iceberg.load_iceberg_table`, `iceberg.get_current_snapshot_id` (includes `pyarrow`, which pyiceberg needs for S3 FileIO) |
| `sql-spark`, `sql-trino` | The SQL-engine test lanes only |

`cloud.aws.object.read_parquet_prefix` needs a `pyarrow` of your choosing on the path. Optional provider SDKs stay out of the base dependencies: add an extra and import the SDK lazily inside the helper.

## Iceberg table ownership

`overture_core.iceberg.tables.toml` is the source of truth for durable Iceberg table metadata. It owns logical table names, catalog and namespace resolution, field names and types, nullability, nested fields, partitioning, and table properties. `overture_core.iceberg.tables` parses and validates that metadata without importing PySpark or an execution engine.

Durable table entries are the registered consumers of this metadata. The registry grows with tables used by core pipeline processes, and domain packages consume those entries instead of duplicating names or schemas. The Violation Store retains only entity-violation row contracts and generic row-check behavior in `overture_core.entity_violations`; Spark-specific schema, DDL, MERGE, and execution behavior belongs in `overture_spark`.

## Jobs

- **`stac.job.PublishStac`**: publishes the Overture STAC catalog. Two modes selected by the presence of the `release` param:
    - *single-release* (`release` + `source_path` + `scratch_bucket`): publish just that release, mirror scoped to `stac/{release}/`. Schema comes from the RC bundle's `metadata.json`.
    - *walk* (no `release`, requires `scratch_bucket`): rebuild the catalog for every release currently in the public bucket, mirror the whole `stac/` prefix with delete-orphans. Schema per release comes from the existing STAC (`schema:version` in each `catalog.json`); on cache miss the job self-heals by reading schema from the released RC bundle in `scratch_bucket` and raises if it can't recover.
- **`stac.latest_release_job.LatestRelease`**: reads the STAC root catalog (`root_href`, defaults to the prod root) and resolves the newest release ID. Read-only, HTTPS-only, no AWS credentials or S3 access needed. Stashes the result on `self.latest_release` for a caller that instantiates the job directly instead of going through `run()`.

## Future work

- **Bundle-owned schema accessor** — move `read_schema_version_from_rc_bundle` onto `bundle.bundle.ReleaseCandidateBundle` as `resolved_schema_version()`; single-release mode's schema read shrinks to one line.
- **Upstream `build_release_catalog`** — file a PR against [OvertureMaps/stac](https://github.com/OvertureMaps/stac) exposing this as a public API (their CLI already does the exact call sequence). When it lands, our wrapper collapses.

# overture-corpus (Design)

> **Status:** Design document for migrating the Scala `overture_corpus` Spark module from `OvertureMaps/tf-data-platform` to Python in `OvertureMaps/overture-core` ([OvertureMaps/tf-data-platform#6764](https://github.com/OvertureMaps/tf-data-platform/issues/6764)).

PySpark implementation of the Overture Corpus Iceberg store jobs, built on `overture-core` and `overture-spark` with a branch-free Iceberg snapshot interface.

## Goals & Non-Goals

### Goals

- Replace the Scala `overture_corpus` module (`overture_corpus/` in `tf-data-platform`) with a typed, tested, PyPI-published Python package at `packages/overture_corpus`.
- Eliminate Iceberg branching from the corpus interface, operating directly on Iceberg snapshots so automated snapshot expiration and maintenance work cleanly.
- Maintain drop-in compatibility with existing production Iceberg corpus tables, `changelog` and `_metadata` side tables, S3 export/bridge layouts, telemetry metrics schemas, and Airflow XCom/output JSON contracts.
- Reuse shared `overture-core` and `overture-spark` primitives (`SparkSedonaJob`, `hadoop_fs`, `test_area`) instead of reimplementing runner, S3, or geometry-filter plumbing.

### Non-Goals

- Porting the legacy Iceberg branching jobs (`CreateBranch`, `GetBranches`, `GetBranchVersions`) or their Airflow DAGs.
- Changing the Iceberg schema of existing production `changelog` or `_metadata` side tables during the Scala-to-Python migration.

## Architecture & Package Layout

```text
packages/overture_corpus/
├── LICENSE                    # Vendored copy of repo-root LICENSE (required for PyPI sdist)
├── pyproject.toml
├── .python-version
├── README.md
├── overture_corpus/
│   ├── __init__.py
│   ├── py.typed
│   ├── config.py              # Typed config dataclasses + catalog/database/S3 store path resolution
│   ├── base.py                # CorpusJob(SparkSedonaJob) — shared config, JSON output writer, logging
│   ├── tables.py              # Iceberg table existence, partition inspection, snapshot lookup, JVM helpers
│   ├── schema.py              # non_null_column, make_id_non_null, schema diffing & ALTER TABLE DDL generation
│   ├── changelog.py           # Entity-level changelog diff (xxhash64 + sorted maps) & append
│   ├── metadata.py            # Per-theme _metadata side-table ensure, MERGE upsert, and reads
│   ├── metrics.py             # Idempotent commit properties, snapshot recovery, telemetry Parquet writer
│   ├── test_area.py           # Thin wrapper over overture_spark.test_area + would_keep() for deletion_area
│   └── jobs/
│       ├── __init__.py
│       ├── register_theme_type.py
│       ├── data_load.py
│       ├── data_export.py
│       ├── create_bridge_file.py
│       └── iceberg_maintenance.py
└── tests/
    ├── conftest.py            # Local Iceberg + Sedona SparkSession fixture
    ├── test_config.py
    ├── test_schema.py
    ├── test_changelog.py
    ├── test_metadata.py
    ├── test_metrics.py
    ├── test_register_theme_type.py
    ├── test_data_load.py
    ├── test_data_export.py
    ├── test_create_bridge_file.py
    └── test_iceberg_maintenance.py
```

### Package Conventions (`overture-core`)

- **Base class:** Every job subclasses `CorpusJob(SparkSedonaJob)` (from `overture_spark.job`). This replaces Scala's `JobRunner`, `JobBase`, and `JobLogger`; `overture-airflow-provider` invokes each job class directly via `module_name`, `class_name`, and JSON `parameters`.
- **Dependencies:** Floor-only version constraints in `pyproject.toml` (`overture-core>=3.1.0`, `overture-spark>=1.7.0`), with local `[tool.uv.sources]` path overrides for sibling packages. Keep PySpark, Sedona, and Iceberg runtime out of base dependencies via a `sql-spark` extra, importing `pyspark` lazily inside functions and under `TYPE_CHECKING` so non-Spark modules remain importable and unit-testable without a JVM.
- **Typing & docs:** Ship `py.typed`, pass `ty` with the root `ty.toml`, satisfy Ruff's `ANN` and `D1` rules with Google-style docstrings, and meet the 95% pytest coverage floor.
- **Reused primitives:**

    - `overture_spark.hadoop_fs`: reading `metadata_input_path` JSON, writing single-file job output JSON, and deleting stale bridge-file partitions (replacing Scala `FileUtils`, `PathUtils`, and `StoreUtils`). Add lightweight `exists()` and shallow `list_dirs()` helpers to `hadoop_fs.py` so `DataExport` and `CreateBridgeFile` avoid full recursive S3 listings via `list_files()`.
    - `overture_spark.test_area` and `overture_core.test_area`: test-area parsing, validation, and DataFrame filtering (replacing Scala `TestAreaFilter`). `overture_corpus.test_area` adds `would_keep()` for `deletion_area` / `test_area` scoping of unmatched rows in `DataLoad`, treating `NULL` geometry as kept and explicitly guarding unreadable WKB as not kept (since `ST_GeomFromWKB` raises on corrupt WKB).
    - `overture_core.takedowns` and `overture_spark.takedowns` *(new shared modules, matching the `test_area` / `entity_violations` split)*: `overture_core.takedowns` owns the schema/column constants (`ID_COLUMN`, `PHONE_COLUMN`, `SUPPORTED_ARRAY_COLUMNS`, `SUPPORTED_COLUMNS`, `TAKEDOWNS_COLUMNS`) and pure-Python normalization/validation; `overture_spark.takedowns` owns `load_takedowns_table`, `validate_target_schema`, `normalize_column_expr`, and Catalyst-native `apply_takedowns` (using broadcast joins / Spark SQL expressions rather than per-row Python UDFs to avoid JVM ↔ Python serialization overhead at planet scale). Both `overture_corpus` and `overture_cdp` consume these directly instead of duplicating takedown code.
    - `overture_spark.iceberg.tables`: `maintain_iceberg_table` (extended with any corpus-specific procedure options if needed) for `CorpusIcebergMaintenance`, and `create_iceberg_table` for fixed-schema side tables.

- **Iceberg table registry:** `overture_core.iceberg.tables.toml` already registers `[tables.corpus]` (catalog/database resolution with `dev_prefix = "database"`) and `[tables.takedowns]`; `config.py` delegates table/database resolution to `overture_core.iceberg.tables.table_ref` instead of reimplementing `{data_namespace}_corpus_{theme_name}`. Main corpus data tables have dynamic per-theme schemas inferred from sample Parquet data in `RegisterThemeType` (so `fields` stays omitted on `[tables.corpus]`). Fixed-schema side tables (`changelog` and `_metadata`) are registered in `overture_core.iceberg.tables.toml` with exact DDL parity to existing per-theme production tables, following `AGENTS.md`.

## Branch-Free Iceberg Model & Compatibility

### Changes

- **No branching APIs or `.refs` reads:** Drop `CreateBranch`, `GetBranches`, `GetBranchVersions`, `ALTER TABLE ... CREATE BRANCH main`, and `<table>.branch_<name>` write targets.
- **Direct table writes:** `DataLoad` writes directly to `catalog.database.table` using `DataFrameWriterV2` with chained `.option("snapshot-property.<key>", value)` calls (since `DataFrameWriterV2` has no `.options(...)` method and Iceberg requires the `snapshot-property.` prefix) followed by `.overwritePartitions()`.
- **Snapshot resolution:** Resolve the current table head via `Spark3Util.loadIcebergTable(spark, fqn).currentSnapshot()` (or `SELECT snapshot_id FROM <table>.history WHERE is_current_ancestor = true ORDER BY made_current_at DESC LIMIT 1`, returning `"0"` on first load when no snapshot exists yet) instead of `<table>.refs` or an unfiltered `<table>.snapshots` sort (which can include non-`main` branch or rolled-back snapshots on existing production tables).
- **Time-travel reads:** Continue using SQL `SELECT * FROM <table> VERSION AS OF <snapshot_id>`, which works consistently across Spark 3.5 / Iceberg 1.5 and Spark 4.1 / Iceberg 1.11.

### Backwards Compatibility with Existing Production Tables

- Existing production `changelog` tables define `branch_name STRING NOT NULL`, existing `_metadata` tables include `branch_name` in their `MERGE INTO` join key (`source`, `table_name`, `branch_name`), and `CorpusLoadMetrics` telemetry Parquet writes `"branch_name"` inside its `metadata` JSON column. To avoid a breaking DDL migration on existing production tables during cutover, `changelog.py`, `metadata.py`, and `metrics.py` continue to write the constant `"main"` without exposing a branch parameter in the Python API.
- `metrics.py` hashes `(load_identity, fqn, source)` for `overture.corpus.load-id` (dropping Scala's `.branch_main` suffix); this is safe because `load_identity` is the per-run Airflow `dag_run.run_id`.
- `SparkSedonaJob.get_param()` rewrites leading `s3://` to `s3a://` on top-level string parameters; output JSON paths (`exportPath`, `deletesExportPath`, `bridgefile_path`) are normalized back to `s3://` so downstream Airflow tasks receive identical URIs.

## Job Specifications & Contracts

<details>
<summary>Details for Agents</summary>

All jobs read `spark.corpus.s3_bucket` (and optional `spark.corpus.catalog_name` override for local/test catalogs) from Spark configuration and resolve catalog/database/table names via `overture_core.iceberg.tables.table_ref` (`{data_namespace}_corpus_{theme_name}` when `data_namespace` is non-empty, or `corpus_{theme_name}`).

Summary of the jobs to be migrated:

### 1. `RegisterThemeType` (`overture_corpus.jobs.register_theme_type`)

- **Purpose:** Create the theme Glue/Iceberg database and register, evolve (`update_schema=True`), or recreate (`force_recreate=True`) a partitioned corpus Iceberg table from sample Parquet data.
- **Key behavior:**

    - Drops `corpus_state` if present in sample data; extracts `primary_source` from `sources[0].dataset` when `source_field` is empty; marks `id_field` non-nullable; ensures `loaded_at TIMESTAMP` exists.
    - Schema diffing and nested `ALTER TABLE` DDL generation live in `schema.py` (pure Python over `StructType`, unit-testable without Spark).
    - Writes result JSON with `table_name`, `latest_version`.

### 2. `DataLoad` (`overture_corpus.jobs.data_load`)

- **Purpose:** Load matched/conflated Parquet data into a corpus Iceberg table (single-source or multi-source), managing `corpus_state` (`active` / `deleted`), expiration policy, changelog, telemetry metrics, and `_metadata` provenance.
- **Key behavior:**

    - Validates non-null IDs, unique IDs, and expected source value (bypassable with `migrate=True`, except null IDs are always rejected).
    - Left-anti joins existing source rows against incoming `(source_field, id_field)` keys; applies `expiration_period_days` and optional `deletion_area` / `test_area` (mutually exclusive) to decide which unmatched rows flip to `deleted` vs. stay retained.
    - Flips `id_field` to non-nullable in Catalyst using `coalesce(col, raise_error(...), sentinel)` (`schema.non_null_column`), selecting a type-appropriate `sentinel` matching `id_field`'s Spark `DataType` so numeric IDs are not cast or rejected.
    - Computes entity-level changelog (`changelog.py`) against the pinned pre-load snapshot using `xxhash64` per comparable column (recursively sorting `MapType` entries by key before `to_json`, widening promoted numeric types, tracking added/dropped columns). Caches prepared changelog rows and always unpersists in `finally`.
    - Writes `overture.corpus.load-id` and `overture.corpus.metrics` snapshot properties atomically via `.option("snapshot-property.<key>", value)` on `df.writeTo(fqn).overwritePartitions()` for retry idempotency (`metrics.py`), and recovers/appends changelog on retry if a prior attempt committed the data table before failing downstream.
    - **Two small Iceberg JVM bridge calls in `tables.py`:**

        1. *Empty-overwrite metadata commit:* When `all_records` is empty and `load_identity` is set, Spark skips `overwritePartitions()`. Call `spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, fqn).newAppend()` to commit a metadata-only snapshot with the idempotency properties.
        2. *Snapshot field-ID geometry lookup:* Resolve the `geometry` column name in a historical snapshot by Iceberg field ID via `SnapshotUtil.schemaFor(table, snapshot_id)` so `deletion_area` / `test_area` works across column renames.

    - Writes telemetry Parquet to `metrics_output_path` (non-fatal on write error), writes output JSON (`table_name`, `latest_version`), and upserts `metadata_input_path` JSON into `_metadata` (non-fatal on write error).

### 3. `DataExport` (`overture_corpus.jobs.data_export`)

- **Purpose:** Export a corpus table at a pinned `version` (or latest snapshot) to Parquet/Delta/JSON, optionally filtered by `source`, with takedowns applied by default.
- **Key behavior:**

    - **Separate mode (`combine_output=False`):** Writes active rows to `{output_path}/corpus/theme={theme}/type={table}/` and deleted rows to `{output_path}/corpus_deletes/theme={theme}/type={table}/`.
    - **Combined mode (`combine_output=True`):** Writes all rows (retaining `corpus_state`) to `{output_path}/corpus/theme={theme}/type={table}/`.
    - Skips rewriting output directories that already exist; loads and applies takedowns lazily only when a write occurs.
    - **Takedowns (`overture_spark.takedowns`):** Applies normalized takedown rules via Catalyst-native broadcast joins and Spark SQL expressions (never SQL `isin`/`lit` literals and avoiding per-row Python UDF serialization overhead at planet scale) so sensitive `column_value` strings never appear in Spark plans, UI, or logs. Fails closed on catalog/permission/network errors; skips only when the takedowns table does not exist in an existing namespace. Shares the constants, schema, loader, and normalization directly with `overture_cdp`.
    - Collects `_metadata` provenance rows and writes output JSON (`exportPath`, `deletesExportPath`, `TableName`, `Version`, `applyTakedowns`, `takedownsTable`, `takedownDroppedRows`, `takedownStrippedCounts`, plus `sources`).

### 4. `CreateBridgeFile` (`overture_corpus.jobs.create_bridge_file`)

- **Purpose:** Generate Overture ID to source-provider ID bridge files, partitioned by `provider/theme/type` with dynamic partition overwrite.
- **Key behavior:**

    - Supports **corpus table mode** (reads active rows at `version` or latest snapshot) and **external input mode** (`custom_input_path` Parquet).
    - Applies whole-record `id` takedowns before exploding `sources`; applies theme/type provider exclusions; coalesces null `provider` to `"unknown"` to avoid `__HIVE_DEFAULT_PARTITION__`; supports `test_area`, `between` / `dataset_between`, and `overwrite_existing` (clearing existing `provider=*/theme=<theme>/type=<table>` partitions before writing so emptied partitions don't leave stale files).
    - Writes output JSON (`bridgefile_path`, `TableName`, `Version`).

### 5. `CorpusIcebergMaintenance` (`overture_corpus.jobs.iceberg_maintenance`)

- **Purpose:** Run `expire_snapshots`, `rewrite_data_files`, and `rewrite_manifests` via `overture_spark.iceberg.tables.maintain_iceberg_table` (extended with any corpus-specific procedure options if needed) on every table in `catalog.database` (data tables, `changelog`, `_metadata`), logging per-table warnings so one table failure does not block the rest.

</details>

## Testing & Parity Verification Plan

### Automated Tests in `overture-core`

- **Pure unit tests (`pytest` with `--extra dev`, no JVM):** config validation, identifier validation, schema diffing & DDL generation, takedown normalization & rule validation, `load_id` / metrics serialization, bridge provider exclusion config.
- **Spark + Iceberg tests (`@pytest.mark.spark` with `--extra sql-spark`):** full Iceberg catalog tests (Hadoop catalog in `tmp_path`) mirroring the existing Scala test suite (`RegisterThemeType`, `DataLoad` including idempotent retry / expiration / `deletion_area` / schema evolution, `ChangelogHelper` including map hashing and promotions, `MetadataHelper`, `TakedownFilter`, `DataExport`, `CreateBridgeFile`, `CorpusIcebergMaintenance`).
- Enforce the 95% coverage floor (`fail_under = 95`), `ruff`, `ty`, and `mkdocs build --strict`.

### Incremental Live Parity Harness (`parity/corpus/`)

Following the [`OvertureMaps/matchers/parity/`](https://github.com/OvertureMaps/matchers/tree/main/parity) pattern, create a standalone `parity/corpus/` directory at the root of `OvertureMaps/overture-core` in **PR 1** alongside the package scaffold and `CorpusIcebergMaintenance`, so each PR can be validated against live dev Glue/Iceberg tables and S3 outputs as it lands (rather than waiting until all 5 jobs are finished):

```text
parity/corpus/
├── README.md              # How to run Scala vs. Python in dev + example compare.py commands
├── compare.py             # Standalone uv script (PEP 723 inline deps: duckdb, pyiceberg, boto3, pyarrow)
└── tests/
    └── test_compare.py    # Local fixture tests (no AWS), under tests/ so Ruff's **/tests/** ignore applies
```

Because `parity/corpus/` lives outside `packages/`, `discover-packages.yml` ignores it, it never ships in a PyPI wheel, and it is deleted once cutover is confirmed. `compare.py` emits JSON parity reports (exit `0` on match, `1` on diff) across five subcommands:

- `maintenance <db_a> <db_b>`: compares per-table Iceberg snapshot counts, active data file counts, and manifest counts (`CorpusIcebergMaintenance`).
- `table <db_a>.<table> <db_b>.<table>`: compares Iceberg schema (column names, types, nullability), partition spec, `corpus_state` counts, symmetric row diff (excluding `loaded_at`), and `overture.corpus.metrics` snapshot property (`RegisterThemeType`, `DataLoad`).
- `parquet <path_a> <path_b>`: compares Parquet schema, partition tree (e.g., `provider=*/theme=*/type=*`), row counts, and symmetric row diff via DuckDB (`DataExport`, `CreateBridgeFile`).
- `side-tables <db_a> <db_b> --table <t>`: compares `changelog` (`id`, `change_type`, sorted `changed_columns`, `source`, `table_name`), `_metadata` (parsed `metadata_json`), and optional `pipeline_metrics` Parquet (`DataLoad`).
- `output-json <s3_a> <s3_b>`: compares job output JSON keys, normalized `s3://` paths, takedown counts/tables, and provenance entries (`RegisterThemeType`, `DataExport`, `CreateBridgeFile`, `DataLoad`).

## Migration & PR Sequence

### Phase 1: `OvertureMaps/overture-core`

| PR | Scope | Live Parity Gate |
|---|---|---|s/test_compare.py`), package scaffold (`LICENSE`, `pyproject.toml`, `.python-version`, minimal `README.md`, `config.py`, `base.py`, `tables.py`, `tests/conftest.py`), CI workflow wiring (`.github/workflows/test_python.yml` `not spark` carve-out, `.github/workflows/sql_engines.yml` Spark/Iceberg coverage-gated job, `.github/workflows/lint.yml` `types` matrix), MkDocs wiring (`docs/overture_corpus.md`, `mkdocs.yml`, `docs/index.md`, `docs/reference/index.md`), one-time PyPI trusted-publisher setup, and `CorpusIcebergMaintenance` | Local fixture tests + smoke-test `compare.py` on two Scala runs (0 diffs) + `compare.py maintenance` on cloned dev tables (`{user}_parity_scala` vs. `{user}_parity_py`). |
| **PR 2** | `schema.py` + `RegisterThemeType` + unit & Iceberg tests | Run `compare.py table` + `output-json` on initial create and `update_schema=True` against dev test datasets. |
| **PR 3** | Shared `overture_core.takedowns` + `overture_spark.takedowns`, `overture_spark.hadoop_fs` (`exists`, shallow `list_dirs`), and `overture_core.iceberg.tables.toml` entries for corpus `changelog` / `_metadata` side tables + tests | Unit & Spark/Iceberg tests (keeps `overture-core` and `overture-spark` releases cleanly scoped for both `overture_corpus` and `overture_cdp`). |
| **PR 4** | Bump `overture-core` / `overture-spark` version floors in `packages/overture_corpus/pyproject.toml` to PR 3's releases; Shared `overture_core.takedowns` + `overture_spark.takedowns` + tests | Unit & Spark/Iceberg tests (keeps `overture-core` and `overture-spark` releases cleanly scoped for both `overture_corpus` and `overture_cdp`). |
| **PR 4** | `metadata.py` + `test_area.py` + `DataExport` + `CreateBridgeFile` + tests | Run `compare.py parquet` + `output-json` against the **same** live corpus snapshot (including takedowns, combined/separate modes, and external bridge mode). |
| **PR 5** | `changelog.py` + `metrics.py` + tests | Unit & Iceberg tests for map-sorting `xxhash64` diffing, promotions, and idempotent commit properties. |
| **PR 6** | `DataLoad` + end-to-end tests | Run `compare.py table` + `side-tables` + `output-json` across initial load, evolved-schema load, expiration, `deletion_area`, and retry recovery. |

### Phase 2: `OvertureMaps/tf-data-platform`

| PR | Scope | Notes |
|---|---|---|
| **PR 7** | Cut over all corpus DAGs to Python `overture-corpus`; remove branching DAGs and caller `BranchName` references | Keeps the Scala JAR in place during soak for easy rollback. |
| **PR 8** | Switch `overture_cdp` (`takedowns.py`, `validate_takedowns.py`, `test_takedowns.py`) to `overture_core.takedowns` / `overture_spark.takedowns`; update corpus docs (`docs/airflow-corpus-dags.md`, `docs/corpus-access.md`, `docs/scala-platform-lines.md`); delete Scala `overture_corpus/` module, `pom.xml` entry, `publish_jars.yml` / `spark_scala_publish.py` / `labeler.yml` corpus entries, `ScalaPackage.CORPUS`, `get_corpus_jar_path_task`, `build_spark_parameters`, and update `AGENTS.md` | Single retirement PR once Python DAGs have soaked in production. |

### Phase 3: `OvertureMaps/overture-core` Cleanup

| PR | Scope | Notes |
|---|---|---|
| **PR 9** | Delete `parity/corpus/` and `packages/overture_corpus/python-migration.md` (replaced by user-facing `packages/overture_corpus/README.md`) | Once cutover is confirmed in production. |

## Open Questions to Confirm in Review

1. **`branch_name` in existing `changelog` and `_metadata` tables:** Write constant `"main"` into existing tables' `branch_name` column, or we could , setting `allow_zero_version = false` or cutting `1.0.0` before PR 7 since default `allow_zero_version = true` publishes `0.x.y`) in `dag_code/task_groups/corpus.py` so patch/minor releases resolve automatically without version-bump PRs while guarding prod against breaking major bumps. Caveat: because `PyPiDownloader` passes `--pre`, avoid publishing `overture-corpus` pre-releases to the shared CodeArtifact repo (keep releases to stable PyPI tags from `overture-core`'s `main`). Confirm this approach vs. explicit pinning or an Airflow Variable.
3. **Takedown code ownership:** Proposed split: move shared takedown constants, schema, and pure-Python normalization to `overture_core.takedowns`, and shared Spark loader, schema validation, Spark SQL normalization, and Catalyst-nativeithout version-bump PRs while guarding prod against breaking major bumps. Caveat: because `PyPiDownloader` passes `--pre`, avoid publishing `overture-corpus` pre-releases to the shared CodeArtifact repo (keep releases to stable PyPI tags from `overture-core`'s `main`). Confirm this approach vs. explicit pinning or an Airflow Variable.
3. **Takedown code ownership:** Proposed split: move shared takedown constants, schema, and pure-Python normalization to `overture_core.takedowns`, and shared Spark loader, schema validation, Spark SQL normalization, and broadcast-UDF filtering to `overture_spark.takedowns` (matching the existing `test_area` and `entity_violations` pattern). Both `overture_corpus` and `overture_cdp` consume them directly with no duplicated logic or cross-repo sync test. Confirm this placement before PR 3.

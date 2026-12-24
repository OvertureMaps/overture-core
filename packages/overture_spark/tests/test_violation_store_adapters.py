"""Unit tests for Spark Violation Store adapters."""

from unittest.mock import MagicMock

import pytest

from overture_spark.entity_violations.merge import (
    VIOLATION_COUNT_METRIC,
    merge_violations,
    one_row_per_key_sql,
    violation_counts,
)
from overture_spark.iceberg.tables import (
    create_iceberg_table,
    maintain_iceberg_table,
    verify_namespace_exists,
)
from overture_spark.entity_violations.update import EntityViolationsUpdate
from overture_spark.entity_violations.row_check import invalid_geometry_check
from overture_spark.entity_violations.row_check import (
    RowCheck,
    ViolatingEntityIdentifier,
    FIRST_SOURCE_RECORD_ID_CONTEXT,
    identify_by_first_source,
    report_and_drop_failing_rows,
    report_failing_rows,
    separate_passing_and_failing_rows,
    unpersist_row_check_cache,
    write_violation_partitions,
)

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

needs_spark = pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)


@pytest.fixture(scope="module")
def spark():
    if pyspark is None:
        pytest.skip("pyspark not installed; requires the sql-spark extra")
    from overture_spark import getSparkSedonaSession

    session = getSparkSedonaSession(
        extra_spark_conf={
            "spark.driver.bindAddress": "127.0.0.1",
            "spark.driver.host": "127.0.0.1",
        }
    )
    yield session
    session.stop()


def make_spark(namespace_exists=True):
    spark = MagicMock()
    if namespace_exists:
        spark.sql.return_value.collect.return_value = []
    else:

        def sql_side_effect(query):
            if query.strip().startswith("DESCRIBE NAMESPACE"):
                raise RuntimeError("namespace not found")
            return MagicMock()

        spark.sql.side_effect = sql_side_effect
    return spark


def test_verify_namespace_exists_skips_short_names():
    spark = make_spark()
    verify_namespace_exists(spark, "violations")
    spark.sql.assert_not_called()


def test_verify_namespace_exists_raises_clear_error():
    spark = make_spark(namespace_exists=False)
    with pytest.raises(RuntimeError, match="could not be resolved"):
        verify_namespace_exists(spark, "catalog.violations.entity_violations")


def test_migration_helpers_are_exported_at_package_level():
    import overture_spark

    assert overture_spark.verify_namespace_exists is verify_namespace_exists
    assert "PARTITION BY" in overture_spark.one_row_per_key_sql("v_violations")
    assert overture_spark.violation_counts is violation_counts
    assert overture_spark.VIOLATION_COUNT_METRIC == "ViolationCount"
    assert overture_spark.EntityViolationsUpdate is EntityViolationsUpdate


def test_unpersist_row_check_cache_releases_shared_cache_once():
    cache = MagicMock()
    passing = MagicMock()
    failing = MagicMock()
    passing._overture_row_check_cache = cache
    failing._overture_row_check_cache = cache

    unpersist_row_check_cache(passing, failing)

    cache.unpersist.assert_called_once_with()
    assert not hasattr(passing, "_overture_row_check_cache")
    assert not hasattr(failing, "_overture_row_check_cache")


def test_unpersist_row_check_cache_is_noop_without_attached_cache():
    class _PlainDataFrame:
        pass

    unpersist_row_check_cache(_PlainDataFrame(), _PlainDataFrame())  # ty: ignore[invalid-argument-type]


def test_report_helper_releases_row_check_cache_on_write_failure(monkeypatch):
    import overture_spark.entity_violations.row_check as row_check_module

    passing = MagicMock()
    failing = MagicMock()
    cleanup = MagicMock()
    seen_storage_levels = []

    def fake_separate(_df, _checks, *, storage_level=None):
        seen_storage_levels.append(storage_level)
        return passing, failing

    monkeypatch.setattr(
        row_check_module,
        "separate_passing_and_failing_rows",
        fake_separate,
    )

    def fail_write(_failing, _names, _path, _entity):
        raise RuntimeError("write failed")

    monkeypatch.setattr(row_check_module, "_overwrite_partitions", fail_write)
    monkeypatch.setattr(
        row_check_module,
        "unpersist_row_check_cache",
        cleanup,
    )

    sentinel_level = MagicMock()
    with pytest.raises(RuntimeError, match="write failed"):
        report_and_drop_failing_rows(
            MagicMock(),
            [RowCheck("bad", "id = 1")],
            "s3://bucket/path",
            ViolatingEntityIdentifier(
                dataset="dataset",
                id="id",
                version="version",
            ),
            storage_level=sentinel_level,
        )
    assert seen_storage_levels == [sentinel_level]
    cleanup.assert_called_once_with(passing, failing)


def test_report_helper_preserves_row_check_cache_for_lazy_passing_output(
    monkeypatch,
):
    import overture_spark.entity_violations.row_check as row_check_module

    passing = MagicMock()
    failing = MagicMock()
    cleanup = MagicMock()
    seen_storage_levels = []

    def fake_separate(_df, _checks, *, storage_level=None):
        seen_storage_levels.append(storage_level)
        return passing, failing

    monkeypatch.setattr(
        row_check_module,
        "separate_passing_and_failing_rows",
        fake_separate,
    )
    monkeypatch.setattr(
        row_check_module,
        "_overwrite_partitions",
        lambda _failing, _names, _path, _entity: None,
    )
    monkeypatch.setattr(
        row_check_module,
        "unpersist_row_check_cache",
        cleanup,
    )

    result = report_and_drop_failing_rows(
        MagicMock(),
        [RowCheck("bad", "id = 1")],
        "s3://bucket/path",
        ViolatingEntityIdentifier(
            dataset="dataset",
            id="id",
            version="version",
        ),
    )

    assert result is passing
    assert seen_storage_levels == [None]
    cleanup.assert_not_called()


def test_report_failing_rows_does_not_persist_or_clear_input_cache(monkeypatch):
    import overture_spark.entity_violations.row_check as row_check_module

    input_df = MagicMock()
    upstream_cache = MagicMock()
    input_df._overture_row_check_cache = upstream_cache
    passing = MagicMock()
    failing = MagicMock()
    seen_storage_levels = []

    def fake_separate(_df, _checks, *, storage_level=None):
        seen_storage_levels.append(storage_level)
        return passing, failing

    monkeypatch.setattr(
        row_check_module,
        "separate_passing_and_failing_rows",
        fake_separate,
    )
    monkeypatch.setattr(
        row_check_module,
        "_overwrite_partitions",
        lambda _failing, _names, _path, _entity: None,
    )

    result = report_failing_rows(
        input_df,
        [RowCheck("bad", "id = 1")],
        "s3://bucket/path",
        ViolatingEntityIdentifier(
            dataset="dataset",
            id="id",
            version="version",
        ),
    )

    assert result is input_df
    assert seen_storage_levels == [None]
    upstream_cache.unpersist.assert_not_called()
    assert input_df._overture_row_check_cache is upstream_cache


def test_entity_violations_update_job_owns_table_merge_and_metrics(monkeypatch):
    import overture_spark.entity_violations.update as update_module

    spark = MagicMock()
    violations = MagicMock()
    counts = MagicMock()
    spark.read.parquet.return_value = violations

    create_table = MagicMock()
    merge = MagicMock()
    count = MagicMock(return_value=counts)
    monkeypatch.setattr(update_module, "create_iceberg_table", create_table)
    monkeypatch.setattr(update_module, "merge_violations", merge)
    monkeypatch.setattr(update_module, "violation_counts", count)

    job = EntityViolationsUpdate()
    job.spark = spark
    job.result.params = {
        "input_path": "s3://bucket/violations",
        "entity_violations_table": "catalog.violations.entity_violations",
        "stage": "stage",
        "snapshot": "snapshot",
    }

    job.execute_job()

    spark.read.parquet.assert_called_once_with("s3a://bucket/violations")
    violations.createOrReplaceTempView.assert_called_once_with("v_violations")
    create_table.assert_called_once_with(
        spark,
        "catalog.violations.entity_violations",
        "entity_violations",
    )
    merge.assert_called_once_with(
        spark,
        "catalog.violations.entity_violations",
        skip_unchanged_updates=True,
    )
    count.assert_called_once_with(violations)
    assert job.violation_count_metrics is counts


def test_create_iceberg_table_rejects_schema_less_spec():
    spark = make_spark()
    with pytest.raises(ValueError, match="no fields registered"):
        create_iceberg_table(spark, "catalog.db.embeddings", "embeddings")


def test_create_entity_violations_table_preserves_ddl():
    spark = make_spark()
    create_iceberg_table(
        spark,
        "catalog.violations.entity_violations",
        "entity_violations",
    )
    create_calls = [
        c.args[0]
        for c in spark.sql.call_args_list
        if "CREATE TABLE IF NOT EXISTS" in c.args[0]
    ]
    assert len(create_calls) == 1
    ddl = create_calls[0]
    assert "catalog.violations.entity_violations" in ddl
    assert "PARTITIONED BY (violation_name, bucket(20, dataset))" in ddl
    assert "dataset STRING NOT NULL" in ddl
    assert "violation_name STRING NOT NULL" in ddl
    assert "id STRING NOT NULL" in ddl
    assert "severity INT NOT NULL" in ddl
    assert "geometry BINARY NOT NULL" in ddl
    assert "'history.expire.max-snapshot-age-ms'='2592000000'" in ddl
    assert "'write.parquet.compression-codec'='zstd'" in ddl
    assert "vacuum_max_snapshot_age_seconds" not in ddl
    assert "write_compression" not in ddl


def test_create_fast_forward_table_preserves_ddl():
    spark = make_spark()
    create_iceberg_table(
        spark,
        "catalog.violations.entity_fast_forward",
        "entity_fast_forward",
    )
    create_calls = [
        c.args[0]
        for c in spark.sql.call_args_list
        if "CREATE TABLE IF NOT EXISTS" in c.args[0]
    ]
    assert len(create_calls) == 1
    ddl = create_calls[0]
    assert "catalog.violations.entity_fast_forward" in ddl
    assert "PARTITIONED BY (violation_name)" in ddl


def test_create_osm_history_table_preserves_ddl():
    spark = make_spark()
    create_iceberg_table(
        spark,
        "catalog.osm.planet_history",
        "osm_history",
    )
    create_calls = [
        c.args[0]
        for c in spark.sql.call_args_list
        if "CREATE TABLE IF NOT EXISTS" in c.args[0]
    ]
    assert len(create_calls) == 1
    ddl = create_calls[0]
    assert "catalog.osm.planet_history" in ddl
    assert "id BIGINT" in ddl
    assert "timestamp TIMESTAMP" in ddl
    assert "tags MAP<STRING, STRING>" in ddl
    assert "refs ARRAY<BIGINT>" in ddl
    assert "members ARRAY<STRUCT<type: STRING, ref: BIGINT, role: STRING>>" in ddl
    assert "PARTITIONED BY (type, bucket(128, id))" in ddl
    assert "'write.distribution-mode'='hash'" in ddl
    assert "'history.expire.max-snapshot-age-ms'='2592000000'" in ddl


def test_maintain_iceberg_table_uses_generic_catalog_database_table():
    spark = make_spark()
    maintain_iceberg_table(
        spark,
        "catalog.database.table",
    )
    sql_calls = [c.args[0] for c in spark.sql.call_args_list]
    maintenance_calls = [sql for sql in sql_calls if "CALL catalog.system." in sql]
    assert len(maintenance_calls) == 3
    assert "expire_snapshots(table => 'database.table')" in maintenance_calls[0]
    assert "rewrite_data_files(table => 'database.table')" in maintenance_calls[1]
    assert "rewrite_manifests(table => 'database.table')" in maintenance_calls[2]


def test_maintain_iceberg_table_requires_explicit_catalog():
    spark = make_spark()
    for table_name in ("database.table", "table"):
        with pytest.raises(
            ValueError,
            match="catalog.database.table",
        ):
            maintain_iceberg_table(spark, table_name)
    assert spark.sql.call_count == 0


@pytest.mark.spark
@needs_spark
def test_osm_history_spark_schema_preserves_collection_types(spark):
    import pyspark.sql.types as T

    from overture_spark.iceberg.schema import get_spark_schema

    schema = get_spark_schema("osm_history")
    assert isinstance(schema["id"].dataType, T.LongType)
    assert isinstance(schema["timestamp"].dataType, T.TimestampType)
    assert isinstance(schema["tags"].dataType, T.MapType)
    assert isinstance(schema["refs"].dataType, T.ArrayType)
    assert isinstance(schema["refs"].dataType.elementType, T.LongType)
    assert isinstance(schema["members"].dataType, T.ArrayType)
    assert isinstance(schema["members"].dataType.elementType, T.StructType)


@pytest.mark.spark
@needs_spark
def test_ddl_required_columns_match_registry_schema():
    from overture_spark.iceberg.schema import get_spark_schema
    from overture_spark.iceberg.tables import _ddl_table, _ddl_type
    from overture_core.iceberg.tables import table_spec

    spec = table_spec("entity_violations")
    columns, _, _ = _ddl_table(spec)
    schema = get_spark_schema("entity_violations")
    for field in spec.fields:
        spark_field = schema[field["name"]]
        if not field["nullable"]:
            assert f"{field['name']} {_ddl_type(field)} NOT NULL" in columns
            assert spark_field.nullable is False


def get_merge_sql(spark):
    return next(
        c.args[0] for c in spark.sql.call_args_list if "MERGE INTO" in c.args[0]
    )


def test_merge_violations_preserves_merge_sql():
    spark = make_spark()
    merge_violations(spark, "catalog.violations.entity_violations")
    sql = get_merge_sql(spark)
    assert "FROM v_violations" in sql
    assert "v.id <=> s.id" in sql
    assert "v.version <=> s.version" in sql
    assert "WHEN MATCHED THEN" in sql


def test_merge_violations_custom_view_and_skip_guard():
    spark = make_spark()
    merge_violations(
        spark,
        "catalog.violations.entity_violations",
        view_name="custom_view",
        skip_unchanged_updates=True,
    )
    sql = get_merge_sql(spark)
    assert "FROM custom_view" in sql
    assert "WHEN MATCHED AND NOT" in sql
    assert "v.severity <=> s.severity" in sql


def test_one_row_per_key_highest_severity():
    sql = one_row_per_key_sql("v_violations")
    assert "PARTITION BY" in sql
    assert "ORDER BY severity DESC, context, geometry" in sql


@pytest.mark.spark
@needs_spark
def test_violation_counts_one_row_per_merge_key(spark):
    import pyspark.sql.types as T

    counterpart_type = T.StructType(
        [
            T.StructField("dataset", T.StringType(), True),
            T.StructField("id", T.StringType(), True),
            T.StructField("version", T.StringType(), True),
        ]
    )
    schema = T.StructType(
        [
            T.StructField("dataset", T.StringType(), False),
            T.StructField("violation_name", T.StringType(), False),
            T.StructField("id", T.StringType(), False),
            T.StructField("version", T.StringType(), False),
            T.StructField("severity", T.IntegerType(), False),
            T.StructField("geometry", T.BinaryType(), True),
            T.StructField("context", T.StringType(), True),
            T.StructField("counterpart", counterpart_type, True),
        ]
    )
    df = spark.createDataFrame(
        [
            ("d", "bad_thing", "1", "v", 1, bytearray(b"\x01"), "{}", ("x", "c", "v")),
            ("d", "bad_thing", "1", "v", 2, bytearray(b"\x02"), "{}", ("x", "c", "v")),
        ],
        schema,
    )

    rows = violation_counts(df).collect()

    assert [
        (row.metric_id, row.value, row.primary_partition, row.sub_partition)
        for row in rows
    ] == [(VIOLATION_COUNT_METRIC, 1.0, "d", "bad_thing")]


def _count_tuples(spark, path):
    rows = violation_counts(spark.read.parquet(path)).collect()
    return sorted((r.primary_partition, r.sub_partition, r.value) for r in rows)


@pytest.fixture
def failing_rows(spark):
    return spark.createDataFrame(
        [
            ("A", "1", "v1", bytearray(b"\x00"), "bad_thing", 1, None),
            ("A", "2", "v1", bytearray(b"\x00"), "bad_thing", 1, None),
            ("B", "3", "v1", bytearray(b"\x00"), "bad_thing", 1, None),
            ("A", "4", "v1", bytearray(b"\x00"), "other_thing", 2, None),
        ],
        "dataset string, id string, version string, geometry binary, "
        "violation_name string, severity int, context string",
    )


_COUNT_ENTITY = ViolatingEntityIdentifier(
    dataset="dataset",
    id="id",
    version="version",
)


@pytest.mark.spark
@needs_spark
def test_violation_counts_by_dataset_and_violation_name(spark, failing_rows, tmp_path):
    path = str(tmp_path)
    write_violation_partitions(
        failing_rows, ["bad_thing", "other_thing"], path, _COUNT_ENTITY
    )

    assert _count_tuples(spark, path) == [
        ("A", "bad_thing", 2.0),
        ("A", "other_thing", 1.0),
        ("B", "bad_thing", 1.0),
    ]


@pytest.mark.spark
@needs_spark
def test_violation_counts_zero_for_check_without_failures(
    spark, failing_rows, tmp_path
):
    path = str(tmp_path)
    write_violation_partitions(
        failing_rows, ["bad_thing", "never_fails"], path, _COUNT_ENTITY
    )

    assert ("", "never_fails", 0.0) in _count_tuples(spark, path)


@pytest.mark.spark
@needs_spark
def test_violation_counts_unpartitioned_bundle_by_column(spark, failing_rows, tmp_path):
    import pyspark.sql.functions as F

    from overture_spark.iceberg.schema import get_spark_schema

    path = str(tmp_path / "invalid")
    counterpart_type = get_spark_schema("entity_violations")["counterpart"].dataType
    failing_rows.withColumn(
        "counterpart", F.lit(None).cast(counterpart_type)
    ).write.parquet(path)

    assert _count_tuples(spark, path) == [
        ("A", "bad_thing", 2.0),
        ("A", "other_thing", 1.0),
        ("B", "bad_thing", 1.0),
    ]


@pytest.mark.spark
@needs_spark
def test_violation_counts_repeated_row_counts_once(spark, failing_rows, tmp_path):
    path = str(tmp_path)
    repeated = failing_rows.union(failing_rows.where("id = '1'"))
    write_violation_partitions(repeated, ["bad_thing"], path, _COUNT_ENTITY)

    assert ("A", "bad_thing", 2.0) in _count_tuples(spark, path)


@pytest.mark.spark
@needs_spark
def test_violation_counts_rows_are_violation_count_metrics(
    spark, failing_rows, tmp_path
):
    path = str(tmp_path)
    write_violation_partitions(failing_rows, ["bad_thing"], path, _COUNT_ENTITY)

    metric_ids = {
        r.metric_id for r in violation_counts(spark.read.parquet(path)).collect()
    }
    assert metric_ids == {VIOLATION_COUNT_METRIC}


def test_invalid_geometry_check_is_spark_bound():
    check = invalid_geometry_check(
        "invalid",
        precision=7,
        context={"row": "CAST(id AS STRING)"},
    )
    assert "ST_ReducePrecision" in check.fails_when
    assert "'row', CAST(id AS STRING)" in check.context
    escaped = invalid_geometry_check(
        "invalid",
        context={"owner's id": "CAST(id AS STRING)"},
    )
    assert (
        "'owner\\'s id'"
        in invalid_geometry_check(
            "invalid",
            context={"owner's id": "CAST(id AS STRING)"},
        ).context
    )


@pytest.mark.spark
@needs_spark
def test_report_helpers_write_failures_and_keep_expected_rows(spark, tmp_path):
    df = spark.createDataFrame(
        [(1, bytearray(b"\x01")), (2, bytearray(b"\x02"))],
        "id int, geometry binary",
    )
    check = RowCheck("c", "id = 1")
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(id AS STRING)",
        version="0",
    )

    passing = report_and_drop_failing_rows(
        df,
        [check],
        str(tmp_path),
        entity,
    )
    assert [row.id for row in passing.collect()] == [2]

    returned = report_failing_rows(
        df,
        [check],
        str(tmp_path),
        entity,
    )
    assert returned.count() == 2


@pytest.mark.spark
@needs_spark
def test_row_separation_supports_multiple_checks_and_scratch_collision(spark):
    df = spark.createDataFrame(
        [(1, "keep"), (2, "keep")],
        "id int, __row_check_hit string",
    )
    checks = [
        RowCheck("c0", "id = 1"),
        RowCheck("c1", "id = 2"),
    ]
    passing, failing = separate_passing_and_failing_rows(df, checks)
    assert passing.collect() == []
    assert sorted(
        (
            row.id,
            row.violation_name,
            row.asDict()["__row_check_hit"],
        )
        for row in failing.collect()
    ) == [(1, "c0", "keep"), (2, "c1", "keep")]


@pytest.mark.spark
@needs_spark
def test_repeated_separation_preserves_context_and_identifiers(spark):
    df = spark.createDataFrame(
        [(1, 7, "old", {"entity_id": "x"}, bytearray(b"\x01"))],
        "id int, severity int, violation_name string, context struct<entity_id:string>, geometry binary",
    )
    _, first = separate_passing_and_failing_rows(
        df,
        [RowCheck("first", "id = 1")],
    )
    _, second = separate_passing_and_failing_rows(
        first,
        [
            RowCheck(
                "second",
                "context.entity_id = 'x'",
                context="context",
            )
        ],
    )
    rows = {row.id: row for row in second.collect()}
    assert rows[1].violation_name == "second"
    assert rows[1].context == '{"entity_id":"x"}'

    import overture_spark.entity_violations.row_check as row_check_module

    shaped = row_check_module._shape_as_violation_rows(
        second,
        ViolatingEntityIdentifier(
            dataset="'d'",
            id="context.entity_id",
            version="0",
        ),
    ).collect()
    assert [(row.id, row.severity) for row in shaped] == [("x", 1)]


@pytest.mark.spark
@needs_spark
def test_hit_struct_carries_explicit_metadata_marker(spark):
    df = spark.createDataFrame(
        [(1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    _, failing = separate_passing_and_failing_rows(
        df,
        [RowCheck("c", "id = 1")],
    )
    from pyspark.sql.types import StructType

    hit_column = next(
        (
            field.name
            for field in failing.schema.fields
            if isinstance(field.dataType, StructType)
            and "__overture_row_check_metadata"
            in {nested.name for nested in field.dataType.fields}
        )
    )
    assert hit_column is not None


@pytest.mark.spark
@needs_spark
def test_context_expression_is_guarded_by_failure(spark):
    df = spark.createDataFrame(
        [(0, bytearray(b"\x00")), (1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    check = RowCheck(
        "guarded",
        "id > 0",
        context="map('value', element_at(array('a'), id))",
    )
    passing, failing = separate_passing_and_failing_rows(df, [check])
    assert [row.id for row in passing.collect()] == [0]
    rows = failing.collect()
    assert len(rows) == 1
    assert rows[0].id == 1
    assert rows[0].context == '{"value":"a"}'


@pytest.mark.spark
@needs_spark
def test_nondeterministic_predicates_use_one_materialized_flag_set(spark):
    import random

    from pyspark import StorageLevel
    import pyspark.sql.functions as F

    udf_name = "_test_row_check_coin_flip"
    spark.udf.register(
        udf_name,
        F.udf(lambda: random.random() < 0.5, "boolean").asNondeterministic(),
    )
    df = spark.createDataFrame([(id,) for id in range(100)], "id int")
    try:
        passing, failing = separate_passing_and_failing_rows(
            df,
            [RowCheck("random", f"{udf_name}()")],
            storage_level=StorageLevel.MEMORY_AND_DISK,
        )
        try:
            passing_ids = {row.id for row in passing.collect()}
            failing_ids = {row.id for row in failing.collect()}
        finally:
            unpersist_row_check_cache(passing, failing)
    finally:
        spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {udf_name}")
    assert passing_ids.isdisjoint(failing_ids)
    assert passing_ids | failing_ids == set(range(100))
    assert failing_ids


@pytest.mark.spark
@needs_spark
def test_row_separation_is_lazy_without_persistence_by_default(spark, monkeypatch):
    from pyspark.sql import DataFrame

    def reject_persist(self, *_args, **_kwargs):
        raise AssertionError("default row separation must not persist")

    def reject_cache(self):
        raise AssertionError("default row separation must not cache")

    def reject_count(self):
        raise AssertionError("default row separation must not eagerly count")

    def reject_local_checkpoint(self, eager=False):
        raise AssertionError("row separation must not use local checkpoints")

    monkeypatch.setattr(DataFrame, "persist", reject_persist)
    monkeypatch.setattr(DataFrame, "cache", reject_cache)
    monkeypatch.setattr(DataFrame, "count", reject_count)
    monkeypatch.setattr(DataFrame, "localCheckpoint", reject_local_checkpoint)

    df = spark.createDataFrame([(1,), (2,)], "id int")
    passing, failing = separate_passing_and_failing_rows(
        df,
        [RowCheck("even", "id % 2 = 0")],
    )
    assert not hasattr(passing, "_overture_row_check_cache")
    assert not hasattr(failing, "_overture_row_check_cache")
    unpersist_row_check_cache(passing, failing)
    assert [row.id for row in passing.collect()] == [1]
    assert [row.id for row in failing.collect()] == [2]


@pytest.mark.spark
@needs_spark
def test_row_separation_opt_in_uses_recomputable_persistence(spark, monkeypatch):
    from pyspark import StorageLevel
    from pyspark.sql import DataFrame

    persist_calls = []
    original_persist = DataFrame.persist
    original_local_checkpoint = DataFrame.localCheckpoint

    def tracked_persist(self, storage_level=StorageLevel.MEMORY_AND_DISK):
        persist_calls.append(storage_level)
        return original_persist(self, storage_level)

    def reject_count(self):
        raise AssertionError("opt-in row separation must not eagerly count")

    def reject_local_checkpoint(self, eager=False):
        raise AssertionError("row separation must not use local checkpoints")

    monkeypatch.setattr(DataFrame, "persist", tracked_persist)
    monkeypatch.setattr(DataFrame, "count", reject_count)
    monkeypatch.setattr(DataFrame, "localCheckpoint", reject_local_checkpoint)
    try:
        df = spark.createDataFrame([(1,), (2,)], "id int")
        passing, failing = separate_passing_and_failing_rows(
            df,
            [RowCheck("even", "id % 2 = 0")],
            storage_level=StorageLevel.DISK_ONLY,
        )
        assert hasattr(passing, "_overture_row_check_cache")
        assert hasattr(failing, "_overture_row_check_cache")
        assert [row.id for row in passing.collect()] == [1]
        assert [row.id for row in failing.collect()] == [2]
        assert persist_calls == [StorageLevel.DISK_ONLY]
        unpersist_row_check_cache(passing, failing)
        assert not hasattr(passing, "_overture_row_check_cache")
        assert not hasattr(failing, "_overture_row_check_cache")
    finally:
        spark.catalog.clearCache()
        monkeypatch.setattr(DataFrame, "localCheckpoint", original_local_checkpoint)


@pytest.mark.spark
@needs_spark
@pytest.mark.parametrize(
    ("case_sensitive", "counterpart_present"),
    ((False, True), (True, False)),
)
def test_metadata_columns_honor_spark_case_setting(
    spark,
    case_sensitive,
    counterpart_present,
):
    import pyspark.sql.types as T
    import overture_spark.entity_violations.row_check as row_check_module

    counterpart_type = T.StructType(
        [
            T.StructField("dataset", T.StringType(), True),
            T.StructField("id", T.StringType(), True),
            T.StructField("version", T.StringType(), True),
        ]
    )
    df = spark.createDataFrame(
        [(1, 7, "old", "ctx", ("p", "d", "v"), bytearray(b"\x01"))],
        T.StructType(
            [
                T.StructField("id", T.IntegerType(), False),
                T.StructField("Severity", T.IntegerType(), True),
                T.StructField("Violation_Name", T.StringType(), True),
                T.StructField("Context", T.StringType(), True),
                T.StructField("Counterpart", counterpart_type, True),
                T.StructField("geometry", T.BinaryType(), True),
            ]
        ),
    )
    old_setting = spark.conf.get("spark.sql.caseSensitive", "false")
    spark.conf.set("spark.sql.caseSensitive", str(case_sensitive).lower())
    try:
        _, failing = separate_passing_and_failing_rows(
            df,
            [RowCheck("c", "id = 1", severity=1)],
        )
        shaped = row_check_module._shape_as_violation_rows(
            failing,
            ViolatingEntityIdentifier(
                dataset="'d'",
                id="CAST(Severity AS STRING)",
                version="0",
            ),
        )
        row = shaped.first()
    finally:
        spark.conf.set("spark.sql.caseSensitive", old_setting)

    assert row is not None
    assert row.id == "7"
    assert row.severity == 1
    assert (row.counterpart is not None) is counterpart_present


@pytest.mark.spark
@needs_spark
def test_scratch_hit_collision_survives_partition_writing(spark, tmp_path):
    df = spark.createDataFrame(
        [(1, "input", bytearray(b"\x01")), (2, "other", bytearray(b"\x02"))],
        "id int, __row_check_hit_0 string, geometry binary",
    )
    check = RowCheck("c", "id = 1")
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(id AS STRING)",
        version="0",
    )
    _, failing = separate_passing_and_failing_rows(df, [check])
    write_violation_partitions(
        failing,
        (check,),
        str(tmp_path),
        entity,
    )
    rows = spark.read.parquet(f"{tmp_path}/violation_name=c/").collect()
    assert [(row.id, row.violation_name) for row in rows] == [("1", "c")]


@pytest.mark.spark
@needs_spark
def test_partition_writing_keeps_columns_after_a_struct_a_check_reads(spark, tmp_path):
    # The check reads two fields of `names` inside a lambda, in both fails_when
    # and context, and `geometry` comes after `names`. Rendering that context in
    # the exploded struct let nested column pruning drop `geometry`, failing the
    # write with "Couldn't find geometry#N".
    df = spark.createDataFrame(
        [
            (
                "1",
                {
                    "primary": "A",
                    "common": {"en": "B"},
                    "rules": [{"language": "fr", "value": "C"}],
                },
                bytearray(b"\x01"),
            )
        ],
        # `primary` and `value` go unread, so Spark has nested fields to prune.
        "id string, names struct<primary: string, common: map<string, string>, "
        "rules: array<struct<language: string, value: string>>>, geometry binary",
    )
    unlisted = (
        "exists(names.rules, r -> "
        "NOT array_contains(map_keys(names.common), r.language))"
    )
    check = RowCheck(
        "c", unlisted, context=f"map('unlisted', CAST({unlisted} AS string))"
    )
    entity = ViolatingEntityIdentifier(dataset="'d'", id="id", version="'v'")
    _, failing = separate_passing_and_failing_rows(df, [check])
    write_violation_partitions(failing, (check,), str(tmp_path), entity)
    rows = spark.read.parquet(f"{tmp_path}/violation_name=c/").collect()
    assert [(row.id, bytes(row.geometry), row.context) for row in rows] == [
        ("1", b"\x01", '{"unlisted":"true"}')
    ]


@pytest.mark.spark
@needs_spark
def test_row_separation_requires_checks_and_rejects_invalid_checks(spark):
    df = spark.createDataFrame([(1,)], "id int")
    with pytest.raises(ValueError, match="at least one RowCheck"):
        separate_passing_and_failing_rows(df, [])
    with pytest.raises(ValueError, match="RowCheck 'agg'"):
        separate_passing_and_failing_rows(
            df,
            [RowCheck("agg", "sum(id) > 0")],
        )
    with pytest.raises(ValueError, match="RowCheck 'broken'"):
        separate_passing_and_failing_rows(
            df,
            [RowCheck("broken", "no_such_column = 1")],
        )


@pytest.mark.spark
@needs_spark
def test_violation_name_helpers_reject_bad_values(spark):
    from overture_spark.entity_violations.row_check import (
        _require_violation_name,
        _unused_column_names,
    )

    with pytest.raises(ValueError, match="violation name"):
        _require_violation_name("Bad")
    df = spark.createDataFrame(
        [(1, "keep")],
        "id int, __row_check_hit_0 string",
    )
    names = _unused_column_names(df, "__row_check_hit", 3)
    assert "__row_check_hit_0" not in names


@pytest.mark.spark
@needs_spark
def test_unlisted_violation_names_are_discovered_and_validated(spark):
    from overture_spark.entity_violations.row_check import _unlisted_names

    violations = spark.createDataFrame(
        [("c",), ("d",)],
        "violation_name string",
    )
    assert _unlisted_names(violations, ["c"]) == ["d"]

    nulls = spark.createDataFrame(
        [(None,)],
        "violation_name string",
    )
    with pytest.raises(ValueError, match="NULL violation_name"):
        _unlisted_names(nulls, [])

    unsafe = spark.createDataFrame(
        [("Bad/name",)],
        "violation_name string",
    )
    with pytest.raises(ValueError, match="violation name"):
        _unlisted_names(unsafe, [])
    non_string = spark.createDataFrame(
        [(1,)],
        "violation_name int",
    )
    with pytest.raises(TypeError, match="violation_name must be str"):
        _unlisted_names(non_string, [])


@pytest.mark.spark
@needs_spark
def test_identify_by_first_source_uses_context(spark):
    df = spark.createDataFrame(
        [("a", bytearray(b"\x01"), "d", "t", "r")],
        "id string, geometry binary, source_dataset string, source_version string, record_id string",
    )
    df = df.withColumn(
        "sources",
        __import__("pyspark.sql.functions", fromlist=["expr"]).expr(
            "array(named_struct('dataset', source_dataset, "
            "'update_time', source_version, 'record_id', record_id))"
        ),
    )
    _, failing = separate_passing_and_failing_rows(
        df,
        [
            RowCheck(
                "c",
                "true",
                context=FIRST_SOURCE_RECORD_ID_CONTEXT,
            )
        ],
    )
    row = failing.first()
    assert row is not None
    assert row.context == '{"record_id":"r"}'
    entity = identify_by_first_source()
    assert entity.dataset == "sources[0].dataset"


@pytest.mark.spark
@needs_spark
def test_row_separation_handles_null_predicates(spark):
    df = spark.createDataFrame(
        [(1, True), (2, False), (3, None)],
        "id int, ok boolean",
    )
    passing, failing = separate_passing_and_failing_rows(
        df, [RowCheck.fails_unless("not_ok", "ok")]
    )
    assert [row.id for row in passing.collect()] == [1]
    assert sorted(row.id for row in failing.collect()) == [2, 3]


@pytest.mark.spark
@needs_spark
def test_context_is_evaluated_against_original_input_columns(spark):
    df = spark.createDataFrame(
        [(7, "original")],
        "severity int, violation_name string",
    )
    _, failing = separate_passing_and_failing_rows(
        df,
        [
            RowCheck(
                "c",
                "severity > 0",
                severity=1,
                context=(
                    "map('severity', CAST(severity AS STRING), 'name', violation_name)"
                ),
            )
        ],
    )
    row = failing.first()
    assert row is not None
    assert row.context == '{"severity":"7","name":"original"}'
    assert row.violation_name == "c"
    assert row.severity == 1


@pytest.mark.spark
@needs_spark
def test_write_violation_partitions_writes_store_schema(spark, tmp_path):
    df = spark.createDataFrame(
        [(1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    check = RowCheck("c", "id = 1")
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(id AS STRING)",
        version="0",
    )
    _, failing = separate_passing_and_failing_rows(df, [check])
    write_violation_partitions(failing, [check], str(tmp_path), entity)

    rows = spark.read.parquet(f"{tmp_path}/violation_name=c/").collect()
    assert [(row.id, row.violation_name) for row in rows] == [("1", "c")]


@pytest.mark.spark
@needs_spark
def test_shape_casts_identifier_counterpart_and_null_geometry(spark):
    import pyspark.sql.types as T
    import overture_spark.entity_violations.row_check as row_check_module

    counterpart_type = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("dataset", T.StringType(), True),
            T.StructField("version", T.StringType(), True),
        ]
    )
    df = spark.createDataFrame(
        [
            (1, 7, None, ("p", "d", "v")),
            (2, 8, None, None),
        ],
        T.StructType(
            [
                T.StructField("id", T.IntegerType(), False),
                T.StructField("severity", T.IntegerType(), True),
                T.StructField("geometry", T.BinaryType(), True),
                T.StructField("counterpart", counterpart_type, True),
            ]
        ),
    )
    _, failing = separate_passing_and_failing_rows(
        df,
        [RowCheck("c", "id IN (1, 2)", severity=1)],
    )
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(severity AS STRING)",
        version="0",
    )
    shaped = row_check_module._shape_as_violation_rows(failing, entity)
    rows = {row.id: row for row in shaped.collect()}
    assert set(rows) == {"7", "8"}
    assert rows["7"].severity == 1
    assert rows["7"].geometry == b""
    assert rows["7"].counterpart.asDict() == {
        "dataset": "d",
        "id": "p",
        "version": "v",
    }
    assert rows["8"].counterpart is None


@pytest.mark.spark
@needs_spark
def test_write_violation_partitions_clears_empty_stale_partition(
    spark,
    tmp_path,
):
    stale = spark.createDataFrame([("stale",)], "id string")
    stale.write.mode("overwrite").parquet(f"{tmp_path}/violation_name=c/")
    df = spark.createDataFrame(
        [(1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    check = RowCheck("c", "id = 2")
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(id AS STRING)",
        version="0",
    )
    _, failing = separate_passing_and_failing_rows(df, [check])
    write_violation_partitions(failing, [check], str(tmp_path), entity)

    rows = spark.read.parquet(f"{tmp_path}/violation_name=c/").collect()
    assert rows == []


@pytest.mark.spark
@needs_spark
def test_write_violation_partitions_cleans_staging_after_failure(
    spark,
    tmp_path,
    monkeypatch,
):
    import overture_spark.entity_violations.row_check as row_check_module

    df = spark.createDataFrame(
        [(1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    check = RowCheck("c", "id = 1")
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="CAST(id AS STRING)",
        version="0",
    )
    _, failing = separate_passing_and_failing_rows(df, [check])

    def fail_write(_df, _path):
        raise RuntimeError("write failed")

    deleted = []
    monkeypatch.setattr(row_check_module, "_write_parquet", fail_write)
    monkeypatch.setattr(
        row_check_module,
        "delete_prefix",
        lambda _spark, staging: deleted.append(staging),
    )

    with pytest.raises(RuntimeError, match="write failed"):
        write_violation_partitions(failing, [check], str(tmp_path), entity)
    assert len(deleted) == 1
    assert "/_staging_" in deleted[0]


@pytest.mark.spark
@needs_spark
def test_shape_rejects_invalid_identifier(spark):
    import overture_spark.entity_violations.row_check as row_check_module

    df = spark.createDataFrame(
        [(1, bytearray(b"\x01"))],
        "id int, geometry binary",
    )
    _, failing = separate_passing_and_failing_rows(
        df,
        [RowCheck("c", "id = 1")],
    )
    entity = ViolatingEntityIdentifier(
        dataset="'d'",
        id="((",
        version="0",
    )
    with pytest.raises(ValueError, match="ViolatingEntityIdentifier"):
        row_check_module._shape_as_violation_rows(failing, entity)


@pytest.mark.spark
@needs_spark
def test_delete_staging_failure_is_logged_not_raised(
    spark,
    monkeypatch,
):
    import overture_spark.entity_violations.row_check as row_check_module

    def fail_delete(_spark, _staging):
        raise RuntimeError("cleanup failed")

    monkeypatch.setattr(row_check_module, "delete_prefix", fail_delete)
    row_check_module._delete_staging(spark, "s3://b/_staging_test")


@pytest.mark.spark
@needs_spark
def test_spark_feature_schema_matches_contract():
    from overture_spark.iceberg.schema import (
        get_spark_schema,
    )

    schema = get_spark_schema("entity_violations")
    assert [field.name for field in schema.fields] == [
        "dataset",
        "violation_name",
        "id",
        "version",
        "severity",
        "geometry",
        "context",
        "counterpart",
    ]


@pytest.mark.spark
@needs_spark
def test_schema_less_registered_table_is_rejected():
    from overture_spark.iceberg.schema import get_spark_schema

    with pytest.raises(ValueError, match="no fields registered"):
        get_spark_schema("embeddings")

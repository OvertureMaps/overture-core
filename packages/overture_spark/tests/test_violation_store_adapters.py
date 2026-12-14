"""Unit tests for Spark Violation Store adapters."""

from unittest.mock import MagicMock

import pytest

from overture_spark.entity_violations.merge import (
    merge_violations,
    one_row_per_key_sql,
)
from overture_spark.iceberg.tables import (
    _verify_namespace_exists,
    create_iceberg_table,
)
from overture_spark.entity_violations.row_check import invalid_geometry_check

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

needs_spark = pytest.mark.skipif(
    pyspark is None, reason="pyspark not installed; requires the sql-spark extra"
)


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
    _verify_namespace_exists(spark, "violations")
    spark.sql.assert_not_called()


def test_verify_namespace_exists_raises_clear_error():
    spark = make_spark(namespace_exists=False)
    with pytest.raises(RuntimeError, match="could not be resolved"):
        _verify_namespace_exists(spark, "catalog.violations.entity_violations")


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
    assert "'vacuum_max_snapshot_age_seconds'='2592000'" in ddl
    assert "'write_compression'='zstd'" in ddl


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


def test_invalid_geometry_check_is_spark_bound():
    check = invalid_geometry_check(
        "invalid",
        precision=7,
        context={"row": "CAST(id AS STRING)"},
    )
    assert "ST_ReducePrecision" in check.fails_when
    assert "'row', CAST(id AS STRING)" in check.context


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

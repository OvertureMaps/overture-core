"""Spark adapters for the Violation Store."""

from overture_spark.entity_violations.merge import (
    merge_violations,
    one_row_per_key_sql,
    parse_csv_list,
)
from overture_spark.entity_violations.schema import (
    get_entity_fast_forward_schema,
    get_feature_violations_schema,
    get_spark_schema,
)
from overture_spark.entity_violations.tables import (
    create_iceberg_table,
    create_entity_fast_forward_table,
    create_entity_violations_table,
)
from overture_spark.entity_violations.row_check import (
    FIRST_SOURCE_RECORD_ID_CONTEXT,
    RowCheck,
    ViolatingEntityIdentifier,
    identify_by_first_source,
    invalid_geometry_check,
    report_and_drop_failing_rows,
    report_failing_rows,
    separate_passing_and_failing_rows,
    write_violation_partitions,
)

__all__ = [
    "FIRST_SOURCE_RECORD_ID_CONTEXT",
    "create_entity_fast_forward_table",
    "create_entity_violations_table",
    "create_iceberg_table",
    "get_entity_fast_forward_schema",
    "get_feature_violations_schema",
    "get_spark_schema",
    "RowCheck",
    "ViolatingEntityIdentifier",
    "merge_violations",
    "one_row_per_key_sql",
    "parse_csv_list",
    "identify_by_first_source",
    "invalid_geometry_check",
    "report_and_drop_failing_rows",
    "report_failing_rows",
    "separate_passing_and_failing_rows",
    "write_violation_partitions",
]

"""Spark adapters for the Violation Store."""

from overture_spark.entity_violations.merge import (
    VIOLATION_COUNT_METRIC,
    merge_violations,
    one_row_per_key_sql,
    violation_counts,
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
    unpersist_row_check_cache,
    write_violation_partitions,
)
from overture_spark.entity_violations.update import EntityViolationsUpdate

__all__ = [
    "FIRST_SOURCE_RECORD_ID_CONTEXT",
    "RowCheck",
    "ViolatingEntityIdentifier",
    "merge_violations",
    "one_row_per_key_sql",
    "VIOLATION_COUNT_METRIC",
    "violation_counts",
    "identify_by_first_source",
    "invalid_geometry_check",
    "report_and_drop_failing_rows",
    "report_failing_rows",
    "separate_passing_and_failing_rows",
    "unpersist_row_check_cache",
    "write_violation_partitions",
    "EntityViolationsUpdate",
]

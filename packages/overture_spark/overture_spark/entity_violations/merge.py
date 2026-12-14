"""Spark SQL merge helpers for the entity violations table."""

from typing import TYPE_CHECKING

from overture_core.entity_violations import parse_csv_list as _parse_csv_list

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_VIOLATION_COLUMNS = (
    "dataset, violation_name, id, version, severity, geometry, context, counterpart"
)

parse_csv_list = _parse_csv_list


def one_row_per_key_sql(view_name: str) -> str:
    """Select one row per MERGE key, keeping the highest severity.

    Args:
        view_name: Registered Spark temp view containing violation rows.

    Returns:
        Spark SQL selecting one row per MERGE key.
    """
    return f"""
        SELECT {_VIOLATION_COLUMNS}
        FROM (
            SELECT
                {_VIOLATION_COLUMNS},
                row_number() OVER (
                    PARTITION BY
                        dataset,
                        violation_name,
                        id,
                        version,
                        IF(counterpart.id IS NULL, NULL, counterpart)
                    ORDER BY severity DESC, context, geometry
                ) AS _key_rank
            FROM {view_name}
        )
        WHERE _key_rank = 1
    """


def merge_violations(
    spark: "SparkSession",
    table_name: str,
    view_name: str = "v_violations",
    skip_unchanged_updates: bool = False,
) -> "DataFrame":
    """Upsert one row per key from view_name into table_name.

    Args:
        spark: Active Spark session.
        table_name: Fully qualified entity violations table name.
        view_name: Registered Spark temp view containing violation rows.
        skip_unchanged_updates: Whether unchanged payloads skip the update branch.

    Returns:
        Spark DataFrame for the executed MERGE statement.
    """
    when_matched = "WHEN MATCHED THEN"
    if skip_unchanged_updates:
        when_matched = """WHEN MATCHED AND NOT (
                v.severity <=> s.severity
                AND v.context <=> s.context
                AND v.geometry <=> s.geometry
            ) THEN"""

    merge_result = spark.sql(
        f"""
        MERGE INTO {table_name} v
        USING ({one_row_per_key_sql(view_name)}) s
        ON v.id <=> s.id
            AND v.violation_name = s.violation_name
            AND v.version <=> s.version
            AND (
                    (v.counterpart.id IS NULL AND s.counterpart.id IS NULL)
                OR (
                    v.counterpart.dataset <=> s.counterpart.dataset
                    AND v.counterpart.id <=> s.counterpart.id
                    AND v.counterpart.version <=> s.counterpart.version
                )
            )
            AND v.dataset <=> s.dataset
        {when_matched}
            UPDATE SET
                severity = s.severity,
                geometry = s.geometry,
                context = s.context
        WHEN NOT MATCHED THEN
            INSERT (dataset, violation_name, id, version, severity, geometry, context, counterpart)
            VALUES (s.dataset, s.violation_name, s.id, s.version, s.severity, s.geometry, s.context, s.counterpart)
        """
    )
    merge_result.collect()
    return merge_result

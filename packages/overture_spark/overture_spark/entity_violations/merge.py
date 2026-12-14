"""Spark SQL merge helpers for the entity violations table."""

from typing import TYPE_CHECKING

from overture_core.entity_violations import parse_csv_list as _parse_csv_list
from overture_core.iceberg.tables import table_spec

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_SPEC = table_spec("entity_violations")
_VIOLATION_COLUMNS = ", ".join(field["name"] for field in _SPEC.fields)
_INSERT_COLUMNS = _VIOLATION_COLUMNS
_MERGE_KEY = ("dataset", "violation_name", "id", "version", "counterpart")
_UPDATE_COLUMNS_NAMES = ("severity", "geometry", "context")
_UPDATE_COLUMNS = ",\n                ".join(
    f"{column} = s.{column}" for column in _UPDATE_COLUMNS_NAMES
)

parse_csv_list = _parse_csv_list


def one_row_per_key_sql(view_name: str) -> str:
    """Select one row per MERGE key, keeping the highest severity.

    Args:
        view_name: Registered Spark temp view containing violation rows.

    Returns:
        Spark SQL selecting one row per MERGE key.
    """
    partition_keys = ",\n                        ".join(
        "IF(counterpart.id IS NULL, NULL, counterpart)"
        if column == "counterpart"
        else column
        for column in _MERGE_KEY
    )
    return f"""
        SELECT {_VIOLATION_COLUMNS}
        FROM (
            SELECT
                {_VIOLATION_COLUMNS},
                row_number() OVER (
                    PARTITION BY
                        {partition_keys}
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
        unchanged = "\n                AND ".join(
            f"v.{column} <=> s.{column}" for column in _UPDATE_COLUMNS_NAMES
        )
        when_matched = f"""WHEN MATCHED AND NOT (
                {unchanged}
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
                {_UPDATE_COLUMNS}
        WHEN NOT MATCHED THEN
            INSERT ({_INSERT_COLUMNS})
            VALUES ({", ".join(f"s.{field['name']}" for field in _SPEC.fields)})
        """
    )
    merge_result.collect()
    return merge_result

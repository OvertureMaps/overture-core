"""Spark-bound row-check execution for the Violation Store."""

from __future__ import annotations

import logging
import re
import uuid
from typing import TYPE_CHECKING, Sequence

from overture_core.entity_violations.row_check import (
    RowCheck,
    ViolatingEntityIdentifier,
)
from overture_core.entity_violations.row_check import (
    FIRST_SOURCE_RECORD_ID_CONTEXT as _FIRST_SOURCE_RECORD_ID_CONTEXT,
)
from overture_spark.iceberg.schema import get_spark_schema
from overture_spark.hadoop_fs import delete_prefix, normalize_s3_uri

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

logger = logging.getLogger(__name__)

FIRST_SOURCE_RECORD_ID_CONTEXT = _FIRST_SOURCE_RECORD_ID_CONTEXT
_VIOLATION_NAME = re.compile(r"[a-z][a-z0-9_]*")
_HIT = "__row_check_hit"


def _require_violation_name(name: str) -> None:
    if not isinstance(name, str) or not _VIOLATION_NAME.fullmatch(name):
        raise ValueError(
            f"violation name {name!r} must match {_VIOLATION_NAME.pattern}"
        )


def report_and_drop_failing_rows(
    df: "DataFrame",
    checks: Sequence[RowCheck],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
) -> "DataFrame":
    """Write every check failure and return the rows that pass every check.

    Args:
        df: Rows to validate.
        checks: Row checks to apply.
        path: Violation partition output path.
        violating_entity: SQL expressions identifying violating entities.

    Returns:
        Rows that pass every check.
    """
    passing, failing = separate_passing_and_failing_rows(df, checks)
    _overwrite_partitions(failing, [c.name for c in checks], path, violating_entity)
    return passing


def report_failing_rows(
    df: "DataFrame",
    checks: Sequence[RowCheck],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
) -> "DataFrame":
    """Write every check failure and return every input row.

    Args:
        df: Rows to validate.
        checks: Row checks to apply.
        path: Violation partition output path.
        violating_entity: SQL expressions identifying violating entities.

    Returns:
        The unchanged input DataFrame.
    """
    _, failing = separate_passing_and_failing_rows(df, checks)
    _overwrite_partitions(failing, [c.name for c in checks], path, violating_entity)
    return df


def separate_passing_and_failing_rows(
    df: "DataFrame", checks: Sequence[RowCheck]
) -> tuple["DataFrame", "DataFrame"]:
    """Return passing rows and one failing row per failed check.

    Args:
        df: Rows to validate.
        checks: Row checks to apply.

    Returns:
        A tuple containing passing rows and failing rows.

    Raises:
        ValueError: If no row checks are supplied or a check is invalid.
    """
    import pyspark.sql.functions as F

    if not checks:
        raise ValueError("at least one RowCheck is required")
    previous_hit = _find_hit_column(df)
    previous_metadata = _find_original_metadata_columns(df)
    previous_metadata = _find_original_metadata_columns(df)
    if previous_metadata is not None:
        previous_violation_name, previous_severity, previous_context = previous_metadata
        df = (
            df.withColumn(
                "violation_name",
                F.col(previous_violation_name),
            )
            .withColumn(
                "severity",
                F.col(previous_severity),
            )
            .withColumn(
                "context",
                F.col(previous_context),
            )
        )
    elif previous_hit is not None:
        df = (
            df.withColumn(
                "violation_name",
                F.col(f"{previous_hit}.original_violation_name"),
            )
            .withColumn(
                "severity",
                F.col(f"{previous_hit}.original_severity"),
            )
            .withColumn(
                "context",
                F.col(f"{previous_hit}.original_context"),
            )
        )
    drop_columns: list[str] = []
    if previous_hit is not None:
        drop_columns.append(previous_hit)
    if previous_metadata is not None:
        drop_columns.extend(previous_metadata)
    if drop_columns:
        df = df.drop(*drop_columns)
    for check in checks:
        _require_valid_check(df, check)
    hit, *flags, context_column = _unused_column_names(df, _HIT, len(checks) + 2)
    flagged = df.select("*", *[_fails(c).alias(f) for c, f in zip(checks, flags)])
    original_violation_name = (
        F.col("violation_name")
        if "violation_name" in df.columns
        else F.lit(None).cast("string")
    )
    original_severity = F.col("severity") if "severity" in df.columns else F.lit(None)
    original_context = F.col("context") if "context" in df.columns else F.lit(None)
    original_violation_name_column = _unused_column_names(
        df, f"{_HIT}_original_violation_name", 1
    )[0]
    original_severity_column = _unused_column_names(df, f"{_HIT}_original_severity", 1)[
        0
    ]
    original_context_column = _unused_column_names(df, f"{_HIT}_original_context", 1)[0]
    hits = F.array(
        *[
            _hit(
                i,
                c,
                F.col(f),
                original_violation_name,
                original_severity,
                original_context,
            )
            for i, (c, f) in enumerate(zip(checks, flags))
        ]
    )
    failing = (
        flagged.withColumn(hit, F.explode(hits))
        .where(F.col(f"{hit}.fails"))
        .withColumn(context_column, _context(checks, F.col(f"{hit}.index")))
        .withColumn("violation_name", F.col(f"{hit}.violation_name"))
        .withColumn("severity", F.col(f"{hit}.severity"))
        .withColumn("context", F.col(context_column))
        .withColumn(original_violation_name_column, original_violation_name)
        .withColumn(original_severity_column, original_severity)
        .withColumn(original_context_column, original_context)
        .drop(*flags, context_column)
    )
    any_fails = " OR ".join(f"COALESCE({c.fails_when}, false)" for c in checks)
    return df.where(f"NOT ({any_fails})"), failing


def _require_valid_check(df: "DataFrame", check: RowCheck) -> None:
    """Analyze the check as its own branch and name invalid checks."""
    import pyspark.sql.functions as F
    from pyspark.sql.utils import AnalysisException, ParseException

    try:
        df.where(_fails(check)).select(F.to_json(F.expr(check.context)))
    except (AnalysisException, ParseException) as e:
        raise ValueError(f"RowCheck {check.name!r} is invalid here: {e}") from e


def _fails(check: RowCheck) -> "Column":
    import pyspark.sql.functions as F

    return F.coalesce(F.expr(check.fails_when), F.lit(False))


def _hit(
    index: int,
    check: RowCheck,
    fails: "Column",
    original_violation_name: "Column",
    original_severity: "Column",
    original_context: "Column",
) -> "Column":
    import pyspark.sql.functions as F

    return F.struct(
        fails.alias("fails"),
        F.lit(index).alias("index"),
        F.lit(check.name).alias("violation_name"),
        F.lit(check.severity).alias("severity"),
        F.to_json(F.expr(check.context)).alias("context"),
        original_violation_name.alias("original_violation_name"),
        original_severity.alias("original_severity"),
        original_context.alias("original_context"),
    )


def _context(checks: Sequence[RowCheck], index: "Column") -> "Column":
    import pyspark.sql.functions as F

    context = F.when(index == 0, F.to_json(F.expr(checks[0].context)))
    for i, check in enumerate(checks[1:], start=1):
        context = context.when(index == i, F.to_json(F.expr(check.context)))
    return context


def _unused_column_names(df: "DataFrame", prefix: str, count: int) -> list[str]:
    taken = {c.lower() for c in df.columns}
    while any(f"{prefix}_{i}".lower() in taken for i in range(count)):
        prefix = f"_{prefix}"
    return [f"{prefix}_{i}" for i in range(count)]


def _find_hit_column(df: "DataFrame") -> str | None:
    """Find the metadata struct allocated by the prior row-separation call."""
    from pyspark.sql.types import StructType

    required_fields = {
        "fails",
        "index",
        "violation_name",
        "severity",
        "context",
        "original_violation_name",
        "original_severity",
        "original_context",
    }
    for field in df.schema.fields:
        if isinstance(field.dataType, StructType):
            if required_fields <= {nested.name for nested in field.dataType.fields}:
                name = field.name
                if isinstance(name, str):
                    return name
    return None


def _find_original_metadata_columns(
    df: "DataFrame",
) -> tuple[str, str, str] | None:
    """Find original-value scratch columns from a prior separation call."""
    violation_name = next(
        (
            name
            for name in df.columns
            if name.lower().startswith(f"{_HIT}_original_violation_name")
        ),
        None,
    )
    severity = next(
        (
            name
            for name in df.columns
            if name.lower().startswith(f"{_HIT}_original_severity")
        ),
        None,
    )
    context = next(
        (
            name
            for name in df.columns
            if name.lower().startswith(f"{_HIT}_original_context")
        ),
        None,
    )
    if violation_name and severity and context:
        return violation_name, severity, context
    return None


def write_violation_partitions(
    failing: "DataFrame",
    checks: Sequence[RowCheck | str],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
) -> None:
    """Overwrite one Violation Store partition for every listed check.

    Args:
        failing: Shaped failing rows.
        checks: Row checks or violation names to create partitions for.
        path: Violation partition output path.
        violating_entity: SQL expressions identifying violating entities.

    Raises:
        ValueError: If a violation name is invalid or a failing row is unnamed.
    """
    listed = [c if isinstance(c, str) else c.name for c in checks]
    _overwrite_partitions(
        failing, listed, path, violating_entity, include_unlisted=True
    )


def _overwrite_partitions(
    failing: "DataFrame",
    names: list[str],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
    *,
    include_unlisted: bool = False,
) -> None:
    for name in names:
        _require_violation_name(name)

    path = normalize_s3_uri(path)
    spark = failing.sparkSession
    staging = f"{path}/_staging_{uuid.uuid4().hex}"
    try:
        shaped = _shape_as_violation_rows(failing, violating_entity)
        _write_parquet(shaped, staging)
        import pyspark.sql.functions as F
        from pyspark.sql import DataFrame
        from pyspark import StorageLevel

        violations = (
            DataFrame(
                spark._jsparkSession.createDataFrame(
                    spark.read.parquet(f"{staging}/*.parquet")._jdf.rdd(),
                    shaped._jdf.schema(),
                ),
                spark,
            )
            .repartition("violation_name")
            .persist(StorageLevel.DISK_ONLY)
        )
        try:
            if include_unlisted:
                names = names + _unlisted_names(violations, names)
            for name in names:
                _write_parquet(
                    violations.where(F.col("violation_name") == name),
                    f"{path}/violation_name={name}/",
                )
        finally:
            violations.unpersist()
    finally:
        _delete_staging(spark, staging)


def _write_parquet(df: "DataFrame", path: str) -> None:
    df.write.mode("overwrite").option("compression", "zstd").parquet(path)


def _delete_staging(spark: "SparkSession", staging: str) -> None:
    try:
        delete_prefix(spark, staging)
    except Exception:
        logger.warning("Could not delete violation staging %s", staging, exc_info=True)


def _unlisted_names(violations: "DataFrame", listed: list[str]) -> list[str]:
    found: list[str] = []
    for r in violations.select("violation_name").distinct().collect():
        name = r.violation_name
        if name is None:
            raise ValueError("failing has rows with a NULL violation_name")
        if not isinstance(name, str):
            raise TypeError(f"violation_name must be str, got {type(name).__name__}")
        found.append(name)
    unlisted = sorted(set(found) - set(listed))
    for name in unlisted:
        _require_violation_name(name)
    return unlisted


def identify_by_first_source(
    geometry: str = "geometry",
) -> ViolatingEntityIdentifier:
    """Identify an Overture feature by first source.

    Args:
        geometry: SQL expression yielding geometry in WKB form.

    Returns:
        SQL expressions identifying each violating entity.
    """
    from overture_core.entity_violations.row_check import (
        identify_by_first_source as core_identify,
    )

    return core_identify(geometry)


def invalid_geometry_check(
    name: str,
    geometry: str = "geometry",
    *,
    precision: int | None = None,
    context: dict[str, str] | None = None,
) -> RowCheck:
    """Create a NULL, invalid, or empty WKB geometry check.

    Args:
        name: Lowercase path-safe violation name.
        geometry: SQL expression yielding geometry in WKB form.
        precision: Optional precision used to test empty geometry.
        context: Additional string context entries.

    Returns:
        A Spark-bound row check for invalid or empty geometry.
    """
    geom = f"ST_GeomFromWKB({geometry})"
    reduced = (
        geom
        if precision is None
        else f"ST_ReducePrecision(ST_MakeValid({geom}), {precision})"
    )
    reason = (
        f"CASE WHEN {geom} IS NULL THEN 'Null geometry'"
        f" WHEN NOT ST_IsValid({geom}) THEN ST_IsValidReason({geom})"
        " ELSE 'Empty geometry' END"
    )
    entries = {"reason": reason, **(context or {})}
    return RowCheck.fails_unless(
        name,
        f"ST_IsValid({geom}) AND NOT ST_IsEmpty({reduced})",
        context="map(" + ", ".join(f"'{k}', {v}" for k, v in entries.items()) + ")",
    )


def _shape_as_violation_rows(
    failing: "DataFrame",
    violating_entity: ViolatingEntityIdentifier,
) -> "DataFrame":
    """Shape failing rows into the entity violations schema."""
    import pyspark.sql.functions as F

    hit_column = _find_hit_column(failing)
    original_metadata = _find_original_metadata_columns(failing)
    identifier_input = failing
    if original_metadata is not None:
        original_violation_name, original_severity, original_context = original_metadata
        identifier_input = (
            failing.withColumn(
                "violation_name",
                F.col(original_violation_name),
            )
            .withColumn(
                "severity",
                F.col(original_severity),
            )
            .withColumn(
                "context",
                F.col(original_context),
            )
        )
    elif hit_column is not None:
        identifier_input = (
            failing.withColumn(
                "violation_name",
                F.col(f"{hit_column}.original_violation_name"),
            )
            .withColumn(
                "severity",
                F.col(f"{hit_column}.original_severity"),
            )
            .withColumn(
                "context",
                F.col(f"{hit_column}.original_context"),
            )
        )

    counterpart_type = get_spark_schema("entity_violations")["counterpart"].dataType
    if "counterpart" in failing.columns:
        input_counterpart = F.col("counterpart")
        counterpart = (
            F.when(
                F.isnull(input_counterpart),
                F.lit(None).cast(counterpart_type),
            )
            .otherwise(
                F.struct(
                    F.col("counterpart.dataset").cast("string").alias("dataset"),
                    F.col("counterpart.id").cast("string").alias("id"),
                    F.col("counterpart.version").cast("string").alias("version"),
                ).cast(counterpart_type)
            )
            .cast(counterpart_type)
            .alias("counterpart")
        )
    else:
        counterpart = F.lit(None).cast(counterpart_type).alias("counterpart")

    check_violation_name = (
        F.col(f"{hit_column}.violation_name")
        if hit_column is not None
        else F.col("violation_name")
    )
    check_severity = (
        F.col(f"{hit_column}.severity") if hit_column is not None else F.col("severity")
    )
    check_context = (
        F.col(f"{hit_column}.context") if hit_column is not None else F.col("context")
    )
    from pyspark.sql.utils import AnalysisException, ParseException

    try:
        return identifier_input.select(
            F.expr(violating_entity.dataset).cast("string").alias("dataset"),
            check_violation_name.alias("violation_name"),
            F.expr(violating_entity.id).cast("string").alias("id"),
            F.expr(violating_entity.version).cast("string").alias("version"),
            check_severity.cast("int").alias("severity"),
            F.coalesce(
                F.expr(violating_entity.geometry).cast("binary"),
                F.lit(b"").cast("binary"),
            ).alias("geometry"),
            check_context.cast("string").alias("context"),
            counterpart.cast(counterpart_type).alias("counterpart"),
        )
    except (AnalysisException, ParseException) as e:
        raise ValueError(f"{violating_entity!r} is invalid here: {e}") from e

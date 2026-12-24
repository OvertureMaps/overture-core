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
    from pyspark import StorageLevel
    from pyspark.sql import Column, DataFrame, SparkSession

logger = logging.getLogger(__name__)

FIRST_SOURCE_RECORD_ID_CONTEXT = _FIRST_SOURCE_RECORD_ID_CONTEXT
_VIOLATION_NAME = re.compile(r"[a-z][a-z0-9_]*")
_HIT = "__row_check_hit"
_HIT_METADATA_FIELD = "__overture_row_check_metadata"
_HIT_METADATA_VALUE = "overture_row_check_hit"


def _require_violation_name(name: str) -> None:
    if not isinstance(name, str) or not _VIOLATION_NAME.fullmatch(name):
        raise ValueError(
            f"violation name {name!r} must match {_VIOLATION_NAME.pattern}"
        )


def _matching_column_name(df: "DataFrame", name: str) -> str | None:
    """Resolve a column name using the Spark session's case setting."""
    try:
        setting = df.sparkSession.conf.get("spark.sql.caseSensitive", "false")
        case_sensitive = str(setting).lower() == "true"
    except (AttributeError, KeyError, TypeError):
        case_sensitive = False
    if case_sensitive:
        return name if name in df.columns else None
    wanted = name.lower()
    return next((column for column in df.columns if column.lower() == wanted), None)


def _set_column(df: "DataFrame", name: str, value: "Column") -> "DataFrame":
    """Set a column by its resolved Spark name."""
    actual = _matching_column_name(df, name)
    return df.withColumn(actual or name, value)


def report_and_drop_failing_rows(
    df: "DataFrame",
    checks: Sequence[RowCheck],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
    *,
    storage_level: "StorageLevel | None" = None,
) -> "DataFrame":
    """Write every check failure and return the rows that pass every check.

    The returned DataFrame is lazy, but writing violations eagerly evaluates
    the input before this helper returns. By default, check flags are not
    persisted. Pass ``storage_level`` to persist the check flags once across
    the violation write and returned DataFrame (for example, when checks use
    nondeterministic predicates), then call ``unpersist_row_check_cache`` on
    the returned DataFrame after its last action to release that cache.

    Args:
        df: Rows to validate.
        checks: Row checks to apply.
        path: Violation partition output path.
        violating_entity: SQL expressions identifying violating entities.
        storage_level: Optional Spark ``StorageLevel`` to persist the check
            flags across both outputs. Defaults to ``None`` (no persistence).

    Returns:
        Rows that pass every check.
    """
    passing, failing = separate_passing_and_failing_rows(
        df, checks, storage_level=storage_level
    )
    try:
        _overwrite_partitions(failing, [c.name for c in checks], path, violating_entity)
    except Exception:
        unpersist_row_check_cache(passing, failing)
        raise
    return passing


def report_failing_rows(
    df: "DataFrame",
    checks: Sequence[RowCheck],
    path: str,
    violating_entity: ViolatingEntityIdentifier,
) -> "DataFrame":
    """Write every check failure and return every input row.

    Writing violations eagerly evaluates the input before this helper returns,
    without persisting check flags.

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


def unpersist_row_check_cache(*dataframes: "DataFrame") -> None:
    """Release any shared cache owned by row-separation outputs.

    Safe to call when no cache is attached (a no-op when row separation ran
    with the default ``storage_level=None``).

    Args:
        dataframes: Passing or failing outputs from row-separation calls.
    """
    caches: list[object] = []
    for df in dataframes:
        cache = getattr(df, "_overture_row_check_cache", None)
        if cache is not None and all(cache is not other for other in caches):
            caches.append(cache)
    for cache in caches:
        unpersist = getattr(cache, "unpersist", None)
        if callable(unpersist):
            unpersist()
    for df in dataframes:
        if hasattr(df, "_overture_row_check_cache"):
            delattr(df, "_overture_row_check_cache")


def separate_passing_and_failing_rows(
    df: "DataFrame",
    checks: Sequence[RowCheck],
    *,
    storage_level: "StorageLevel | None" = None,
) -> tuple["DataFrame", "DataFrame"]:
    """Return passing rows and one failing row per failed check.

    Both outputs are lazy and do not persist or eagerly scan the input by
    default, avoiding executor memory pressure on large DataFrames with
    deterministic predicates. Pass ``storage_level`` (for example
    ``StorageLevel.DISK_ONLY`` or ``StorageLevel.MEMORY_AND_DISK``) to persist
    one shared cache of the check flags lazily so the first action caches them
    for subsequent actions (for example, when checks use nondeterministic
    predicates), then call ``unpersist_row_check_cache`` on either output after
    its last action to release the cache.

    Args:
        df: Rows to validate.
        checks: Row checks to apply.
        storage_level: Optional Spark ``StorageLevel`` to persist the check
            flags lazily across both outputs. Defaults to ``None`` (no
            persistence).

    Returns:
        A tuple containing passing rows and failing rows.

    Raises:
        ValueError: If no row checks are supplied or a check is invalid.
    """
    import pyspark.sql.functions as F

    if not checks:
        raise ValueError("at least one RowCheck is required")
    previous_hit = _find_hit_column(df)
    if previous_hit is not None:
        df = _set_column(
            df,
            "violation_name",
            F.col(f"{previous_hit}.original_violation_name"),
        )
        df = _set_column(
            df,
            "severity",
            F.col(f"{previous_hit}.original_severity"),
        )
        df = _set_column(
            df,
            "context",
            F.col(f"{previous_hit}.original_context"),
        )
    drop_columns: list[str] = []
    if previous_hit is not None:
        drop_columns.append(previous_hit)
    if drop_columns:
        df = df.drop(*drop_columns)
    for check in checks:
        _require_valid_check(df, check)
    hit, *names = _unused_column_names(df, _HIT, 2 * len(checks) + 1)
    flags, contexts = names[: len(checks)], names[len(checks) :]
    flagged = df.select("*", *[_fails(c).alias(f) for c, f in zip(checks, flags)])
    # Render each context here, not inside the exploded hit struct. A context
    # that reads nested fields in a lambda (e.g. names.rules with
    # map_keys(names.common)) lets Spark 3.5's nested column pruning move those
    # fields below the explode, where it drops columns read after the struct
    # (e.g. geometry): "Couldn't find geometry#N in [...]" at execution.
    flagged = flagged.select(
        "*",
        *[
            F.when(F.col(f), F.to_json(F.expr(c.context)))
            .otherwise(F.lit(None).cast("string"))
            .alias(x)
            for c, f, x in zip(checks, flags, contexts)
        ],
    )
    if storage_level is not None:
        flagged = flagged.persist(storage_level)
    violation_name_column = _matching_column_name(df, "violation_name")
    severity_column = _matching_column_name(df, "severity")
    context_column = _matching_column_name(df, "context")
    original_violation_name = (
        F.col(violation_name_column)
        if violation_name_column is not None
        else F.lit(None).cast("string")
    )
    original_severity = (
        F.col(severity_column) if severity_column is not None else F.lit(None)
    )
    original_context = (
        F.col(context_column) if context_column is not None else F.lit(None)
    )
    hits = F.array(
        *[
            _hit(
                i,
                c,
                F.col(f),
                F.col(x),
                original_violation_name,
                original_severity,
                original_context,
            )
            for i, (c, f, x) in enumerate(zip(checks, flags, contexts))
        ]
    )
    failing = flagged.withColumn(hit, F.explode(hits)).where(F.col(f"{hit}.fails"))
    failing = _set_column(
        failing,
        "violation_name",
        F.col(f"{hit}.violation_name"),
    )
    failing = _set_column(
        failing,
        "severity",
        F.col(f"{hit}.severity"),
    )
    failing = _set_column(
        failing,
        "context",
        F.col(f"{hit}.context"),
    ).drop(*flags, *contexts)
    any_fails = F.lit(False)
    for flag in flags:
        any_fails = any_fails | F.col(flag)
    passing = flagged.where(~any_fails).drop(*flags, *contexts)
    if storage_level is not None:
        setattr(passing, "_overture_row_check_cache", flagged)
        setattr(failing, "_overture_row_check_cache", flagged)
    return passing, failing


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
    context: "Column",
    original_violation_name: "Column",
    original_severity: "Column",
    original_context: "Column",
) -> "Column":
    import pyspark.sql.functions as F

    return F.struct(
        F.lit(_HIT_METADATA_VALUE).alias(_HIT_METADATA_FIELD),
        fails.alias("fails"),
        F.lit(index).alias("index"),
        F.lit(check.name).alias("violation_name"),
        F.lit(check.severity).alias("severity"),
        context.alias("context"),
        original_violation_name.alias("original_violation_name"),
        original_severity.alias("original_severity"),
        original_context.alias("original_context"),
    )


def _unused_column_names(df: "DataFrame", prefix: str, count: int) -> list[str]:
    taken = {c.lower() for c in df.columns}
    while any(f"{prefix}_{i}".lower() in taken for i in range(count)):
        prefix = f"_{prefix}"
    return [f"{prefix}_{i}" for i in range(count)]


def _find_hit_column(df: "DataFrame") -> str | None:
    """Find the metadata struct allocated by the prior row-separation call."""
    from pyspark.sql.types import StructType

    required_fields = {
        _HIT_METADATA_FIELD,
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
                metadata_field = next(
                    (
                        nested
                        for nested in field.dataType.fields
                        if nested.name == _HIT_METADATA_FIELD
                    ),
                    None,
                )
                if metadata_field is None:
                    continue
                name = field.name
                if isinstance(name, str):
                    return name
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

        violations = DataFrame(
            spark._jsparkSession.createDataFrame(
                spark.read.parquet(f"{staging}/*.parquet")._jdf.rdd(),
                shaped._jdf.schema(),
            ),
            spark,
        ).persist(StorageLevel.DISK_ONLY)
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
    from sqlglot import exp

    context_entries = ", ".join(
        f"{exp.Literal.string(key).sql(dialect='spark')}, {value}"
        for key, value in entries.items()
    )
    return RowCheck.fails_unless(
        name,
        f"ST_IsValid({geom}) AND NOT ST_IsEmpty({reduced})",
        context=f"map({context_entries})",
    )


def _shape_as_violation_rows(
    failing: "DataFrame",
    violating_entity: ViolatingEntityIdentifier,
) -> "DataFrame":
    """Shape failing rows into the entity violations schema."""
    import pyspark.sql.functions as F

    hit_column = _find_hit_column(failing)
    identifier_input = failing
    if hit_column is not None:
        identifier_input = _set_column(
            failing,
            "violation_name",
            F.col(f"{hit_column}.original_violation_name"),
        )
        identifier_input = _set_column(
            identifier_input,
            "severity",
            F.col(f"{hit_column}.original_severity"),
        )
        identifier_input = _set_column(
            identifier_input,
            "context",
            F.col(f"{hit_column}.original_context"),
        )

    counterpart_type = get_spark_schema("entity_violations")["counterpart"].dataType
    counterpart_column = _matching_column_name(failing, "counterpart")
    if counterpart_column is not None:
        input_counterpart = F.col(counterpart_column)
        counterpart = (
            F.when(
                F.isnull(input_counterpart),
                F.lit(None).cast(counterpart_type),
            )
            .otherwise(
                F.struct(
                    F.col(f"{counterpart_column}.dataset")
                    .cast("string")
                    .alias("dataset"),
                    F.col(f"{counterpart_column}.id").cast("string").alias("id"),
                    F.col(f"{counterpart_column}.version")
                    .cast("string")
                    .alias("version"),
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

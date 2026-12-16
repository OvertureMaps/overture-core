"""Generic Spark Iceberg DDL for registered table specs."""

from typing import TYPE_CHECKING
from collections.abc import Mapping

from overture_core.iceberg.tables import FieldSpec, TableSpec, table_spec

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def _collection_field_type(field: FieldSpec, key: str) -> str:
    metadata: Mapping[str, object] = field
    value = metadata.get(key)
    if not isinstance(value, str):
        raise ValueError(f"field {field['name']!r} requires {key}")
    return value


def verify_namespace_exists(spark: "SparkSession", table_name: str) -> None:
    """Verify that the catalog namespace exists before DDL.

    Args:
        spark: Active Spark session.
        table_name: Fully qualified Iceberg table name.

    Raises:
        RuntimeError: If the catalog namespace could not be resolved.
    """
    parts = table_name.split(".")
    if len(parts) < 3:
        return
    catalog, database = parts[0], parts[1]
    catalog_and_db = f"{catalog}.{database}"
    try:
        from pyspark.sql.utils import AnalysisException

        namespace_errors = (AnalysisException, RuntimeError)
    except ImportError:
        namespace_errors = (RuntimeError,)
    try:
        spark.sql(f"DESCRIBE NAMESPACE {catalog_and_db}").collect()
    except namespace_errors as e:
        raise RuntimeError(
            f"Namespace '{catalog_and_db}' could not be resolved. Likely causes: "
            f"(1) the '{database}' namespace has not been created in Tofu "
            "(namespaces are managed by Tofu, not by this job); "
            f"(2) the '{catalog}' catalog is misconfigured or pointed at the "
            "wrong backend, so the lookup is querying the wrong catalog "
            "(for S3 Tables under GlueCatalog, verify the federated "
            "'glue.id' = '<account>:s3tablescatalog/<bucket>' is set); "
            "or (3) the execution role lacks access to the namespace. "
            f"Original error: {e}"
        ) from e


_verify_namespace_exists = verify_namespace_exists


def _ddl_scalar_type(kind: str) -> str:
    if kind == "string":
        return "STRING"
    if kind == "binary":
        return "BINARY"
    if kind == "integer":
        return "INT"
    if kind == "long":
        return "BIGINT"
    if kind == "boolean":
        return "BOOLEAN"
    if kind == "timestamp":
        return "TIMESTAMP"
    if kind == "double":
        return "DOUBLE"
    raise ValueError(f"unsupported scalar field type {kind!r}")


def _ddl_type(field: FieldSpec) -> str:
    kind = str(field["type"])
    if kind in (
        "string",
        "binary",
        "integer",
        "long",
        "boolean",
        "timestamp",
        "double",
    ):
        return _ddl_scalar_type(kind)
    if kind == "array":
        element_type = _collection_field_type(field, "element_type")
        if element_type == "struct":
            nested = field.get("fields", ())
            struct = ", ".join(
                f"{child['name']}: {_ddl_type(child)}" for child in nested
            )
            return f"ARRAY<STRUCT<{struct}>>"
        return f"ARRAY<{_ddl_scalar_type(element_type)}>"
    if kind == "map":
        key_type = _collection_field_type(field, "key_type")
        value_type = _collection_field_type(field, "value_type")
        return f"MAP<{_ddl_scalar_type(key_type)}, {_ddl_scalar_type(value_type)}>"
    nested = field.get("fields", ())
    return (
        "STRUCT<"
        + ", ".join(f"{child['name']}: {_ddl_type(child)}" for child in nested)
        + ">"
    )


def _ddl_field(field: FieldSpec) -> str:
    required = " NOT NULL" if not field["nullable"] else ""
    return f"{field['name']} {_ddl_type(field)}{required}"


def _ddl_table(spec: TableSpec) -> tuple[str, str, str]:
    if not spec.fields:
        raise ValueError(
            f"Iceberg table {spec.name!r} has no fields registered in tables.toml"
        )
    columns = ",\n            ".join(_ddl_field(field) for field in spec.fields)
    partition_by = ", ".join(spec.partition_by)
    native_properties: list[str] = []
    for name, value in spec.properties:
        if name == "vacuum_max_snapshot_age_seconds":
            native_properties.append(
                f"'history.expire.max-snapshot-age-ms'='{int(value) * 1000}'"
            )
        elif name == "write_compression":
            native_properties.append(f"'write.parquet.compression-codec'='{value}'")
        else:
            native_properties.append(f"'{name}'='{value}'")
    properties = ",\n            ".join(native_properties)
    return columns, partition_by, properties


def create_iceberg_table(
    spark: "SparkSession",
    table_name: str,
    spec_name: str,
) -> "DataFrame":
    """Create a registered Iceberg table from its TOML table spec.

    Args:
        spark: Active Spark session.
        table_name: Fully qualified Iceberg table name.
        spec_name: Logical table name in overture-core's Iceberg registry.

    Returns:
        Spark result for the CREATE TABLE statement.

    Raises:
        RuntimeError: If the namespace cannot be resolved.
        ValueError: If spec_name is not registered.
    """
    verify_namespace_exists(spark, table_name)
    spec = table_spec(spec_name)
    if not spec.fields:
        raise ValueError(
            f"Iceberg table {spec_name!r} has no fields registered in tables.toml"
        )
    columns, partition_by, properties = _ddl_table(spec)

    partition_clause = (
        f"\n        PARTITIONED BY ({partition_by})" if partition_by else ""
    )
    properties_clause = (
        f"\n        TBLPROPERTIES (\n            {properties}\n        )"
        if properties
        else ""
    )
    result = spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table_name} (\n"
        f"            {columns}\n"
        f"        ) USING iceberg"
        f"{partition_clause}"
        f"{properties_clause}"
    )
    result.collect()
    return result


def maintain_iceberg_table(
    spark: "SparkSession",
    table_name: str,
) -> None:
    """Run standard Spark Iceberg maintenance procedures for one table.

    Args:
        spark: Active Spark session with Iceberg catalog configured.
        table_name: Fully qualified Iceberg table name, such as
            ``catalog.database.table``.

    Raises:
        RuntimeError: If namespace resolution or a maintenance procedure fails.
        ValueError: If table_name is not catalog.database.table.
    """
    parts = table_name.split(".")
    if len(parts) != 3:
        raise ValueError("table_name must be fully qualified as catalog.database.table")
    catalog, database = parts[0], parts[1]
    database_table = f"{database}.{parts[2]}"
    verify_namespace_exists(spark, table_name)

    spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{database_table}')"
    ).collect()
    spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{database_table}')"
    ).collect()
    spark.sql(
        f"CALL {catalog}.system.rewrite_manifests(table => '{database_table}')"
    ).collect()

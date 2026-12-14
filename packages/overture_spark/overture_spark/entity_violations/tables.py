"""Spark Iceberg DDL for Violation Store tables."""

from typing import TYPE_CHECKING

from overture_core.entity_violations.contract import (
    FieldSpec,
    IcebergTableContract,
    get_entity_fast_forward_contract,
    get_feature_violations_contract,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def _verify_namespace_exists(spark: "SparkSession", table_name: str) -> None:
    """Verify that the catalog namespace exists before DDL or MERGE."""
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


def _ddl_type(field: FieldSpec) -> str:
    kind = field["type"]
    if kind == "string":
        return "STRING"
    if kind == "binary":
        return "BINARY"
    if kind == "integer":
        return "INT"
    nested = field.get("fields", ())
    return (
        "STRUCT<"
        + ", ".join(f"{child['name']}: {_ddl_type(child)}" for child in nested)
        + ">"
    )


def _ddl_table(contract: IcebergTableContract) -> tuple[str, str, str]:
    columns = ",\n            ".join(
        f"{field['name']} {_ddl_type(field)}" for field in contract["fields"]
    )
    partition_by = ", ".join(contract["partition_by"])
    properties = ",\n            ".join(
        f"'{name}'='{value}'" for name, value in contract["properties"]
    )
    return columns, partition_by, properties


def create_entity_violations_table(
    spark: "SparkSession", table_name: str
) -> "DataFrame":
    """Create the entity violations Iceberg table if it does not exist.

    Args:
        spark: Active Spark session.
        table_name: Fully qualified Iceberg table name.

    Returns:
        Spark result for the CREATE TABLE statement.

    Raises:
        RuntimeError: If the namespace cannot be resolved.
    """
    _verify_namespace_exists(spark, table_name)
    contract = get_feature_violations_contract()
    columns, partition_by, properties = _ddl_table(contract)

    result = spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            {columns}
        ) USING iceberg
        PARTITIONED BY ({partition_by})
        TBLPROPERTIES (
            {properties}
        )
    """
    )
    result.collect()
    return result


def create_entity_fast_forward_table(
    spark: "SparkSession", table_name: str
) -> "DataFrame":
    """Create the entity fast-forward Iceberg table if it does not exist.

    Args:
        spark: Active Spark session.
        table_name: Fully qualified Iceberg table name.

    Returns:
        Spark result for the CREATE TABLE statement.

    Raises:
        RuntimeError: If the namespace cannot be resolved.
    """
    _verify_namespace_exists(spark, table_name)
    contract = get_entity_fast_forward_contract()
    columns, partition_by, properties = _ddl_table(contract)

    result = spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            {columns}
        ) USING iceberg
        PARTITIONED BY ({partition_by})
        TBLPROPERTIES (
            {properties}
        )
    """
    )
    result.collect()
    return result

"""Overture Iceberg support.

This package re-exports the catalog configuration API. The durable-table
registry is the ``overture_core.iceberg.tables`` submodule; the developer
prefix helpers are re-exported here.
"""

from overture_core.iceberg.catalog import (
    ICEBERG_CATALOG,
    ICEBERG_CATALOG_SPEC,
    ICEBERG_SPARK_EXTENSIONS,
    S3TABLES_CATALOG_ALIAS,
    S3TABLES_CATALOG_SPEC,
    CatalogAlias,
    CatalogBinding,
    CatalogKind,
    CatalogSpec,
    MissingTags,
    Platform,
    get_current_snapshot_id,
    load_iceberg_table,
    render_catalog,
    resolve_tags,
)
from overture_core.iceberg.tables import (
    FieldSpec,
    FieldType,
    TableRef,
    TableSpec,
    USER_PREFIX_ENV,
    registered_table_names,
    table_ref,
    table_spec,
    user_prefix,
    user_table_ref,
)

__all__ = [
    "ICEBERG_CATALOG",
    "ICEBERG_CATALOG_SPEC",
    "ICEBERG_SPARK_EXTENSIONS",
    "S3TABLES_CATALOG_ALIAS",
    "S3TABLES_CATALOG_SPEC",
    "USER_PREFIX_ENV",
    "CatalogAlias",
    "CatalogBinding",
    "CatalogKind",
    "CatalogSpec",
    "TableRef",
    "TableSpec",
    "FieldSpec",
    "FieldType",
    "MissingTags",
    "Platform",
    "get_current_snapshot_id",
    "load_iceberg_table",
    "render_catalog",
    "resolve_tags",
    "registered_table_names",
    "table_ref",
    "table_spec",
    "user_prefix",
    "user_table_ref",
]

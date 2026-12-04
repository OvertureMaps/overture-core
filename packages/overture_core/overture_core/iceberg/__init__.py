"""Overture Iceberg support.

This package re-exports the catalog configuration API. The durable-table
registry is the ``overture_core.iceberg.tables`` submodule.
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

__all__ = [
    "ICEBERG_CATALOG",
    "ICEBERG_CATALOG_SPEC",
    "ICEBERG_SPARK_EXTENSIONS",
    "S3TABLES_CATALOG_ALIAS",
    "S3TABLES_CATALOG_SPEC",
    "CatalogAlias",
    "CatalogBinding",
    "CatalogKind",
    "CatalogSpec",
    "MissingTags",
    "Platform",
    "get_current_snapshot_id",
    "load_iceberg_table",
    "render_catalog",
    "resolve_tags",
]

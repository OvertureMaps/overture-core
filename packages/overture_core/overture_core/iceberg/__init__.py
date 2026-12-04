"""Overture Iceberg support.

This package re-exports the catalog configuration API. The table registry and
the OSM history tag helpers are submodules: ``overture_core.iceberg.tables`` and
``overture_core.iceberg.osm_history``.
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
    Platform,
    get_current_snapshot_id,
    load_iceberg_table,
    render_catalog,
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
    "Platform",
    "get_current_snapshot_id",
    "load_iceberg_table",
    "render_catalog",
]

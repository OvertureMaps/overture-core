"""Table-name resolution for the Violation Store."""

from overture_core.iceberg.tables import TableRef, table_ref


def entity_violations_table_ref(namespace: str = "") -> TableRef:
    """Resolve the entity violations table through the Iceberg registry.

    Args:
        namespace: Developer namespace. Empty resolves the production table.

    Returns:
        The resolved catalog, database, and table identifiers.

    Raises:
        ValueError: If namespace resolution rejects the namespace.
    """
    return table_ref("entity_violations", namespace)


def entity_fast_forward_table_ref(namespace: str = "") -> TableRef:
    """Resolve the entity fast-forward table through the Iceberg registry.

    Args:
        namespace: Developer namespace. Empty resolves the production table.

    Returns:
        The resolved catalog, database, and table identifiers.

    Raises:
        ValueError: If namespace resolution rejects the namespace.
    """
    return table_ref("entity_fast_forward", namespace)

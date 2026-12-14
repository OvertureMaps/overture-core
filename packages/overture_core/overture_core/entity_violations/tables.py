"""Table-name resolution for the Violation Store."""

from overture_core.iceberg.tables import TableRef, table_ref


def entity_violations_table_ref(namespace: str = "") -> TableRef:
    """Resolve the entity violations table through the Iceberg registry."""
    return table_ref("entity_violations", namespace)


def entity_fast_forward_table_ref(namespace: str = "") -> TableRef:
    """Resolve the entity fast-forward table through the Iceberg registry."""
    return table_ref("entity_fast_forward", namespace)

"""Engine-neutral Violation Store data contracts."""

from dataclasses import dataclass
from typing import Literal


ViolationStoreFieldKind = Literal["string", "binary", "integer", "struct"]


@dataclass(frozen=True)
class ViolationStoreField:
    """One field in a Violation Store row.

    Attributes:
        name: Field name.
        kind: Engine-neutral field type.
        nullable: Whether the field accepts null values.
        fields: Nested fields for struct types.
    """

    name: str
    kind: ViolationStoreFieldKind
    nullable: bool
    fields: tuple["ViolationStoreField", ...] = ()


@dataclass(frozen=True)
class ViolationCounterpart:
    """Counterpart identity included with a violation row.

    Attributes:
        dataset: Counterpart dataset name.
        id: Counterpart entity identifier.
        version: Counterpart entity version.
    """

    dataset: str | None = None
    id: str | None = None
    version: str | None = None


@dataclass(frozen=True)
class FeatureViolation:
    """One row in the entity violations Violation Store table.

    Attributes:
        dataset: Source dataset name.
        violation_name: Rule that produced the violation.
        id: Violating entity identifier.
        version: Violating entity version.
        severity: Violation severity.
        geometry: Entity geometry in WKB form.
        context: Engine-rendered violation context.
        counterpart: Optional counterpart identity.
    """

    dataset: str
    violation_name: str
    id: str
    version: str | None
    severity: int
    geometry: bytes
    context: str | None
    counterpart: ViolationCounterpart | None = None


COUNTERPART_FIELDS = (
    ViolationStoreField("dataset", "string", True),
    ViolationStoreField("id", "string", True),
    ViolationStoreField("version", "string", True),
)

FEATURE_VIOLATIONS_FIELDS = (
    ViolationStoreField("dataset", "string", False),
    ViolationStoreField("violation_name", "string", False),
    ViolationStoreField("id", "string", False),
    ViolationStoreField("version", "string", True),
    ViolationStoreField("severity", "integer", False),
    ViolationStoreField("geometry", "binary", False),
    ViolationStoreField("context", "string", True),
    ViolationStoreField("counterpart", "struct", True, COUNTERPART_FIELDS),
)

ENTITY_FAST_FORWARD_FIELDS = (
    ViolationStoreField("dataset", "string", True),
    ViolationStoreField("violation_name", "string", True),
    ViolationStoreField("id", "string", True),
    ViolationStoreField("version", "string", True),
    ViolationStoreField("status", "string", True),
    ViolationStoreField("created_by", "string", True),
    ViolationStoreField("created_date", "string", True),
)


def get_feature_violations_contract() -> tuple[ViolationStoreField, ...]:
    """Return the engine-neutral contract for entity violation rows.

    Returns:
        Field definitions and nullability for entity violation rows.
    """
    return FEATURE_VIOLATIONS_FIELDS


def get_entity_fast_forward_contract() -> tuple[ViolationStoreField, ...]:
    """Return the engine-neutral contract for entity fast-forward rows.

    Returns:
        Field definitions and nullability for entity fast-forward rows.
    """
    return ENTITY_FAST_FORWARD_FIELDS

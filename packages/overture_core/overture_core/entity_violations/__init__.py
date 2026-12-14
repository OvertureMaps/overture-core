"""Engine-neutral Violation Store contracts."""

from overture_core.entity_violations.contract import (
    COUNTERPART_FIELDS,
    ENTITY_FAST_FORWARD_FIELDS,
    FEATURE_VIOLATIONS_FIELDS,
    FeatureViolation,
    ViolationCounterpart,
    ViolationStoreField,
    ViolationStoreFieldKind,
    get_entity_fast_forward_contract,
    get_feature_violations_contract,
)
from overture_core.entity_violations.merge import parse_csv_list
from overture_core.entity_violations.row_check import (
    FIRST_SOURCE_RECORD_ID_CONTEXT,
    RowCheck,
    ViolatingEntityIdentifier,
    identify_by_first_source,
    invalid_geometry_check,
)
from overture_core.entity_violations.tables import (
    entity_fast_forward_table_ref,
    entity_violations_table_ref,
)

__all__ = [
    "COUNTERPART_FIELDS",
    "ENTITY_FAST_FORWARD_FIELDS",
    "FEATURE_VIOLATIONS_FIELDS",
    "FIRST_SOURCE_RECORD_ID_CONTEXT",
    "FeatureViolation",
    "RowCheck",
    "ViolationCounterpart",
    "ViolationStoreField",
    "ViolationStoreFieldKind",
    "ViolatingEntityIdentifier",
    "get_entity_fast_forward_contract",
    "get_feature_violations_contract",
    "identify_by_first_source",
    "invalid_geometry_check",
    "parse_csv_list",
    "entity_fast_forward_table_ref",
    "entity_violations_table_ref",
]

"""Engine-neutral contracts for named, row-level validation checks."""

import re
from dataclasses import dataclass, fields

FIRST_SOURCE_RECORD_ID_CONTEXT = "map('record_id', sources[0].record_id)"

_VIOLATION_NAME = re.compile(r"[a-z][a-z0-9_]*")


def _require_violation_name(name: str) -> None:
    if not isinstance(name, str) or not _VIOLATION_NAME.fullmatch(name):
        raise ValueError(
            f"violation name {name!r} must match {_VIOLATION_NAME.pattern}"
        )


def _require_sql_expressions(owner: object, *field_names: str) -> None:
    for field_name in field_names:
        value = getattr(owner, field_name)
        if not isinstance(value, str) or not value.strip() or ";" in value:
            raise ValueError(
                f"{type(owner).__name__}.{field_name} must be a non-empty SQL"
                f" expression without ';', got {value!r}"
            )


@dataclass(frozen=True)
class RowCheck:
    """A named SQL boolean: rows where fails_when is true fail the check.

    Attributes:
        name: Lowercase path-safe violation name.
        fails_when: SQL expression that identifies failing rows.
        severity: Violation severity.
        context: SQL expression producing a string map of context.
    """

    name: str
    fails_when: str
    severity: int = 1
    context: str = "CAST(NULL AS map<string,string>)"

    def __post_init__(self) -> None:
        _require_violation_name(self.name)
        _require_sql_expressions(self, "fails_when", "context")

    @classmethod
    def fails_unless(
        cls,
        name: str,
        passes_when: str,
        *,
        severity: int = 1,
        context: str = "CAST(NULL AS map<string,string>)",
    ) -> "RowCheck":
        """Create a check that fails when passes_when is false or NULL.

        Args:
            name: Lowercase path-safe violation name.
            passes_when: SQL expression that identifies passing rows.
            severity: Violation severity.
            context: SQL expression producing a string map of context.

        Returns:
            A row check with a complementing fail expression.
        """
        if (
            not isinstance(passes_when, str)
            or not passes_when.strip()
            or ";" in passes_when
        ):
            raise ValueError(
                "passes_when must be a non-empty SQL expression without ';'"
            )
        return cls(
            name,
            f"NOT COALESCE({passes_when}, false)",
            severity=severity,
            context=context,
        )


@dataclass(frozen=True)
class ViolatingEntityIdentifier:
    """SQL expressions locating the entity a failing row belongs to.

    Attributes:
        dataset: SQL expression yielding the source dataset.
        id: SQL expression yielding the entity identifier.
        version: SQL expression yielding the entity version.
        geometry: SQL expression yielding geometry in WKB form.
    """

    dataset: str
    id: str
    version: str
    geometry: str = "geometry"

    def __post_init__(self) -> None:
        _require_sql_expressions(self, *(f.name for f in fields(self)))


def identify_by_first_source(
    geometry: str = "geometry",
) -> ViolatingEntityIdentifier:
    """Identify an entity by its id and first source.

    Args:
        geometry: SQL expression yielding geometry in WKB form.

    Returns:
        SQL expressions identifying each violating entity.
    """
    return ViolatingEntityIdentifier(
        dataset="sources[0].dataset",
        id="id",
        version="sources[0].update_time",
        geometry=geometry,
    )

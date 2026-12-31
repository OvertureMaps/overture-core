"""Parameter specs and the job contract that validates and exports them.

Plain Python with no Spark import, so tools can read a job's contract without
a JVM. See ``overture_spark.contract`` for an overview.
"""

from __future__ import annotations

import copy
import json
import math
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Final, Literal, TypeGuard

ParamRole = Literal["config", "input", "output"]
"""What a parameter means to a run.

``config`` values determine results and are recorded; ``input`` values name
data the job reads and can be bound to fixtures; ``output`` values name where
the job writes and can be redirected.
"""

ParamType = Literal["string", "integer", "number", "boolean", "array", "object", "uri"]
"""Value type of a parameter, after validation.

``uri`` is a string that has a scheme (``s3://``, ``file:``) or is an
absolute path. A ``string`` also accepts what Airflow's native rendering
(``render_template_as_native_obj``) makes of number text: a number becomes
``str(value)`` and a list or tuple of numbers, such as a bbox, is joined
with commas, as ``SparkSedonaJob.get_test_area_param`` does.
"""

CONTRACT_VERSION: Final = 1
"""Version of the exported contract format (``contract_version`` in
``JobContract.to_dict`` and ``x-overture-contract-version`` in
``JobContract.json_schema``)."""

ROLES: Final[tuple[ParamRole, ...]] = ("config", "input", "output")
"""Every ``ParamRole``, in declaration order."""

TYPES: Final[tuple[ParamType, ...]] = (
    "string",
    "integer",
    "number",
    "boolean",
    "array",
    "object",
    "uri",
)
"""Every ``ParamType``, in declaration order."""

_UNSET_TEXT = {"", "none", "null"}
_INTEGER_TEXT = re.compile(r"[+-]?\d+")
_NUMBER_TEXT = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")
_URI_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")
_SECRET_MASK = "***"
_MAX_SHOWN_VALUE = 80
_JSON_SCHEMA_TYPES: Mapping[ParamType, str] = {
    "string": "string",
    "integer": "integer",
    "number": "number",
    "boolean": "boolean",
    "array": "array",
    "object": "object",
    "uri": "string",
}


def is_unset(value: object) -> bool:
    """Whether a parameter value means "not provided".

    True for None and for text that is empty, "none" or "null" after
    stripping, in any case. DAGs send "none" to mean "use the default", and
    Airflow renders a null param as the text "None".
    """
    return value is None or (
        isinstance(value, str) and value.strip().lower() in _UNSET_TEXT
    )


def _is_role(value: object) -> TypeGuard[ParamRole]:
    return value in ROLES


def _is_type(value: object) -> TypeGuard[ParamType]:
    return value in TYPES


class _TypeMismatch(ValueError):
    """A value does not match a parameter's declared type."""


def _is_number(value: object) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _coerce(value: object, value_type: ParamType) -> object:
    """Return ``value`` as ``value_type``, accepting its string encoding.

    Raises:
        _TypeMismatch: If the value is not of the type or its string encoding.
    """
    text = value.strip() if isinstance(value, str) else None
    if value_type == "string":
        if isinstance(value, str):
            return value
        # Undo Airflow's native rendering, which literal_evals number text.
        if _is_number(value):
            return str(value)
        if isinstance(value, (list, tuple)) and value and all(map(_is_number, value)):
            return ",".join(str(v) for v in value)
    elif value_type == "uri":
        if text and (text.startswith("/") or _URI_SCHEME.match(text)):
            return value
        raise _TypeMismatch("expected a URI with a scheme or an absolute path")
    elif value_type == "boolean":
        if isinstance(value, bool):
            return value
        if text is not None and text.lower() in ("true", "false"):
            return text.lower() == "true"
    elif value_type == "integer":
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if text is not None and _INTEGER_TEXT.fullmatch(text):
            return int(text)
    elif value_type == "number":
        number: int | float | None = None
        if _is_number(value):
            number = value
        elif text is not None and _NUMBER_TEXT.fullmatch(text):
            number = int(text) if _INTEGER_TEXT.fullmatch(text) else float(text)
        if number is not None:
            if math.isfinite(number):
                return number
            raise _TypeMismatch("expected a finite number")
    elif value_type == "array":
        if isinstance(value, (list, tuple)):
            return list(value)
        if text is not None and isinstance(parsed := _parse_json(text), list):
            return parsed
    else:  # object
        if isinstance(value, dict):
            return value
        if text is not None and isinstance(parsed := _parse_json(text), dict):
            return parsed
    raise _TypeMismatch(f"expected {_article(value_type)} {value_type}")


def _parse_json(text: str) -> object:
    try:
        return json.loads(text)
    except ValueError:
        return None


def _article(word: str) -> str:
    return "an" if word[0] in "aeiou" else "a"


def _describe_value(value: object, secret: bool) -> str:
    if secret:
        return f"a {type(value).__name__} value (secret, not shown)"
    shown = repr(value)
    if len(shown) > _MAX_SHOWN_VALUE:
        shown = shown[: _MAX_SHOWN_VALUE - 3] + "..."
    return shown


@dataclass(frozen=True)
class ParamSpec:
    """Declaration of one job parameter.

    Build specs with ``config_param``, ``input_param`` and ``output_param``
    rather than directly.

    Attributes:
        name: Parameter key, as passed to ``SparkSedonaJob.run``.
        role: ``config``, ``input`` or ``output``.
        type: Value type after validation.
        required: Whether a run must set the parameter. A parameter with a
            default is never required.
        default: Value used when the parameter is unset; None for no default.
        description: Human-readable meaning of the parameter.
        secret: Whether the value is sensitive. Secret defaults are never
            exported, and secret values are masked in logs and errors.
        kind: Free-form kind of data for inputs and outputs, such as
            ``parquet``, ``bundle`` or ``table``; None for config.
    """

    name: str
    role: ParamRole
    type: ParamType = "string"
    required: bool = True
    default: object = None
    description: str = ""
    secret: bool = False
    kind: str | None = None

    def __post_init__(self) -> None:
        """Check the declaration and normalize the default to its type.

        Raises:
            ValueError: If the name, role, type, kind or default is invalid,
                or a parameter is both required and has a default.
        """
        name: object = self.name
        if not isinstance(name, str) or not name or name != name.strip():
            raise ValueError(
                "Parameter name must be non-empty text without surrounding "
                f"whitespace, got {name!r}"
            )
        if not _is_role(self.role):
            raise ValueError(
                f"Parameter '{name}': role must be one of {', '.join(ROLES)}, "
                f"got {self.role!r}"
            )
        if not _is_type(self.type):
            raise ValueError(
                f"Parameter '{name}': type must be one of {', '.join(TYPES)}, "
                f"got {self.type!r}"
            )
        if self.kind is not None:
            if self.role == "config":
                raise ValueError(
                    f"Parameter '{name}': kind applies only to inputs and outputs"
                )
            if not self.kind.strip():
                raise ValueError(f"Parameter '{name}': kind must not be empty")
        if self.default is None:
            return
        if self.required:
            raise ValueError(
                f"Parameter '{name}' cannot be required and have a default"
            )
        try:
            default = _coerce(self.default, self.type)
            json.dumps(default, allow_nan=False)
        except (ValueError, TypeError) as exc:
            raise ValueError(
                f"Parameter '{name}': default "
                f"{_describe_value(self.default, self.secret)} is invalid: {exc}"
            ) from None
        object.__setattr__(self, "default", default)

    def __repr__(self) -> str:
        """Return a constructor-style representation, masking a secret default."""
        default = _SECRET_MASK if self.secret and self.has_default else self.default
        return (
            f"ParamSpec(name={self.name!r}, role={self.role!r}, "
            f"type={self.type!r}, required={self.required!r}, "
            f"default={default!r}, description={self.description!r}, "
            f"secret={self.secret!r}, kind={self.kind!r})"
        )

    @property
    def has_default(self) -> bool:
        """Whether the parameter has a default value."""
        return self.default is not None

    def to_dict(self) -> dict[str, object]:
        """Return the spec as JSON-serializable plain data.

        ``kind`` is included only when set, and ``default`` only when set and
        the parameter is not secret.
        """
        data: dict[str, object] = {
            "name": self.name,
            "role": self.role,
            "type": self.type,
            "required": self.required,
            "description": self.description,
            "secret": self.secret,
        }
        if self.kind is not None:
            data["kind"] = self.kind
        if self.has_default and not self.secret:
            data["default"] = copy.deepcopy(self.default)
        return data

    def json_schema(self) -> dict[str, object]:
        """Return the JSON Schema (2020-12) of the parameter's validated value.

        An optional parameter without a default also allows ``null``, its
        validated value when unset. Role, kind and secrecy are carried in
        ``x-overture-role``, ``x-overture-kind`` and ``x-overture-secret``; a
        secret is also ``writeOnly`` and its default is omitted.
        """
        json_type = _JSON_SCHEMA_TYPES[self.type]
        schema: dict[str, object] = {
            "type": json_type
            if self.required or self.has_default
            else [json_type, "null"]
        }
        if self.type == "uri":
            schema["format"] = "uri-reference"
        if self.description:
            schema["description"] = self.description
        if self.has_default and not self.secret:
            schema["default"] = copy.deepcopy(self.default)
        if self.secret:
            schema["writeOnly"] = True
        schema["x-overture-role"] = self.role
        if self.kind is not None:
            schema["x-overture-kind"] = self.kind
        if self.secret:
            schema["x-overture-secret"] = True
        return schema


def _spec(
    name: str,
    role: ParamRole,
    type: ParamType,
    required: bool | None,
    default: object,
    description: str,
    secret: bool,
    kind: str | None,
) -> ParamSpec:
    return ParamSpec(
        name=name,
        role=role,
        type=type,
        required=default is None if required is None else required,
        default=default,
        description=description,
        secret=secret,
        kind=kind,
    )


def config_param(
    name: str,
    type: ParamType = "string",
    *,
    required: bool | None = None,
    default: object = None,
    description: str = "",
    secret: bool = False,
) -> ParamSpec:
    """Declare a configuration parameter, a value that determines results.

    Args:
        name: Parameter key.
        type: Value type after validation.
        required: Whether a run must set it; by default, required unless it
            has a default.
        default: Value used when unset; None for no default.
        description: Human-readable meaning.
        secret: Mask the value in logs and errors and never export its default.

    Returns:
        The parameter spec.

    Raises:
        ValueError: If the declaration is invalid; see ``ParamSpec``.
    """
    return _spec(name, "config", type, required, default, description, secret, None)


def input_param(
    name: str,
    type: ParamType = "uri",
    *,
    kind: str | None = None,
    required: bool | None = None,
    default: object = None,
    description: str = "",
    secret: bool = False,
) -> ParamSpec:
    """Declare an input parameter, naming data the job reads.

    Args:
        name: Parameter key.
        type: Value type after validation.
        kind: Free-form kind of data, such as ``parquet`` or ``bundle``.
        required: Whether a run must set it; by default, required unless it
            has a default.
        default: Value used when unset; None for no default.
        description: Human-readable meaning.
        secret: Mask the value in logs and errors and never export its default.

    Returns:
        The parameter spec.

    Raises:
        ValueError: If the declaration is invalid; see ``ParamSpec``.
    """
    return _spec(name, "input", type, required, default, description, secret, kind)


def output_param(
    name: str,
    type: ParamType = "uri",
    *,
    kind: str | None = None,
    required: bool | None = None,
    default: object = None,
    description: str = "",
    secret: bool = False,
) -> ParamSpec:
    """Declare an output parameter, naming where the job writes.

    Args:
        name: Parameter key.
        type: Value type after validation.
        kind: Free-form kind of data, such as ``parquet`` or ``table``.
        required: Whether a run must set it; by default, required unless it
            has a default.
        default: Value used when unset; None for no default.
        description: Human-readable meaning.
        secret: Mask the value in logs and errors and never export its default.

    Returns:
        The parameter spec.

    Raises:
        ValueError: If the declaration is invalid; see ``ParamSpec``.
    """
    return _spec(name, "output", type, required, default, description, secret, kind)


class ContractValidationError(ValueError):
    """Job parameters do not match the job's contract.

    The message lists every problem, one per line.

    Attributes:
        problems: One message per problem, each starting with the parameter name.
    """

    def __init__(self, problems: list[str]) -> None:
        count = len(problems)
        noun = "problem" if count == 1 else "problems"
        lines = [f"Job parameters do not match the contract ({count} {noun}):"]
        lines.extend(f"  - {problem}" for problem in problems)
        super().__init__("\n".join(lines))
        self.problems: tuple[str, ...] = tuple(problems)


class JobContract:
    """Ordered, uniquely named parameter specs that a job accepts.

    Set it as ``CONTRACT`` on a ``SparkSedonaJob`` subclass to validate
    parameters before the job runs.

    Args:
        *params: Parameter specs, in display order.
        allow_unknown: Pass parameters the contract does not declare through
            unchanged instead of rejecting them. Meant for migrating a job
            whose parameters are not all declared yet.

    Raises:
        TypeError: If an argument is not a ``ParamSpec``.
        ValueError: If two specs share a name.
    """

    __slots__ = ("_params", "_by_name", "_allow_unknown")

    def __init__(self, *params: ParamSpec, allow_unknown: bool = False) -> None:
        by_name: dict[str, ParamSpec] = {}
        for spec in params:
            if not isinstance(spec, ParamSpec):
                raise TypeError(f"Expected a ParamSpec, got {spec!r}")
            if spec.name in by_name:
                raise ValueError(f"Parameter '{spec.name}' is declared twice")
            by_name[spec.name] = spec
        self._params = tuple(params)
        self._by_name = by_name
        self._allow_unknown = allow_unknown

    @property
    def params(self) -> tuple[ParamSpec, ...]:
        """All parameter specs, in declaration order."""
        return self._params

    @property
    def allow_unknown(self) -> bool:
        """Whether undeclared parameters are passed through instead of rejected."""
        return self._allow_unknown

    @property
    def names(self) -> tuple[str, ...]:
        """Parameter names, in declaration order."""
        return tuple(self._by_name)

    def by_role(self, role: ParamRole) -> tuple[ParamSpec, ...]:
        """Return the specs with the given role, in declaration order.

        Raises:
            ValueError: If ``role`` is not a known role.
        """
        if not _is_role(role):
            raise ValueError(f"Role must be one of {', '.join(ROLES)}, got {role!r}")
        return tuple(spec for spec in self._params if spec.role == role)

    def __getitem__(self, name: str) -> ParamSpec:
        """Return the spec named ``name``.

        Raises:
            KeyError: If the contract does not declare ``name``.
        """
        return self._by_name[name]

    def __contains__(self, name: object) -> bool:
        """Whether the contract declares a parameter named ``name``."""
        return name in self._by_name

    def __iter__(self) -> Iterator[ParamSpec]:
        """Iterate over the specs in declaration order."""
        return iter(self._params)

    def __len__(self) -> int:
        """Return the number of declared parameters."""
        return len(self._params)

    def __eq__(self, other: object) -> bool:
        """Whether ``other`` is a contract with the same specs and settings."""
        if not isinstance(other, JobContract):
            return NotImplemented
        return (self._params, self._allow_unknown) == (
            other._params,
            other._allow_unknown,
        )

    def __repr__(self) -> str:
        """Return a constructor-style representation."""
        args = [repr(spec) for spec in self._params]
        if self._allow_unknown:
            args.append("allow_unknown=True")
        return f"JobContract({', '.join(args)})"

    def validate(self, params: Mapping[str, object] | None) -> dict[str, object]:
        """Check parameters against the contract and return them normalized.

        A value that ``is_unset`` counts as not provided. Every declared
        parameter appears in the result: its value converted to the declared
        type, a copy of its default, or None for an unset optional parameter.
        Values may also be given as the text Airflow renders, for example
        ``"true"`` for a boolean, ``"5"`` for an integer or JSON text for an
        array or object. Undeclared parameters are rejected unless
        ``allow_unknown`` is set, in which case they pass through unchanged.

        Args:
            params: Parameters as passed to the job.

        Returns:
            A new dict of validated parameters, declared ones first in
            declaration order.

        Raises:
            ContractValidationError: Listing every missing, mistyped and
                unknown parameter, or saying ``params`` is not a mapping.
        """
        given: object = {} if params is None else params
        if not isinstance(given, Mapping):
            raise ContractValidationError(
                [f"parameters must be an object, got {type(given).__name__}"]
            )
        problems: list[str] = []
        result: dict[str, object] = {}
        for spec in self._params:
            value = given.get(spec.name)
            if is_unset(value):
                if spec.has_default:
                    result[spec.name] = copy.deepcopy(spec.default)
                elif spec.required:
                    problems.append(
                        f"{spec.name}: missing required {spec.role} parameter"
                    )
                else:
                    result[spec.name] = None
                continue
            try:
                result[spec.name] = _coerce(value, spec.type)
            except _TypeMismatch as exc:
                problems.append(
                    f"{spec.name}: {exc}, got {_describe_value(value, spec.secret)}"
                )
        for name, value in given.items():
            if name in self._by_name:
                continue
            if self._allow_unknown:
                result[name] = value
            else:
                problems.append(
                    f"{name}: unknown parameter; declare it in the contract "
                    "or set allow_unknown=True"
                )
        if problems:
            raise ContractValidationError(problems)
        return result

    def redact(self, params: Mapping[str, object]) -> dict[str, object]:
        """Return a copy of ``params`` with set secret values masked as ``***``."""
        return {
            name: _SECRET_MASK
            if name in self._by_name
            and self._by_name[name].secret
            and not is_unset(value)
            else value
            for name, value in params.items()
        }

    def to_dict(self) -> dict[str, object]:
        """Return the contract as JSON-serializable plain data.

        Secret defaults are omitted; see ``ParamSpec.to_dict``.
        """
        return {
            "contract_version": CONTRACT_VERSION,
            "allow_unknown": self._allow_unknown,
            "params": [spec.to_dict() for spec in self._params],
        }

    def json_schema(self, title: str | None = None) -> dict[str, object]:
        """Return a JSON Schema (2020-12) for validated parameters.

        The schema describes values after validation, so a boolean is
        ``true``, not the text ``"true"`` that ``validate`` also accepts, and
        an unset optional parameter without a default is ``null``. Roles and
        the contract version are carried in ``x-overture-*`` annotations;
        secret defaults are omitted.

        Args:
            title: Schema title, such as the job's ``module:Class``.

        Returns:
            The schema as JSON-serializable plain data.
        """
        schema: dict[str, object] = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
        }
        if title:
            schema["title"] = title
        schema["type"] = "object"
        schema["x-overture-contract-version"] = CONTRACT_VERSION
        schema["properties"] = {spec.name: spec.json_schema() for spec in self._params}
        schema["required"] = [spec.name for spec in self._params if spec.required]
        schema["additionalProperties"] = self._allow_unknown
        return schema

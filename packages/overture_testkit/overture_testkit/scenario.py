"""Scenario files: loading, strict validation and parameter bindings.

A scenario is a ``*.litmus.yaml`` file that names one or more stages, each a
job class run with ``run(params)``, plus the outputs to compare with goldens.
Parameter values are literals or bindings:

- ``fixture:<path>`` is a committed fixture, relative to the scenario's
  directory, staged for the run.
- ``output:<name>`` is a fresh, run-scoped location for the job to write, and
  ``output:<name>/<sub/path>`` a path inside it, so a job can get both a
  bundle's root and its ``data/`` directory.
- ``stage:<id>.<param>`` reuses an earlier stage's resolved parameter.

Validation rejects unknown keys, duplicate keys, bindings that point nowhere,
values that are not JSON-like, and literal remote URIs, with errors that name
the file and field.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Literal, TypeGuard

import yaml
from yaml.constructor import ConstructorError
from yaml.resolver import BaseResolver

from overture_testkit.errors import ScenarioError

SCENARIO_SUFFIX = ".litmus.yaml"
"""File-name suffix of scenario files."""

SCHEMA_VERSION = 1
"""The scenario schema version this package reads."""

StorageMode = Literal["local", "s3"]
"""Where fixtures and outputs live during a run."""

STORAGE_MODES: tuple[StorageMode, ...] = ("local", "s3")

READ_FORMATS = ("parquet", "json", "csv", "orc")
"""Formats an expected output can be read with."""

DEFAULT_FLOAT_PRECISION = 6
DEFAULT_WKT_PRECISION = 7

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_SEGMENT = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._=-]*$")
_PARAM_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]*$")
_JOB = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*$"
)
_REMOTE_URI = re.compile(
    r"^(s3|s3a|s3n|gs|gcs|abfs|abfss|wasb|wasbs|adl|hdfs|dbfs|http|https|ftp)://",
    re.IGNORECASE,
)


def is_storage_mode(value: object) -> TypeGuard[StorageMode]:
    """Whether *value* names a storage mode."""
    return value in STORAGE_MODES


@dataclass(frozen=True)
class FixtureBinding:
    """A ``fixture:`` binding.

    Attributes:
        path: POSIX path relative to the scenario directory.
    """

    path: str


@dataclass(frozen=True)
class OutputBinding:
    """An ``output:`` binding.

    Attributes:
        name: Output name; its run-scoped location is shared by every binding
            with the same name.
        subpath: POSIX path inside the output's location, or ``""`` for the
            location itself.
    """

    name: str
    subpath: str = ""

    @property
    def ref(self) -> str:
        """``name``, or ``name/subpath``; unique within the scenario."""
        return f"{self.name}/{self.subpath}" if self.subpath else self.name


def split_output_ref(ref: str) -> tuple[str, str]:
    """Split and validate an output reference, ``name`` or ``name/sub/path``.

    Args:
        ref: The reference, without the ``output:`` prefix.

    Returns:
        The output name and the sub-path, which is ``""`` when there is none.

    Raises:
        ValueError: If the name is invalid, or the sub-path is absolute or has
            an empty, ``.`` or ``..`` segment or other characters than letters,
            digits, ``.``, ``_``, ``=`` and ``-``.
    """
    if ref.startswith("/"):
        raise ValueError(f"output reference {ref!r} must not be an absolute path")
    name, slash, subpath = ref.partition("/")
    if not _IDENTIFIER.match(name):
        raise ValueError(f"invalid output name {name!r}")
    if not slash:
        return name, ""
    for segment in subpath.split("/"):
        if not segment:
            raise ValueError(f"output sub-path {subpath!r} has an empty segment")
        if segment in (".", ".."):
            raise ValueError(
                f"output sub-path {subpath!r} must not contain '.' or '..' segments"
            )
        if not _SEGMENT.match(segment):
            raise ValueError(
                f"output sub-path segment {segment!r} must start with a letter, "
                "digit or '_' and contain only letters, digits, '.', '_', '=' and '-'"
            )
    return name, subpath


@dataclass(frozen=True)
class StageBinding:
    """A ``stage:`` binding to an earlier stage's resolved parameter.

    Attributes:
        stage: The earlier stage's id.
        param: The parameter of that stage to reuse.
    """

    stage: str
    param: str


Binding = FixtureBinding | OutputBinding | StageBinding


@dataclass(frozen=True)
class Stage:
    """One job run within a scenario.

    Attributes:
        id: Stage id, unique within the scenario.
        job: The job class as ``module.path:ClassName``.
        params: Parameters; values are literals, bindings, or lists and
            mappings of them.
    """

    id: str
    job: str
    params: dict[str, object]

    @property
    def module(self) -> str:
        """The module part of ``job``."""
        return self.job.split(":", 1)[0]

    @property
    def class_name(self) -> str:
        """The class part of ``job``."""
        return self.job.split(":", 1)[1]


@dataclass(frozen=True)
class Expectation:
    """How to read, normalize and compare one output with its goldens.

    Attributes:
        output: The output, ``name`` or ``name/sub/path``; any path inside a
            bound output's location, whether or not a parameter binds it.
        key: Columns that identify a row; enables keyed diffs.
        ignore: Columns dropped before comparison.
        mask: Columns whose non-null values are replaced with ``<masked>``.
        float_precision: Decimal places floats are rounded to.
        geometry: Columns normalized to WKT, in addition to Sedona geometry
            columns and a binary ``geometry`` column, which are detected.
        wkt_precision: Decimal places of WKT coordinates.
        sort_arrays: ``True`` to sort every array, or the columns whose arrays
            are sorted.
        format: Spark data source used to read the output.
        options: Spark reader options.
        max_rows: Row cap for this output; the runner's default when unset.
    """

    output: str
    key: tuple[str, ...] = ()
    ignore: tuple[str, ...] = ()
    mask: tuple[str, ...] = ()
    float_precision: int = DEFAULT_FLOAT_PRECISION
    geometry: tuple[str, ...] = ()
    wkt_precision: int = DEFAULT_WKT_PRECISION
    sort_arrays: bool | tuple[str, ...] = False
    format: str = "parquet"
    options: dict[str, str] = field(default_factory=dict)
    max_rows: int | None = None


@dataclass(frozen=True)
class Scenario:
    """A validated scenario.

    Attributes:
        path: The scenario file.
        name: Scenario name.
        stages: Stages, in run order.
        expect: Expectations by output name.
        storage: Storage mode the scenario asks for.
        description: Free-text description.
        goldens: Goldens directory, relative to the scenario directory.
    """

    path: Path
    name: str
    stages: tuple[Stage, ...]
    expect: dict[str, Expectation]
    storage: StorageMode = "local"
    description: str = ""
    goldens: str = "goldens"

    @property
    def directory(self) -> Path:
        """The directory holding the scenario file."""
        return self.path.parent

    @property
    def goldens_dir(self) -> Path:
        """Absolute goldens directory."""
        return self.directory / self.goldens

    @property
    def outputs(self) -> list[str]:
        """Output references (``name`` or ``name/sub/path``), in binding order."""
        return [b.ref for b in self.bindings() if isinstance(b, OutputBinding)]

    @property
    def fixtures(self) -> list[str]:
        """Fixture paths, in the order the stages bind them, without repeats."""
        seen: dict[str, None] = {}
        for binding in self.bindings():
            if isinstance(binding, FixtureBinding):
                seen.setdefault(binding.path, None)
        return list(seen)

    def bindings(self) -> list[Binding]:
        """Every binding in the scenario, in stage and parameter order."""
        found: list[Binding] = []
        for stage in self.stages:
            for value in stage.params.values():
                found.extend(_iter_bindings(value))
        return found


def _iter_bindings(value: object) -> list[Binding]:
    if isinstance(value, (FixtureBinding, OutputBinding, StageBinding)):
        return [value]
    if isinstance(value, list):
        return [b for item in value for b in _iter_bindings(item)]
    if isinstance(value, dict):
        return [b for item in value.values() for b in _iter_bindings(item)]
    return []


class _StrictLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate mapping keys."""


def _construct_mapping(
    loader: _StrictLoader, node: yaml.MappingNode
) -> dict[object, object]:
    loader.flatten_mapping(node)
    mapping: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=True)
        if key in mapping:
            raise ConstructorError(
                "while constructing a mapping",
                node.start_mark,
                f"found duplicate key {key!r}",
                key_node.start_mark,
            )
        mapping[key] = loader.construct_object(value_node, deep=True)
    return mapping


_StrictLoader.add_constructor(BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping)


def is_scenario_file(path: Path) -> bool:
    """Whether *path* is named like a scenario file."""
    return path.name.endswith(SCENARIO_SUFFIX) and len(path.name) > len(SCENARIO_SUFFIX)


def find_scenarios(paths: list[Path]) -> list[Path]:
    """Expand files and directories into sorted scenario files.

    Directories are searched recursively, skipping hidden directories.

    Args:
        paths: Scenario files or directories.

    Returns:
        Scenario files, without repeats, in the order given; files found in a
        directory are sorted.

    Raises:
        ScenarioError: If a path does not exist or a file is not a scenario.
    """
    found: dict[Path, None] = {}
    for path in paths:
        if path.is_dir():
            for candidate in sorted(path.rglob(f"*{SCENARIO_SUFFIX}")):
                relative = candidate.relative_to(path).parts[:-1]
                if not any(part.startswith(".") for part in relative):
                    found.setdefault(candidate.resolve(), None)
        elif path.is_file():
            if not is_scenario_file(path):
                raise ScenarioError(
                    path, "", f"scenario files must end with {SCENARIO_SUFFIX}"
                )
            found.setdefault(path.resolve(), None)
        else:
            raise ScenarioError(path, "", "no such file or directory")
    return list(found)


def load_scenario(path: Path | str) -> Scenario:
    """Load and validate a scenario file.

    Args:
        path: The ``*.litmus.yaml`` file.

    Returns:
        The validated scenario.

    Raises:
        ScenarioError: If the file cannot be read or is invalid.
    """
    path = Path(path).resolve()
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ScenarioError(path, "", f"cannot read file: {exc}") from exc
    try:
        document = yaml.load(text, Loader=_StrictLoader)
    except yaml.YAMLError as exc:
        raise ScenarioError(path, "", f"invalid YAML: {exc}") from exc
    return parse_scenario(document, path)


def parse_scenario(document: object, path: Path) -> Scenario:
    """Validate a parsed scenario document.

    Args:
        document: The YAML document, as loaded.
        path: The scenario file, for error messages and relative paths.

    Returns:
        The validated scenario.

    Raises:
        ScenarioError: If the document is invalid.
    """
    parser = _Parser(path)
    return parser.scenario(document)


class _Parser:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.directory = path.parent

    def error(self, field_path: str, detail: str) -> ScenarioError:
        return ScenarioError(self.path, field_path, detail)

    def mapping(
        self,
        value: object,
        field_path: str,
        required: set[str],
        optional: set[str],
    ) -> dict[str, object]:
        if not isinstance(value, dict):
            raise self.error(field_path, f"must be a mapping, got {_kind(value)}")
        mapping: dict[str, object] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise self.error(field_path, f"keys must be strings, got {key!r}")
            mapping[key] = item
        unknown = sorted(set(mapping) - required - optional)
        if unknown:
            allowed = ", ".join(sorted(required | optional))
            where = f"{field_path}.{unknown[0]}" if field_path else unknown[0]
            raise self.error(where, f"unknown field (allowed: {allowed})")
        missing = sorted(required - set(mapping))
        if missing:
            where = f"{field_path}.{missing[0]}" if field_path else missing[0]
            raise self.error(where, "is required")
        return mapping

    def string(self, value: object, field_path: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise self.error(field_path, f"must be a non-empty string, got {value!r}")
        return value

    def identifier(self, value: object, field_path: str) -> str:
        text = self.string(value, field_path)
        if not _IDENTIFIER.match(text):
            raise self.error(
                field_path,
                f"{text!r} must start with a letter or underscore and contain "
                "only letters, digits, '_' and '-'",
            )
        return text

    def integer(self, value: object, field_path: str, minimum: int) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise self.error(
                field_path, f"must be an integer >= {minimum}, got {value!r}"
            )
        return value

    def columns(self, value: object, field_path: str) -> tuple[str, ...]:
        if isinstance(value, str):
            value = [value]
        if not isinstance(value, list) or not value:
            raise self.error(
                field_path, "must be a column name or a non-empty list of them"
            )
        names = tuple(
            self.string(item, f"{field_path}[{index}]")
            for index, item in enumerate(value)
        )
        if len(set(names)) != len(names):
            raise self.error(field_path, "lists a column more than once")
        return names

    def scenario(self, document: object) -> Scenario:
        if document is None:
            raise self.error("", "file is empty")
        top = self.mapping(
            document,
            "",
            required={"version", "name", "stages"},
            optional={"description", "storage", "goldens", "expect"},
        )
        version = top["version"]
        if isinstance(version, bool) or version != SCHEMA_VERSION:
            raise self.error("version", f"must be {SCHEMA_VERSION}, got {version!r}")
        name = self.string(top["name"], "name")
        description = top.get("description", "")
        if not isinstance(description, str):
            raise self.error("description", "must be a string")
        storage = top.get("storage", "local")
        if not is_storage_mode(storage):
            raise self.error(
                "storage",
                f"must be one of {', '.join(STORAGE_MODES)}, got {storage!r}",
            )
        goldens = self.relative_dir(top.get("goldens", "goldens"), "goldens")
        stages = self.stages(top["stages"])
        outputs = [
            b
            for stage in stages
            for value in stage.params.values()
            for b in _iter_bindings(value)
            if isinstance(b, OutputBinding)
        ]
        expect = self.expectations(top.get("expect", {}), outputs)
        return Scenario(
            path=self.path,
            name=name,
            stages=stages,
            expect=expect,
            storage=storage,
            description=description,
            goldens=goldens,
        )

    def relative_dir(self, value: object, field_path: str) -> str:
        text = self.string(value, field_path)
        posix = PurePosixPath(text)
        if posix.is_absolute() or ".." in posix.parts:
            raise self.error(field_path, "must be a path inside the scenario directory")
        return posix.as_posix()

    def stages(self, value: object) -> tuple[Stage, ...]:
        if not isinstance(value, list) or not value:
            raise self.error("stages", "must be a non-empty list")
        stages: list[Stage] = []
        params_by_stage: dict[str, set[str]] = {}
        outputs: set[str] = set()
        for index, item in enumerate(value):
            where = f"stages[{index}]"
            raw = self.mapping(item, where, required={"id", "job"}, optional={"params"})
            stage_id = self.identifier(raw["id"], f"{where}.id")
            if stage_id in params_by_stage:
                raise self.error(f"{where}.id", f"duplicate stage id {stage_id!r}")
            job = self.string(raw["job"], f"{where}.job")
            if not _JOB.match(job):
                raise self.error(
                    f"{where}.job",
                    f"must look like 'package.module:ClassName', got {job!r}",
                )
            raw_params = raw.get("params", {})
            if raw_params is None:
                raw_params = {}
            if not isinstance(raw_params, dict):
                raise self.error(f"{where}.params", "must be a mapping")
            params: dict[str, object] = {}
            for key, param in raw_params.items():
                if not isinstance(key, str) or not _PARAM_NAME.match(key):
                    raise self.error(
                        f"{where}.params", f"invalid parameter name {key!r}"
                    )
                params[key] = self.value(
                    param, f"{where}.params.{key}", params_by_stage, outputs
                )
            params_by_stage[stage_id] = set(params)
            stages.append(Stage(id=stage_id, job=job, params=params))
        return tuple(stages)

    def value(
        self,
        value: object,
        field_path: str,
        earlier: dict[str, set[str]],
        outputs: set[str],
    ) -> object:
        if isinstance(value, str):
            return self.binding(value, field_path, earlier, outputs)
        if value is None or isinstance(value, (bool, int, float)):
            return value
        if isinstance(value, list):
            return [
                self.value(item, f"{field_path}[{index}]", earlier, outputs)
                for index, item in enumerate(value)
            ]
        if isinstance(value, dict):
            result: dict[str, object] = {}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise self.error(field_path, f"keys must be strings, got {key!r}")
                result[key] = self.value(item, f"{field_path}.{key}", earlier, outputs)
            return result
        raise self.error(
            field_path,
            f"must be a string, number, boolean, null, list or mapping, got "
            f"{_kind(value)}; quote dates and timestamps",
        )

    def binding(
        self,
        text: str,
        field_path: str,
        earlier: dict[str, set[str]],
        outputs: set[str],
    ) -> object:
        if text.startswith("fixture:"):
            return self.fixture(text[len("fixture:") :], field_path)
        if text.startswith("output:"):
            ref = text[len("output:") :]
            try:
                name, subpath = split_output_ref(ref)
            except ValueError as exc:
                raise self.error(field_path, str(exc)) from exc
            if ref in outputs:
                raise self.error(
                    field_path, f"output {ref!r} is already bound by another parameter"
                )
            outputs.add(ref)
            return OutputBinding(name, subpath)
        if text.startswith("stage:"):
            reference = text[len("stage:") :]
            stage_id, dot, param = reference.partition(".")
            if not dot or not stage_id or not param:
                raise self.error(
                    field_path,
                    f"stage bindings look like 'stage:<id>.<param>', got {text!r}",
                )
            if stage_id not in earlier:
                raise self.error(field_path, f"{text!r} must refer to an earlier stage")
            if param not in earlier[stage_id]:
                raise self.error(
                    field_path, f"stage {stage_id!r} has no parameter {param!r}"
                )
            return StageBinding(stage_id, param)
        if _REMOTE_URI.match(text):
            raise self.error(
                field_path,
                f"literal remote URI {text!r} is not allowed: scenario runs are "
                "hermetic, so bind inputs with fixture: and outputs with output:",
            )
        return text

    def fixture(self, relative: str, field_path: str) -> FixtureBinding:
        posix = PurePosixPath(relative)
        if not relative or posix.is_absolute() or ".." in posix.parts:
            raise self.error(
                field_path,
                f"fixture path {relative!r} must be relative and stay inside the "
                "scenario directory",
            )
        normalized = posix.as_posix()
        if not (self.directory / normalized).exists():
            raise self.error(
                field_path,
                f"fixture {normalized!r} does not exist in {self.directory}",
            )
        return FixtureBinding(normalized)

    def expectations(
        self, value: object, outputs: list[OutputBinding]
    ) -> dict[str, Expectation]:
        if value is None:
            return {}
        if not isinstance(value, dict):
            raise self.error("expect", "must be a mapping of output name to settings")
        names = {binding.name for binding in outputs}
        known = ", ".join(dict.fromkeys(binding.ref for binding in outputs)) or "none"
        expectations: dict[str, Expectation] = {}
        for ref, settings in value.items():
            where = f"expect.{ref}"
            if not isinstance(ref, str):
                raise self.error(
                    where, f"no stage binds output {ref!r} (outputs: {known})"
                )
            try:
                name, _ = split_output_ref(ref)
            except ValueError as exc:
                raise self.error(where, str(exc)) from exc
            if name not in names:
                raise self.error(
                    where, f"no stage binds output {name!r} (outputs: {known})"
                )
            expectations[ref] = self.expectation(ref, settings, where)
        return expectations

    def expectation(self, name: str, settings: object, where: str) -> Expectation:
        if settings is None:
            settings = {}
        raw = self.mapping(
            settings,
            where,
            required=set(),
            optional={
                "key",
                "ignore",
                "mask",
                "float_precision",
                "geometry",
                "wkt_precision",
                "sort_arrays",
                "format",
                "options",
                "max_rows",
            },
        )
        key = self.columns(raw["key"], f"{where}.key") if "key" in raw else ()
        ignore = (
            self.columns(raw["ignore"], f"{where}.ignore") if "ignore" in raw else ()
        )
        mask = self.columns(raw["mask"], f"{where}.mask") if "mask" in raw else ()
        geometry = (
            self.columns(raw["geometry"], f"{where}.geometry")
            if "geometry" in raw
            else ()
        )
        overlap = set(key) & set(ignore)
        if overlap:
            raise self.error(
                f"{where}.ignore", f"cannot ignore key column {sorted(overlap)[0]!r}"
            )
        overlap = set(key) & set(mask)
        if overlap:
            raise self.error(
                f"{where}.mask", f"cannot mask key column {sorted(overlap)[0]!r}"
            )
        sort_arrays_raw = raw.get("sort_arrays", False)
        sort_arrays: bool | tuple[str, ...]
        if isinstance(sort_arrays_raw, bool):
            sort_arrays = sort_arrays_raw
        else:
            sort_arrays = self.columns(sort_arrays_raw, f"{where}.sort_arrays")
        read_format = raw.get("format", "parquet")
        if read_format not in READ_FORMATS:
            raise self.error(
                f"{where}.format",
                f"must be one of {', '.join(READ_FORMATS)}, got {read_format!r}",
            )
        options_raw = raw.get("options", {})
        if not isinstance(options_raw, dict):
            raise self.error(f"{where}.options", "must be a mapping")
        options: dict[str, str] = {}
        for option, option_value in options_raw.items():
            if not isinstance(option, str) or not isinstance(
                option_value, (str, int, float, bool)
            ):
                raise self.error(
                    f"{where}.options", f"invalid reader option {option!r}"
                )
            options[option] = (
                str(option_value).lower()
                if isinstance(option_value, bool)
                else str(option_value)
            )
        return Expectation(
            output=name,
            key=key,
            ignore=ignore,
            mask=mask,
            float_precision=self.integer(
                raw.get("float_precision", DEFAULT_FLOAT_PRECISION),
                f"{where}.float_precision",
                0,
            ),
            geometry=geometry,
            wkt_precision=self.integer(
                raw.get("wkt_precision", DEFAULT_WKT_PRECISION),
                f"{where}.wkt_precision",
                0,
            ),
            sort_arrays=sort_arrays,
            format=str(read_format),
            options=options,
            max_rows=(
                self.integer(raw["max_rows"], f"{where}.max_rows", 1)
                if "max_rows" in raw
                else None
            ),
        )


def _kind(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, list):
        return "a list"
    if isinstance(value, dict):
        return "a mapping"
    return type(value).__name__

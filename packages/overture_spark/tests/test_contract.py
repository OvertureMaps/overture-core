import json
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

from overture_spark.contract import (
    CONTRACT_VERSION,
    ContractValidationError,
    JobContract,
    ParamSpec,
    config_param,
    describe_job,
    input_param,
    load_contract,
    main,
    output_param,
)
from tests.contract_jobs import SAMPLE_CONTRACT

PACKAGE_ROOT = Path(__file__).resolve().parents[1]


class TestParamSpec:
    def test_required_unless_a_default_is_given(self):
        assert config_param("run_id").required
        assert not config_param("limit", "integer", default=5).required
        assert not config_param("note", required=False).required

    def test_helpers_set_role_type_and_kind(self):
        spec = input_param("matched", kind="bundle")
        assert (spec.role, spec.type, spec.kind) == ("input", "uri", "bundle")
        spec = output_param("merged", "string", kind="table")
        assert (spec.role, spec.type, spec.kind) == ("output", "string", "table")
        assert config_param("x").kind is None

    def test_default_is_normalized_to_its_type(self):
        assert config_param("limit", "integer", default="5").default == 5
        assert config_param("tags", "array", default='["a"]').default == ["a"]

    @pytest.mark.parametrize(
        ("build", "message"),
        [
            (lambda: config_param(""), "name must be non-empty"),
            (lambda: config_param(" run_id"), "name must be non-empty"),
            (
                lambda: ParamSpec("x", "secret"),  # ty: ignore[invalid-argument-type]
                "role must be one of config, input, output",
            ),
            (
                lambda: config_param("x", "date"),  # ty: ignore[invalid-argument-type]
                "type must be one of string, integer",
            ),
            (
                lambda: ParamSpec("x", "config", kind="parquet"),
                "kind applies only to inputs and outputs",
            ),
            (lambda: input_param("x", kind=" "), "kind must not be empty"),
            (
                lambda: config_param("x", required=True, default="a"),
                "cannot be required and have a default",
            ),
            (
                lambda: config_param("x", "integer", default="ten"),
                "default 'ten' is invalid: expected an integer",
            ),
            (
                lambda: config_param("x", "object", default={"a": object()}),
                "is invalid",
            ),
            (
                lambda: config_param("x", "number", default="1e999"),
                "expected a finite number",
            ),
            (
                lambda: config_param("x", "array", default=[float("nan")]),
                "is invalid",
            ),
        ],
    )
    def test_invalid_declaration_raises(self, build, message):
        with pytest.raises(ValueError, match=message):
            build()

    def test_repr_masks_secret_defaults(self):
        token = config_param("token", secret=True, default="hunter2")
        limit = config_param("limit", "integer", default=5)
        assert repr(token) == (
            "ParamSpec(name='token', role='config', type='string', "
            "required=False, default='***', description='', secret=True, "
            "kind=None)"
        )
        assert "default=5" in repr(limit)
        assert "hunter2" not in repr(JobContract(token, limit))

    def test_invalid_secret_default_is_not_shown(self):
        with pytest.raises(ValueError) as excinfo:
            config_param("token", "integer", secret=True, default="hunter2")
        assert "hunter2" not in str(excinfo.value)
        assert "secret, not shown" in str(excinfo.value)


class TestJobContract:
    def test_rejects_duplicate_names(self):
        with pytest.raises(ValueError, match="'run_id' is declared twice"):
            JobContract(config_param("run_id"), input_param("run_id"))

    def test_rejects_non_spec_arguments(self):
        with pytest.raises(TypeError, match="Expected a ParamSpec"):
            JobContract("run_id")  # ty: ignore[invalid-argument-type]

    def test_keeps_declaration_order_and_groups_by_role(self):
        contract = JobContract(
            output_param("out"),
            config_param("run_id"),
            input_param("in"),
            config_param("limit", "integer", default=1),
        )
        assert contract.names == ("out", "run_id", "in", "limit")
        assert contract.params[2] is contract["in"]
        assert [s.name for s in contract.by_role("config")] == ["run_id", "limit"]
        assert [s.name for s in contract.by_role("input")] == ["in"]
        assert contract["in"].role == "input"
        assert "out" in contract and "other" not in contract
        assert len(contract) == 4 and [s.name for s in contract] == list(contract.names)
        with pytest.raises(ValueError, match="Role must be one of"):
            contract.by_role("secret")  # ty: ignore[invalid-argument-type]

    def test_equality_and_repr(self):
        a = JobContract(config_param("run_id"), allow_unknown=True)
        assert a == JobContract(config_param("run_id"), allow_unknown=True)
        assert a != JobContract(config_param("run_id"))
        assert a != "run_id"
        assert repr(a).startswith("JobContract(ParamSpec(name='run_id'")
        assert repr(a).endswith("allow_unknown=True)")


@pytest.mark.parametrize(
    ("value_type", "value", "expected"),
    [
        ("string", "abc", "abc"),
        # Airflow's native rendering literal_evals number text.
        ("string", 20261231, "20261231"),
        ("string", 1.5, "1.5"),
        ("string", (-25.0, 63, -13, 67.5), "-25.0,63,-13,67.5"),
        ("string", [1, 2], "1,2"),
        ("uri", "s3://bucket/key", "s3://bucket/key"),
        ("uri", "file:///tmp/x", "file:///tmp/x"),
        ("uri", "/tmp/x", "/tmp/x"),
        ("boolean", True, True),
        ("boolean", " FALSE ", False),
        ("boolean", "True", True),
        ("integer", 5, 5),
        ("integer", " -3 ", -3),
        ("integer", 5.0, 5),
        ("number", 1.5, 1.5),
        ("number", 3, 3),
        ("number", "2", 2),
        ("number", "-.5", -0.5),
        ("number", "1e3", 1000.0),
        ("array", [1, 2], [1, 2]),
        ("array", (1, 2), [1, 2]),
        ("array", '["a", "b"]', ["a", "b"]),
        ("object", {"a": 1}, {"a": 1}),
        ("object", '{"a": 1}', {"a": 1}),
    ],
)
def test_validate_accepts_values_and_their_text(value_type, value, expected):
    contract = JobContract(config_param("p", value_type))
    validated = contract.validate({"p": value})
    assert validated == {"p": expected}
    assert type(validated["p"]) is type(expected)


@pytest.mark.parametrize(
    ("value_type", "value", "message"),
    [
        ("string", True, "expected a string, got True"),
        ("string", ["a"], "expected a string"),
        ("string", [1, True], "expected a string"),
        ("string", [], "expected a string"),
        ("string", {"a": 1}, "expected a string"),
        ("uri", "relative/path", "expected a URI with a scheme or an absolute path"),
        ("uri", 5, "expected a URI with a scheme or an absolute path"),
        ("boolean", "yes", "expected a boolean, got 'yes'"),
        ("boolean", 1, "expected a boolean"),
        ("integer", "1.5", "expected an integer"),
        ("integer", "5_000", "expected an integer"),
        ("integer", 1.5, "expected an integer"),
        ("integer", True, "expected an integer"),
        ("number", "abc", "expected a number"),
        ("number", "nan", "expected a number"),
        ("number", float("inf"), "expected a finite number"),
        ("number", "1e999", "expected a finite number"),
        ("number", False, "expected a number"),
        ("array", '{"a": 1}', "expected an array"),
        ("array", "not json", "expected an array"),
        ("object", "[1]", "expected an object"),
        ("object", [1], "expected an object"),
    ],
)
def test_validate_rejects_mistyped_values(value_type, value, message):
    contract = JobContract(config_param("p", value_type))
    with pytest.raises(ContractValidationError, match=message):
        contract.validate({"p": value})


class TestValidate:
    contract = JobContract(
        input_param("input_path", kind="parquet"),
        output_param("output_path"),
        config_param("run_id"),
        config_param("limit", "integer", default=10),
        config_param("tags", "array", default=["a"]),
        config_param("note", required=False),
    )

    def test_applies_defaults_and_fills_optional_parameters(self):
        validated = self.contract.validate(
            {"input_path": "s3://in", "output_path": "/tmp/out", "run_id": "r1"}
        )
        assert validated == {
            "input_path": "s3://in",
            "output_path": "/tmp/out",
            "run_id": "r1",
            "limit": 10,
            "tags": ["a"],
            "note": None,
        }
        tags = validated["tags"]
        assert isinstance(tags, list)
        tags.append("b")
        assert self.contract["tags"].default == ["a"]

    @pytest.mark.parametrize("unset", [None, "", " none ", "None", "null"])
    def test_unset_values_count_as_not_provided(self, unset):
        params = {
            "input_path": "s3://in",
            "output_path": "s3://out",
            "run_id": unset,
            "limit": unset,
        }
        with pytest.raises(ContractValidationError) as excinfo:
            self.contract.validate(params)
        assert excinfo.value.problems == ("run_id: missing required config parameter",)
        params["run_id"] = "r1"
        assert self.contract.validate(params)["limit"] == 10

    def test_aggregates_every_problem(self):
        with pytest.raises(ContractValidationError) as excinfo:
            self.contract.validate(
                {
                    "output_path": "out",
                    "run_id": "r1",
                    "limit": "ten",
                    "extra": 1,
                    "other": 2,
                }
            )
        problems = excinfo.value.problems
        assert problems == (
            "input_path: missing required input parameter",
            "output_path: expected a URI with a scheme or an absolute path, got 'out'",
            "limit: expected an integer, got 'ten'",
            "extra: unknown parameter; declare it in the contract or set allow_unknown=True",
            "other: unknown parameter; declare it in the contract or set allow_unknown=True",
        )
        message = str(excinfo.value)
        assert message.startswith(
            "Job parameters do not match the contract (5 problems):\n  - input_path:"
        )
        assert all(f"  - {p}" in message for p in problems)

    def test_long_values_are_truncated_in_errors(self):
        with pytest.raises(ContractValidationError) as excinfo:
            JobContract(config_param("limit", "integer")).validate({"limit": "x" * 200})
        (problem,) = excinfo.value.problems
        assert problem == f"limit: expected an integer, got '{'x' * 76}..."

    def test_single_problem_message(self):
        with pytest.raises(ContractValidationError, match=r"\(1 problem\):"):
            JobContract(config_param("run_id")).validate({})

    def test_allow_unknown_passes_undeclared_parameters_through(self):
        contract = JobContract(config_param("run_id"), allow_unknown=True)
        assert contract.validate({"legacy": "x", "run_id": "r1"}) == {
            "run_id": "r1",
            "legacy": "x",
        }

    def test_accepts_none_and_rejects_non_mapping_params(self):
        assert JobContract(config_param("note", required=False)).validate(None) == {
            "note": None
        }
        with pytest.raises(
            ContractValidationError, match="must be an object, got list"
        ):
            JobContract().validate(["run_id"])  # ty: ignore[invalid-argument-type]

    def test_secret_values_are_not_shown_in_errors(self):
        contract = JobContract(config_param("token", "integer", secret=True))
        with pytest.raises(ContractValidationError) as excinfo:
            contract.validate({"token": "hunter2"})
        assert "hunter2" not in str(excinfo.value)
        assert "token: expected an integer, got a str value (secret, not shown)" in (
            excinfo.value.problems
        )

    def test_redact_masks_set_secret_values(self):
        contract = JobContract(
            config_param("token", secret=True),
            config_param("unset_token", required=False, secret=True),
            config_param("run_id"),
        )
        assert contract.redact(
            {"token": "hunter2", "unset_token": None, "run_id": "r1", "extra": 1}
        ) == {"token": "***", "unset_token": None, "run_id": "r1", "extra": 1}


class TestExport:
    def test_to_dict(self):
        data = SAMPLE_CONTRACT.to_dict()
        assert data == {
            "contract_version": CONTRACT_VERSION,
            "allow_unknown": False,
            "params": [
                {
                    "name": "input_path",
                    "role": "input",
                    "type": "uri",
                    "required": True,
                    "description": "Features to read",
                    "secret": False,
                    "kind": "parquet",
                },
                {
                    "name": "output_path",
                    "role": "output",
                    "type": "uri",
                    "required": True,
                    "description": "",
                    "secret": False,
                    "kind": "parquet",
                },
                {
                    "name": "run_id",
                    "role": "config",
                    "type": "string",
                    "required": True,
                    "description": "",
                    "secret": False,
                },
                {
                    "name": "limit",
                    "role": "config",
                    "type": "integer",
                    "required": False,
                    "description": "",
                    "secret": False,
                    "default": 10,
                },
                {
                    "name": "api_key",
                    "role": "config",
                    "type": "string",
                    "required": False,
                    "description": "",
                    "secret": True,
                },
            ],
        }
        assert CONTRACT_VERSION == 1
        assert "s3cr3t-default" not in json.dumps(data)

    def test_json_schema(self):
        schema = SAMPLE_CONTRACT.json_schema(title="tests:ContractJob")
        assert schema == {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "tests:ContractJob",
            "type": "object",
            "x-overture-contract-version": 1,
            "properties": {
                "input_path": {
                    "type": "string",
                    "format": "uri-reference",
                    "description": "Features to read",
                    "x-overture-role": "input",
                    "x-overture-kind": "parquet",
                },
                "output_path": {
                    "type": "string",
                    "format": "uri-reference",
                    "x-overture-role": "output",
                    "x-overture-kind": "parquet",
                },
                "run_id": {"type": "string", "x-overture-role": "config"},
                "limit": {
                    "type": "integer",
                    "default": 10,
                    "x-overture-role": "config",
                },
                "api_key": {
                    "type": "string",
                    "writeOnly": True,
                    "x-overture-role": "config",
                    "x-overture-secret": True,
                },
            },
            "required": ["input_path", "output_path", "run_id"],
            "additionalProperties": False,
        }
        assert "s3cr3t-default" not in json.dumps(schema)

    def test_json_schema_without_title_allows_unknown_when_relaxed(self):
        schema = JobContract(
            config_param("flag", "boolean", default=False),
            input_param("patches", required=False),
            allow_unknown=True,
        ).json_schema()
        assert "title" not in schema
        assert schema["additionalProperties"] is True
        assert schema["required"] == []
        assert schema["properties"] == {
            "flag": {"type": "boolean", "default": False, "x-overture-role": "config"},
            "patches": {
                "type": ["string", "null"],
                "format": "uri-reference",
                "x-overture-role": "input",
            },
        }


class TestDescribe:
    def test_load_contract(self):
        assert load_contract("tests.contract_jobs:ContractJob") is SAMPLE_CONTRACT
        assert load_contract("tests.contract_jobs:PlainJob") is None

    def test_describe_job(self):
        assert describe_job("tests.contract_jobs:ContractJob") == {
            "job": "tests.contract_jobs:ContractJob",
            "contract": SAMPLE_CONTRACT.to_dict(),
        }
        assert describe_job("tests.contract_jobs:PlainJob") == {
            "job": "tests.contract_jobs:PlainJob",
            "contract": None,
        }

    @pytest.mark.parametrize(
        ("target", "error", "message"),
        [
            ("tests.contract_jobs", ValueError, "Expected 'module:Class'"),
            ("tests.contract_jobs:", ValueError, "Expected 'module:Class'"),
            (":ContractJob", ValueError, "Expected 'module:Class'"),
            ("a:b:c", ValueError, "Expected 'module:Class'"),
            ("tests.no_such_module:Job", ImportError, "no_such_module"),
            ("tests.contract_jobs:Missing", LookupError, "has no attribute 'Missing'"),
            ("tests.contract_jobs:NOT_A_CLASS", TypeError, "is not a class"),
            (
                "tests.contract_jobs:WrongContractType",
                TypeError,
                "CONTRACT must be a JobContract, got dict",
            ),
        ],
    )
    def test_load_errors(self, target, error, message):
        with pytest.raises(error, match=message):
            load_contract(target)


class TestCli:
    def test_prints_contract(self, capsys):
        assert main(["tests.contract_jobs:ContractJob"]) == 0
        assert json.loads(capsys.readouterr().out) == describe_job(
            "tests.contract_jobs:ContractJob"
        )

    def test_prints_null_contract_for_uncontracted_job(self, capsys):
        assert main(["tests.contract_jobs:PlainJob"]) == 0
        assert json.loads(capsys.readouterr().out)["contract"] is None

    def test_prints_json_schema(self, capsys):
        assert main(["--json-schema", "tests.contract_jobs:ContractJob"]) == 0
        assert json.loads(capsys.readouterr().out) == SAMPLE_CONTRACT.json_schema(
            title="tests.contract_jobs:ContractJob"
        )

    @pytest.mark.parametrize(
        ("argv", "message"),
        [
            (
                ["--json-schema", "tests.contract_jobs:PlainJob"],
                "error: LookupError: tests.contract_jobs:PlainJob declares no CONTRACT",
            ),
            (["nocolon"], "error: ValueError: Expected 'module:Class'"),
            (["tests.no_such_module:Job"], "error: ModuleNotFoundError:"),
        ],
    )
    def test_reports_errors(self, capsys, argv, message):
        assert main(argv) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert captured.err.startswith(message)

    def test_module_entry_point(self, capsys, monkeypatch):
        monkeypatch.setattr(
            sys, "argv", ["overture_spark.contract", "tests.contract_jobs:PlainJob"]
        )
        with pytest.raises(SystemExit) as excinfo:
            runpy.run_module("overture_spark.contract", run_name="__main__")
        assert excinfo.value.code == 0
        assert json.loads(capsys.readouterr().out)["contract"] is None


def _run_python(*args):
    return subprocess.run(
        [sys.executable, *args],
        cwd=PACKAGE_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


def test_python_dash_m_prints_contract_without_importing_pyspark():
    # A fresh interpreter: `python -m` must find the job's JobContract (not a
    # second copy loaded as __main__), and describing a job must not import
    # pyspark, let alone start a JVM.
    proc = _run_python(
        "-m", "overture_spark.contract", "tests.contract_jobs:ContractJob"
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == describe_job("tests.contract_jobs:ContractJob")

    proc = _run_python(
        "-c",
        "import sys\n"
        "from overture_spark.contract import describe_job\n"
        "describe_job('tests.contract_jobs:ContractJob')\n"
        "assert 'pyspark' not in sys.modules, 'pyspark was imported'\n",
    )
    assert proc.returncode == 0, proc.stderr

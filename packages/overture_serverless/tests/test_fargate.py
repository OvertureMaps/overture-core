from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

from overture_serverless.backends.fargate import (
    AirflowFailException,
    PythonCliRunTaskOperator,
    _CodeArtifactPipIndexUrlEcsOperator,
    _resolve_cpu_memory,
    fargate_task_group,
    serverless_python_task_group,
)


class _FakeEcsTaskBuilder:
    """Minimal ``EcsTaskBuilderLike`` stand-in that records how it was built
    and returns real (empty) operators so the DAG can be structurally
    inspected without touching AWS."""

    instances: list["_FakeEcsTaskBuilder"] = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.register_task_id = None
        self.teardown_calls: list[dict[str, Any]] = []
        _FakeEcsTaskBuilder.instances.append(self)

    def register(self, task_id: str = "register_task_definition"):
        self.register_task_id = task_id
        return EmptyOperator(task_id=task_id)

    def run(
        self,
        overrides,
        task_id="run",
        awslogs_stream_prefix="",
        retries=0,
        reattach=True,
    ):
        raise AssertionError(
            "fargate.py builds the run operator directly (for the CodeArtifact "
            "PIP_INDEX_URL injection), it must not call ecs.run()"
        )

    def teardown(
        self, container_name, run_op=None, task_id="deregister_task_definition"
    ):
        self.teardown_calls.append(
            {"container_name": container_name, "run_op": run_op, "task_id": task_id}
        )
        return [EmptyOperator(task_id=task_id)]


@pytest.fixture(autouse=True)
def _reset_fake_builder_instances():
    _FakeEcsTaskBuilder.instances.clear()
    yield
    _FakeEcsTaskBuilder.instances.clear()


def _build_task_group(**overrides):
    kwargs: dict[str, Any] = dict(
        group_id="collection_job",
        module_name="overture_addresses.collect",
        class_name="CollectionJob",
        python_packages="overture-addresses==1.0.0",
        task_role_arn="arn:aws:iam::123456789012:role/overture-python-runner-role",
        network_config={
            "awsvpcConfiguration": {
                "subnets": ["subnet-abc"],
                "securityGroups": ["sg-abc"],
                "assignPublicIp": "ENABLED",
            }
        },
        image_uri="123456789012.dkr.ecr.us-west-2.amazonaws.com/overture-python-runner:py311-stable-prod",
        codeartifact_owner="123456789012",
        ecs_task_builder_factory=_FakeEcsTaskBuilder,
    )
    kwargs.update(overrides)
    with DAG(dag_id="test_dag", start_date=datetime(2024, 1, 1), schedule=None):
        return serverless_python_task_group(**kwargs)


def _build_generic_task_group(**overrides):
    kwargs: dict[str, Any] = dict(
        group_id="diff_job",
        family="bundle-diff",
        image_uri="123456789012.dkr.ecr.us-west-2.amazonaws.com/overture-agent-runner:stable",
        task_role_arn="arn:aws:iam::123456789012:role/overture-agent-runner-role",
        network_config={
            "awsvpcConfiguration": {
                "subnets": ["subnet-abc"],
                "securityGroups": ["sg-abc"],
                "assignPublicIp": "ENABLED",
            }
        },
        ecs_task_builder_factory=_FakeEcsTaskBuilder,
    )
    kwargs.update(overrides)
    with DAG(dag_id="test_dag_generic", start_date=datetime(2024, 1, 1), schedule=None):
        return fargate_task_group(**kwargs)


def _run_operator_of(tg):
    return next(t for t in tg if t.task_id.endswith("execute_job"))


def test_builds_expected_task_ids():
    tg = _build_task_group()
    task_ids = {t.split(".")[-1] for t in tg.children}
    assert task_ids == {"setup", "execute_job", "cleanup"}


def test_injects_network_config_and_role_arn_into_ecs_task_builder():
    network_config = {
        "awsvpcConfiguration": {
            "subnets": ["subnet-xyz"],
            "securityGroups": ["sg-xyz"],
            "assignPublicIp": "ENABLED",
        }
    }
    _build_task_group(
        task_role_arn="arn:aws:iam::999:role/custom-role",
        network_config=network_config,
    )
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["role_arn"] == "arn:aws:iam::999:role/custom-role"
    assert builder.kwargs["network_configuration"] == network_config


def test_no_import_of_private_helpers():
    """The whole point of this module: it must never reach into
    account-specific private helpers to resolve network config, IAM roles,
    or ECS composition -- callers inject all of it."""
    import overture_serverless.backends.fargate as fargate_module

    source = fargate_module.__file__
    with open(source, encoding="utf-8") as f:
        import_lines = [
            line.strip() for line in f if line.startswith(("import ", "from "))
        ]
    assert not any("aws_helper" in line for line in import_lines)
    assert not any("ecs_helper" in line for line in import_lines)
    assert not any(line.startswith("from src.") for line in import_lines)


def test_ecs_task_builder_uses_injected_image_uri_in_container_definition():
    _build_task_group(image_uri="example.com/runner:custom-tag")
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert container["image"] == "example.com/runner:custom-tag"


def test_log_region_defaults_to_region():
    _build_task_group(region="eu-west-1")
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert container["logConfiguration"]["options"]["awslogs-region"] == "eu-west-1"


def test_log_region_overridable_independently_of_region():
    _build_task_group(region="us-west-2", log_region="us-east-1")
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert container["logConfiguration"]["options"]["awslogs-region"] == "us-east-1"


def test_output_path_forwarded_to_ecs_task_builder_factory():
    _build_task_group(output_path="s3://bucket/pipeline/metadata")
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["output_path"] == "s3://bucket/pipeline/metadata"


def test_ecs_cluster_and_log_group_default_to_overture_runner():
    _build_task_group()
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert builder.kwargs["cluster"] == "overture-python-runner"
    assert builder.kwargs["awslogs_group"] == "/ecs/overture-python-runner"
    assert container["logConfiguration"]["options"]["awslogs-group"] == (
        "/ecs/overture-python-runner"
    )


def test_codeartifact_owner_is_required():
    kwargs: dict[str, Any] = dict(
        group_id="g",
        module_name="m",
        class_name="C",
        python_packages="p",
        task_role_arn="arn",
        network_config={},
        image_uri="img",
        ecs_task_builder_factory=_FakeEcsTaskBuilder,
    )
    with pytest.raises(TypeError, match="codeartifact_owner"):
        serverless_python_task_group(**kwargs)


def test_codeartifact_owner_reaches_run_operator():
    run = _run_operator_of(_build_task_group(codeartifact_owner="999999999999"))
    assert run._ca_owner == "999999999999"


def test_ecs_cluster_and_log_group_are_overridable():
    _build_task_group(ecs_cluster="other-cluster", log_group="/ecs/other-cluster")
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert builder.kwargs["cluster"] == "other-cluster"
    assert builder.kwargs["awslogs_group"] == "/ecs/other-cluster"
    assert container["logConfiguration"]["options"]["awslogs-group"] == (
        "/ecs/other-cluster"
    )


def test_teardown_called_with_run_operator():
    _build_task_group()
    (builder,) = _FakeEcsTaskBuilder.instances
    assert len(builder.teardown_calls) == 1
    assert builder.teardown_calls[0]["container_name"] == "runner"
    assert builder.teardown_calls[0]["task_id"] == "cleanup"


def test_default_size_is_xs():
    _build_task_group()
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["cpu"] == "256"
    assert builder.kwargs["memory"] == "512"


def test_size_preset_selects_cpu_memory():
    _build_task_group(size="l")
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["cpu"] == "2048"
    assert builder.kwargs["memory"] == "4096"


def test_explicit_cpu_memory_override():
    _build_task_group(cpu="4096", memory="30720")
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["cpu"] == "4096"
    assert builder.kwargs["memory"] == "30720"


def test_invalid_ephemeral_storage_raises():
    with pytest.raises(ValueError, match="ephemeral_storage_gib"):
        _build_task_group(ephemeral_storage_gib=1)


def test_resolve_cpu_memory_rejects_size_and_cpu_together():
    with pytest.raises(ValueError, match="Set either"):
        _resolve_cpu_memory(size="s", cpu="512", memory=None)


def test_resolve_cpu_memory_rejects_unknown_size():
    with pytest.raises(ValueError, match="Unknown size preset"):
        _resolve_cpu_memory(size="xl", cpu=None, memory=None)


def test_resolve_cpu_memory_requires_both_cpu_and_memory():
    with pytest.raises(ValueError, match="Both `cpu` and `memory`"):
        _resolve_cpu_memory(size=None, cpu="512", memory=None)


def test_resolve_cpu_memory_rejects_invalid_combo():
    with pytest.raises(ValueError, match="not a valid Fargate combo"):
        _resolve_cpu_memory(size=None, cpu="256", memory="999999")


def test_resolve_cpu_memory_default_is_xs_preset():
    assert _resolve_cpu_memory(size=None, cpu=None, memory=None) == ("256", "512")


def test_family_name_includes_job_name_suffix():
    _build_task_group(job_name="nightly")
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["family"] == (
        "serverless-python-overture_addresses-collect-CollectionJob-nightly"
    )


def test_python_flavor_uses_codeartifact_operator_with_runner_env_vars():
    """The published wrapper must keep injecting the runner-contract env vars
    and the token-minting operator, now via the generic layer underneath."""
    tg = _build_task_group(parameters='{"a": 1}')
    run = _run_operator_of(tg)
    assert isinstance(run, _CodeArtifactPipIndexUrlEcsOperator)
    [container] = run.overrides["containerOverrides"]
    assert container["name"] == "runner"
    assert "command" not in container
    env_by_name = {e["name"]: e["value"] for e in container["environment"]}
    assert env_by_name == {
        "MODULE_NAME": "overture_addresses.collect",
        "CLASS_NAME": "CollectionJob",
        "PYTHON_PACKAGES": "overture-addresses==1.0.0",
        "PARAMS": '{"a": 1}',
    }
    assert run.awslogs_stream_prefix == "serverless-python/collection_job"


# ---------------------------------------------------------------------------
# Generic lifecycle layer (fargate_task_group)
# ---------------------------------------------------------------------------


def test_generic_builds_expected_task_ids():
    tg = _build_generic_task_group()
    task_ids = {t.split(".")[-1] for t in tg.children}
    assert task_ids == {"setup", "execute_job", "cleanup"}


def test_generic_default_run_operator_is_plain_ecs_run_task():
    tg = _build_generic_task_group()
    run = _run_operator_of(tg)
    assert type(run) is EcsRunTaskOperator


def test_generic_passes_command_and_environment_into_overrides():
    tg = _build_generic_task_group(
        command=["diff", "--bundle", "s3://bucket/x"],
        environment={"LOG_LEVEL": "info"},
    )
    run = _run_operator_of(tg)
    [container] = run.overrides["containerOverrides"]
    assert container["command"] == ["diff", "--bundle", "s3://bucket/x"]
    assert container["environment"] == [{"name": "LOG_LEVEL", "value": "info"}]


def test_generic_omits_command_and_environment_when_not_given():
    tg = _build_generic_task_group()
    run = _run_operator_of(tg)
    [container] = run.overrides["containerOverrides"]
    assert container == {"name": "runner"}


def test_generic_no_pip_or_module_dispatch_assumptions():
    tg = _build_generic_task_group(environment={"MY_VAR": "x"})
    run = _run_operator_of(tg)
    [container] = run.overrides["containerOverrides"]
    env_names = {e["name"] for e in container["environment"]}
    assert not env_names & {
        "MODULE_NAME",
        "CLASS_NAME",
        "PYTHON_PACKAGES",
        "PIP_INDEX_URL",
        "PARAMS",
    }


def test_generic_uses_injected_family_verbatim():
    _build_generic_task_group(family="my-custom-family")
    (builder,) = _FakeEcsTaskBuilder.instances
    assert builder.kwargs["family"] == "my-custom-family"


def test_generic_stream_prefix_defaults_to_group_id():
    tg = _build_generic_task_group()
    run = _run_operator_of(tg)
    (builder,) = _FakeEcsTaskBuilder.instances
    [container] = builder.kwargs["container_definitions"]
    assert run.awslogs_stream_prefix == "diff_job"
    assert (
        container["logConfiguration"]["options"]["awslogs-stream-prefix"] == "diff_job"
    )


def test_generic_stream_prefix_overridable():
    tg = _build_generic_task_group(awslogs_stream_prefix="custom/prefix")
    run = _run_operator_of(tg)
    assert run.awslogs_stream_prefix == "custom/prefix"


def test_generic_container_name_flows_everywhere():
    tg = _build_generic_task_group(container_name="agent")
    run = _run_operator_of(tg)
    (builder,) = _FakeEcsTaskBuilder.instances
    [definition] = builder.kwargs["container_definitions"]
    [override] = run.overrides["containerOverrides"]
    assert definition["name"] == "agent"
    assert override["name"] == "agent"
    assert builder.teardown_calls[0]["container_name"] == "agent"


def test_generic_sizing_validation_applies():
    with pytest.raises(ValueError, match="not a valid Fargate combo"):
        _build_generic_task_group(cpu="256", memory="999999")
    with pytest.raises(ValueError, match="ephemeral_storage_gib"):
        _build_generic_task_group(ephemeral_storage_gib=1)


def test_generic_run_operator_factory_receives_assembled_kwargs():
    captured: dict[str, Any] = {}

    def factory(**kwargs):
        captured.update(kwargs)
        return EcsRunTaskOperator(**kwargs)

    tg = _build_generic_task_group(run_operator_factory=factory, retries=3)
    run = _run_operator_of(tg)
    assert captured["task_id"] == "execute_job"
    assert captured["launch_type"] == "FARGATE"
    assert captured["retries"] == 3
    assert run.retries == 3


def test_generic_reattach_defaults_to_true():
    assert _run_operator_of(_build_generic_task_group()).reattach is True


def test_generic_reattach_can_be_disabled():
    tg = _build_generic_task_group(reattach=False)
    assert _run_operator_of(tg).reattach is False


def test_python_flavor_reattach_defaults_to_true_on_codeartifact_operator():
    run = _run_operator_of(_build_task_group())
    assert isinstance(run, _CodeArtifactPipIndexUrlEcsOperator)
    assert run.reattach is True


def test_python_flavor_reattach_can_be_disabled():
    run = _run_operator_of(_build_task_group(reattach=False))
    assert run.reattach is False


def _make_cli_operator(
    python_packages: str = "overture-evals==1.2.3",
    command: list[Any] | None = None,
    **overrides,
) -> PythonCliRunTaskOperator:
    kwargs: dict[str, Any] = dict(
        task_id="run",
        cli_entrypoint="placeeval",
        python_packages=python_packages,
        cluster="c",
        task_definition="td",
        overrides={
            "containerOverrides": [
                {"name": "runner", "command": command or ["stats"]},
            ]
        },
        codeartifact_owner="123456789012",
    )
    kwargs.update(overrides)
    with DAG(dag_id="test_dag_cli", start_date=datetime(2024, 1, 1), schedule=None):
        return PythonCliRunTaskOperator(**kwargs)


@patch("boto3.client")
def test_cli_operator_sets_runner_env_and_stringifies_command(mock_boto_client):
    mock_boto_client.return_value.get_authorization_token.return_value = {
        "authorizationToken": "tok"
    }
    op = _make_cli_operator(
        " overture-evals[gtp]==1.2.3  pyarrow==17.0.0\n",
        command=["gtp", "--limit", 5, "--dry-run", True, {"a": 1}],
    )
    with patch.object(EcsRunTaskOperator, "_start_task"):
        op._start_task()
        op._start_task()  # a retry must not duplicate entries

    [container] = op.overrides["containerOverrides"]
    env = [(e["name"], e["value"]) for e in container["environment"]]
    assert [name for name, _ in env] == [
        "CLI_ENTRYPOINT",
        "PYTHON_PACKAGES",
        "PIP_INDEX_URL",
    ]
    assert env[0][1] == "placeeval"
    assert env[1][1] == "overture-evals[gtp]==1.2.3 pyarrow==17.0.0"
    assert container["command"] == [
        "gtp",
        "--limit",
        "5",
        "--dry-run",
        "True",
        '{"a": 1}',
    ]


@pytest.mark.parametrize(
    "python_packages",
    [
        "",
        "  ",
        None,
        "overture-evals",
        "overture-evals>=1.0",
        "overture-evals==1.*",
        "overture-evals==",
        "overture-evals==None",
        "overture-evals==1.0.0 pyarrow",
    ],
)
def test_cli_operator_rejects_unpinned_packages_before_launch(python_packages):
    op = _make_cli_operator(python_packages)
    with patch.object(EcsRunTaskOperator, "execute") as launch:
        with pytest.raises(AirflowFailException, match="exact pins"):
            op.execute(context={})
    launch.assert_not_called()


def test_cli_operator_renders_python_packages_and_xcom_style_command():
    op = _make_cli_operator(
        "overture-evals=={{ params.version }}", command=["{{ params.step }}"]
    )
    op.render_template_fields({"params": {"version": "1.2.3", "step": "stats"}})
    assert op.python_packages == "overture-evals==1.2.3"
    assert op.overrides["containerOverrides"][0]["command"] == ["stats"]


@pytest.mark.parametrize("entrypoint", ["", "placeeval stats", "/bin/sh", "-x"])
def test_cli_operator_rejects_entrypoint_that_is_not_a_script_name(entrypoint):
    with pytest.raises(ValueError, match="console script name"):
        _make_cli_operator(cli_entrypoint=entrypoint)


def test_cli_task_group_runs_console_script():
    tg = _build_task_group(
        module_name=None,
        class_name=None,
        cli_entrypoint="placeeval",
        cli_args=["stats", "generate"],
    )
    run = _run_operator_of(tg)
    (builder,) = _FakeEcsTaskBuilder.instances
    assert isinstance(run, PythonCliRunTaskOperator)
    assert run.cli_entrypoint == "placeeval"
    assert run.python_packages == "overture-addresses==1.0.0"
    assert run.overrides == {
        "containerOverrides": [{"name": "runner", "command": ["stats", "generate"]}]
    }
    assert builder.kwargs["family"] == "serverless-python-placeeval"


@pytest.mark.parametrize(
    "overrides",
    [
        {"module_name": None},
        {"class_name": None},
        {"cli_args": ["x"]},
        {"cli_entrypoint": "placeeval"},
        {
            "module_name": None,
            "class_name": None,
            "cli_entrypoint": "placeeval",
            "parameters": '{"a": 1}',
        },
    ],
)
def test_task_group_rejects_mixed_or_incomplete_dispatch_modes(overrides):
    with pytest.raises(ValueError, match="cli_entrypoint"):
        _build_task_group(**overrides)


def _make_run_operator(**overrides) -> _CodeArtifactPipIndexUrlEcsOperator:
    kwargs: dict[str, Any] = dict(
        task_id="execute_job",
        cluster="overture-python-runner",
        task_definition="fake-task-def",
        launch_type="FARGATE",
        overrides={
            "containerOverrides": [
                {
                    "name": "runner",
                    "environment": [{"name": "MODULE_NAME", "value": "some.module"}],
                }
            ]
        },
        network_configuration={"awsvpcConfiguration": {}},
        codeartifact_domain="overture-pypi",
        codeartifact_owner="123456789012",
        codeartifact_repo="overture",
        codeartifact_region="us-west-2",
        target_container_name="runner",
    )
    kwargs.update(overrides)
    with DAG(dag_id="test_dag_op", start_date=datetime(2024, 1, 1), schedule=None):
        return _CodeArtifactPipIndexUrlEcsOperator(**kwargs)


@patch("boto3.client")
def test_execute_injects_masked_pip_index_url(mock_boto_client):
    mock_ca = MagicMock()
    mock_ca.get_authorization_token.return_value = {
        "authorizationToken": "super-secret-token"
    }
    mock_boto_client.return_value = mock_ca

    op = _make_run_operator()
    with patch(
        "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
        return_value="done",
    ) as mock_super_start:
        result = op._start_task()

    assert result == "done"
    mock_super_start.assert_called_once()
    [container] = op.overrides["containerOverrides"]
    env_by_name = {e["name"]: e["value"] for e in container["environment"]}
    assert env_by_name["PIP_INDEX_URL"].startswith("https://aws:super-secret-token@")
    assert "overture-pypi-123456789012" in env_by_name["PIP_INDEX_URL"]


@patch("boto3.client")
def test_execute_serializes_non_string_env_values(mock_boto_client):
    mock_ca = MagicMock()
    mock_ca.get_authorization_token.return_value = {"authorizationToken": "tok"}
    mock_boto_client.return_value = mock_ca

    op = _make_run_operator(
        overrides={
            "containerOverrides": [
                {
                    "name": "runner",
                    "environment": [{"name": "SOME_DICT", "value": {"a": 1}}],
                }
            ]
        }
    )
    with patch(
        "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
        return_value=None,
    ):
        op._start_task()

    [container] = op.overrides["containerOverrides"]
    some_dict_value = next(
        e["value"] for e in container["environment"] if e["name"] == "SOME_DICT"
    )
    assert json.loads(some_dict_value) == {"a": 1}


@patch("boto3.client")
def test_execute_ignores_containers_with_other_names(mock_boto_client):
    mock_ca = MagicMock()
    mock_ca.get_authorization_token.return_value = {"authorizationToken": "tok"}
    mock_boto_client.return_value = mock_ca

    op = _make_run_operator(
        overrides={
            "containerOverrides": [
                {"name": "sidecar", "environment": []},
                {"name": "runner", "environment": []},
            ]
        }
    )
    with patch(
        "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
        return_value=None,
    ):
        op._start_task()

    sidecar, runner = op.overrides["containerOverrides"]
    assert sidecar["environment"] == []
    assert any(e["name"] == "PIP_INDEX_URL" for e in runner["environment"])


@patch("boto3.client")
def test_execute_raises_when_target_container_missing(mock_boto_client):
    mock_ca = MagicMock()
    mock_ca.get_authorization_token.return_value = {"authorizationToken": "tok"}
    mock_boto_client.return_value = mock_ca

    op = _make_run_operator(
        overrides={"containerOverrides": [{"name": "sidecar", "environment": []}]}
    )
    with pytest.raises(ValueError, match="not found in containerOverrides"):
        op._start_task()


@patch("boto3.client")
def test_execute_replaces_stale_pip_index_url_on_retry(mock_boto_client):
    mock_ca = MagicMock()
    mock_ca.get_authorization_token.side_effect = [
        {"authorizationToken": "first-token"},
        {"authorizationToken": "second-token"},
    ]
    mock_boto_client.return_value = mock_ca

    op = _make_run_operator()
    with patch(
        "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
        return_value=None,
    ):
        op._start_task()  # first attempt
        op._start_task()  # simulated retry, same operator instance

    [container] = op.overrides["containerOverrides"]
    pip_index_urls = [
        e["value"] for e in container["environment"] if e["name"] == "PIP_INDEX_URL"
    ]
    assert len(pip_index_urls) == 1
    assert "second-token" in pip_index_urls[0]


@patch("boto3.client")
def test_reattach_skips_codeartifact_token_fetch(mock_boto_client):
    mock_boto_client.return_value.get_authorization_token.side_effect = RuntimeError(
        "CodeArtifact unavailable"
    )
    op = _make_run_operator(reattach=True)
    ti = MagicMock(dag_id="d", task_id="t", run_id="r", map_index=-1)
    with (
        patch.object(
            EcsRunTaskOperator,
            "_try_reattach_task",
            side_effect=lambda started_by: setattr(op, "arn", "arn:running"),
        ),
        patch.object(EcsRunTaskOperator, "_start_task") as mock_start,
        patch.object(EcsRunTaskOperator, "_wait_for_task_ended"),
        patch.object(EcsRunTaskOperator, "_after_execution"),
    ):
        op.execute(context={"ti": ti})

    mock_boto_client.return_value.get_authorization_token.assert_not_called()
    mock_start.assert_not_called()


def test_start_task_logs_job_console_url(capsys):
    op = _make_run_operator()
    op.cluster = "overture-python-runner"
    with (
        patch("boto3.client") as mock_boto_client,
        patch(
            "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
            return_value="started",
        ),
    ):
        mock_boto_client.return_value.get_authorization_token.return_value = {
            "authorizationToken": "tok"
        }
        op.arn = "arn:aws:ecs:us-west-2:123456789012:task/overture-python-runner/abc123"
        result = op._start_task()

    assert result == "started"
    assert "Job console" in capsys.readouterr().out


def test_start_task_skips_log_when_no_arn():
    op = _make_run_operator()
    with (
        patch("boto3.client") as mock_boto_client,
        patch(
            "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task",
            return_value="started",
        ),
    ):
        mock_boto_client.return_value.get_authorization_token.return_value = {
            "authorizationToken": "tok"
        }
        op.arn = None
        result = op._start_task()

    assert result == "started"

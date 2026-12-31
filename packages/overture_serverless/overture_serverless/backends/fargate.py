"""AWS ECS Fargate backend for the ``serverless_python`` framework.

Two layers live here:

1. **Generic Fargate lifecycle** -- :func:`fargate_task_group` owns the
   register -> run -> teardown task-group scaffolding, CPU/memory combo
   validation, and log wiring for *any* container image and command. It has
   no opinion on how the image gets its code: pass a pre-baked image invoked
   by subcommand, a custom entrypoint, or anything else ECS can run.
2. **Python-package delivery flavor** -- :func:`serverless_python_task_group`
   layers the pip-install-at-run-time contract on top. It launches the
   reference runner container (``overture-python-runner``); at run time the
   container installs the requested Python packages from a pip index and
   dispatches to the caller's job class or console script.
   :class:`PythonCliRunTaskOperator` is the console-script run step on its
   own, for callers that wire their own register -> run -> teardown tasks.

The runner container is cloud-agnostic -- it speaks a simple runner contract
(``PYTHON_PACKAGES`` and ``PIP_INDEX_URL``, plus either ``MODULE_NAME``,
``CLASS_NAME`` and ``PARAMS``, or ``CLI_ENTRYPOINT`` and the container
command) and takes a single ``PIP_INDEX_URL``. The Python flavor
assembles that URL from CodeArtifact credentials before passing it in; a
hypothetical GCP Cloud Run or Azure Container Apps backend would live
alongside this file and assemble the URL from its own artifact registry.

Every value specific to a deployment's AWS account -- VPC/subnet layout, IAM
role ARNs, container image URI, and how the underlying ECS task definition is
registered/run/torn down -- is supplied by the caller rather than resolved
here, so this module has no dependency on any one deployment's private
helpers. See ``network_config``, ``task_role_arn``, ``image_uri``, and
``ecs_task_builder_factory`` on :func:`fargate_task_group`.

Task pipeline::

    register_task_definition -> execute_job -> deregister_task_definition

- ``register_task_definition`` / ``deregister_task_definition`` come from the
  injected ``ecs_task_builder_factory`` and manage the ephemeral Fargate task
  definition.
- In the Python flavor, ``execute_job`` fetches a short-lived CodeArtifact
  auth token when the operator launches a new task and injects a fully-formed
  ``PIP_INDEX_URL`` into ``containerOverrides`` in memory before calling ECS
  ``RunTask``. The token never lands in XCom, task logs, or the metadata DB.
"""

from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING, Any, Literal, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from airflow.sdk import Context

from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.sdk import TaskGroup, chain
from airflow.sdk.log import mask_secret
from typing_extensions import override

try:
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:  # Airflow 3.0
    from airflow.exceptions import AirflowFailException

# The runner's own checks, applied here so a bad value fails before a launch.
# The version must start with a digit, so an unset param rendered as "None"
# is rejected too.
_CLI_ENTRYPOINT = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?")
_EXACT_PIN = re.compile(
    r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"
    r"(?:\[[A-Za-z0-9._,-]+\])?"
    r"==[vV]?[0-9][A-Za-z0-9._+!-]*"
)

_DEFAULT_ECS_CLUSTER = "overture-python-runner"
_DEFAULT_LOG_GROUP = "/ecs/overture-python-runner"

log = logging.getLogger(__name__)

_CONTAINER_NAME = "runner"
_CODEARTIFACT_TOKEN_DURATION_SECONDS = (
    3600  # 1 hour, plenty for Fargate cold start + pip install
)

# T-shirt-sized presets. All combos are valid Fargate CPU/memory pairings.
_SIZE_PRESETS: dict[str, tuple[str, str]] = {
    "xs": ("256", "512"),
    "s": ("512", "1024"),
    "m": ("1024", "2048"),
    "l": ("2048", "4096"),
}


class EcsTaskBuilderLike(Protocol):
    """Duck-typed contract for the ECS register -> run -> teardown builder.

    Matches ``EcsTaskBuilder`` from Overture's internal ``ecs_helper`` module
    (and any equivalent a caller wants to substitute) without this package
    importing that class directly.
    """

    def register(self, task_id: str = ...) -> Any:
        """Return the operator that registers the task definition.

        Its ``output`` is used as the task definition to run.
        """
        ...

    def run(
        self,
        overrides: dict[str, Any],
        task_id: str = ...,
        awslogs_stream_prefix: str = ...,
        retries: int = ...,
        reattach: bool = ...,
    ) -> Any:
        """Return an operator that runs the task with the given overrides."""
        ...

    def teardown(
        self,
        container_name: str,
        run_op: Any | None = ...,
        task_id: str = ...,
    ) -> list[Any]:
        """Return the operators that clean up after *run_op*."""
        ...


def _build_fargate_combos() -> set[tuple[str, str]]:
    """Enumerate every valid Fargate (cpu_units, memory_mib) combination.

    Sourced from
    https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-cpu-memory-error.html - no enum in botocore model
    Used to fail fast at DAG-parse time when a caller passes an invalid
    exact override, instead of surfacing an ECS ``InvalidParameterException``
    at task-run time.
    """
    combos: set[tuple[str, str]] = set()
    combos.update((("256", m) for m in ("512", "1024", "2048")))
    combos.update((("512", m) for m in ("1024", "2048", "3072", "4096")))
    combos.update((("1024", str(m)) for m in range(2048, 8193, 1024)))
    combos.update((("2048", str(m)) for m in range(4096, 16385, 1024)))
    combos.update((("4096", str(m)) for m in range(8192, 30721, 1024)))
    combos.update((("8192", str(m)) for m in range(16384, 61441, 4096)))
    combos.update((("16384", str(m)) for m in range(32768, 122881, 8192)))
    return combos


_FARGATE_VALID_COMBOS = _build_fargate_combos()


def _resolve_cpu_memory(
    size: str | None, cpu: str | None, memory: str | None
) -> tuple[str, str]:
    if size is not None and (cpu is not None or memory is not None):
        raise ValueError("Set either `size` or (`cpu` and `memory`), not both.")
    if cpu is None and memory is None:
        preset = size or "xs"
        if preset not in _SIZE_PRESETS:
            raise ValueError(
                f"Unknown size preset: {preset!r}. Valid: {sorted(_SIZE_PRESETS)}. "
                "If you think this is a valid preset, check "
                "https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-cpu-memory-error.html "
                "and update _build_fargate_combos() accordingly."
            )
        return _SIZE_PRESETS[preset]
    if cpu is None or memory is None:
        raise ValueError(
            "Both `cpu` and `memory` must be set when using an exact override."
        )
    if (cpu, memory) not in _FARGATE_VALID_COMBOS:
        raise ValueError(
            f"cpu={cpu!r}, memory={memory!r} is not a valid Fargate combo. "
            "See https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-cpu-memory-error.html "
            "and update _build_fargate_combos() accordingly."
        )
    return cpu, memory


def fargate_task_group(
    group_id: str,
    *,
    family: str,
    image_uri: str,
    task_role_arn: str,
    network_config: dict[str, Any],
    ecs_task_builder_factory: "Callable[..., EcsTaskBuilderLike]",
    command: "Sequence[str] | None" = None,
    environment: "Mapping[str, str] | None" = None,
    size: Literal["xs", "s", "m", "l"] | None = None,
    cpu: str | None = None,
    memory: str | None = None,
    ephemeral_storage_gib: int = 21,
    retries: int = 0,
    region: str = "us-west-2",
    log_region: str | None = None,
    ecs_cluster: str = _DEFAULT_ECS_CLUSTER,
    log_group: str = _DEFAULT_LOG_GROUP,
    container_name: str = _CONTAINER_NAME,
    awslogs_stream_prefix: str | None = None,
    output_path: str | None = None,
    run_operator_factory: "Callable[..., Any] | None" = None,
    reattach: bool = True,
) -> TaskGroup:
    """Run any container image on AWS ECS Fargate as a register -> run ->
    teardown Airflow task group.

    This is the generic Fargate lifecycle layer: it registers an ephemeral
    task definition (via the injected builder), runs the container with the
    given ``command``/``environment``, and deregisters the task definition
    afterwards. It makes no assumptions about how the image gets its code --
    pre-baked images invoked by subcommand work as well as install-at-run-time
    runners. For the pip-install/module-dispatch flavor, see
    :func:`serverless_python_task_group`, which is built on top of this.

    Args:
        group_id: Airflow task group ID shown in the UI.
        family: ECS task-definition family name registered for this run.
        image_uri: Fully resolved container image URI (registry, repository,
            and tag). Required -- build it however your deployment maps
            environments/versions to image tags (e.g. via an ECR-URI builder
            keyed by account and region) before calling in.
        task_role_arn: Full ARN of the IAM role used as both ``taskRoleArn``
            and ``executionRoleArn``. Required -- resolve it (e.g. from an
            IAM role name via STS) before calling in; this module has no
            opinion on how role names map to ARNs in your account.
        network_config: ECS ``networkConfiguration`` dict (subnets, security
            groups, ``assignPublicIp``) as accepted by the ECS ``RunTask``
            API. Required -- resolve it from wherever your deployment stores
            VPC/subnet/security-group configuration before calling in.
        ecs_task_builder_factory: Factory callable that returns an object satisfying
            :class:`EcsTaskBuilderLike` (``register()``/``run()``/``teardown()``).
            It is called with ``family``, ``cluster``, ``awslogs_group``,
            ``container_definitions``, ``role_arn``, ``network_configuration``,
            ``cpu``, ``memory``, ``ephemeral_storage_gib``, and ``output_path``.
            Required -- pass your deployment's ECS task-definition builder
            (e.g. Overture's internal ``EcsTaskBuilder``); this module never
            constructs ECS task definitions on its own.
        command: Optional container command override (ECS
            ``containerOverrides[].command``), e.g. a baked image's
            subcommand and flags. Omit to run the image's default command.
        environment: Optional env vars for the container, as a plain
            name -> value mapping; converted to ECS
            ``containerOverrides[].environment`` shape.
        size: T-shirt preset. ``xs`` (default) covers streaming I/O, API
            calls, and lightweight transforms. Presets:

            +------+-----------+------------+-----------+---------+
            | size | CPU units | Memory MiB | real vCPU | RAM     |
            +======+===========+============+===========+=========+
            | xs   | 256       | 512        | 0.25      | 0.5 GB  |
            | s    | 512       | 1024       | 0.5       | 1 GB    |
            | m    | 1024      | 2048       | 1         | 2 GB    |
            | l    | 2048      | 4096       | 2         | 4 GB    |
            +------+-----------+------------+-----------+---------+

            If ``l`` is not enough, pass ``cpu``/``memory`` explicitly.
        cpu: Escape hatch for exact Fargate CPU units. Set together with
            ``memory``.
        memory: Escape hatch for exact Fargate memory MiB. Must form a valid
            Fargate combo with ``cpu``; validated at parse time. Mutually
            exclusive with ``size``.
        ephemeral_storage_gib: Fargate ephemeral storage in GiB (minimum 21
            when set explicitly, max 200).
        retries: Airflow-level retries on the ECS run task.
        region: AWS region for Fargate/ECS.
        log_region: AWS region for CloudWatch Logs. Defaults to ``region`` --
            override when logs live in a different region than compute.
        ecs_cluster: ECS cluster name. Defaults to Overture's reference
            runner cluster (``"overture-python-runner"``); override for any
            other deployment.
        log_group: CloudWatch Logs group for the task's container logs.
            Defaults to Overture's reference runner log group; override for
            any other deployment.
        container_name: Name of the (single) container in the task
            definition; also the target of ``command``/``environment``
            overrides and teardown.
        awslogs_stream_prefix: CloudWatch Logs stream prefix. Defaults to
            ``group_id``.
        output_path: Forwarded to ``ecs_task_builder_factory`` so an
            injected builder can record container image provenance; this
            module does not interpret it itself.
        run_operator_factory: Escape hatch for flavors that need a custom
            run operator (e.g. one that injects secrets at execute time).
            Called with the fully assembled ``EcsRunTaskOperator`` keyword
            arguments and must return the run operator. Defaults to
            ``EcsRunTaskOperator`` itself.
        reattach: Passed to the run operator. When ``True`` (default), a
            retry or rerun of the Airflow task first looks for an ECS task
            already launched for the same task instance (matched by
            ``startedBy``) and reattaches to it instead of launching a
            duplicate container.
    """
    resolved_cpu, resolved_memory = _resolve_cpu_memory(size, cpu, memory)

    if not 21 <= ephemeral_storage_gib <= 200:
        raise ValueError(
            f"ephemeral_storage_gib={ephemeral_storage_gib} is invalid; Fargate requires 21..200 GiB"
        )
    resolved_log_region = log_region or region
    stream_prefix = (
        awslogs_stream_prefix if awslogs_stream_prefix is not None else group_id
    )

    with TaskGroup(group_id=group_id) as tg:
        ecs = ecs_task_builder_factory(
            family=family,
            cluster=ecs_cluster,
            awslogs_group=log_group,
            container_definitions=[
                {
                    "name": container_name,
                    "image": image_uri,
                    "essential": True,
                    "logConfiguration": {
                        "logDriver": "awslogs",
                        "options": {
                            "awslogs-group": log_group,
                            "awslogs-region": resolved_log_region,
                            "awslogs-stream-prefix": stream_prefix,
                        },
                    },
                }
            ],
            role_arn=task_role_arn,
            network_configuration=network_config,
            cpu=resolved_cpu,
            memory=resolved_memory,
            ephemeral_storage_gib=ephemeral_storage_gib,
            output_path=output_path,
        )

        # Task IDs use platform-agnostic names (setup / execute_job / cleanup)
        # rather than the ECS-specific "register_task_definition" /
        # "deregister_task_definition" defaults, so future backends
        # (k8s Jobs, Cloud Run, Azure Container Apps) can slot into the
        # same UI shape without leaking cloud vocabulary.
        register = ecs.register(task_id="setup")

        container_override: dict[str, Any] = {"name": container_name}
        if command is not None:
            if isinstance(command, str):
                raise TypeError(
                    "command must be a sequence of strings, not a single string"
                )
            container_override["command"] = list(command)
        if environment is not None:
            container_override["environment"] = [
                {"name": name, "value": value} for name, value in environment.items()
            ]

        # Build the run operator directly rather than via ``ecs.run()`` so
        # flavors can substitute a custom operator subclass (see
        # ``run_operator_factory``). Mirrors ``EcsTaskBuilder.run()``
        # internals; register() must have been called to expose the
        # task-definition XCom.
        build_run_operator = run_operator_factory or EcsRunTaskOperator
        run = build_run_operator(
            task_id="execute_job",
            cluster=ecs_cluster,
            task_definition=str(register.output),
            launch_type="FARGATE",
            overrides={"containerOverrides": [container_override]},
            network_configuration=network_config,
            awslogs_group=log_group,
            awslogs_region=resolved_log_region,
            awslogs_stream_prefix=stream_prefix,
            do_xcom_push=True,
            retries=retries,
            reattach=reattach,
        )

        chain(
            register,
            run,
            ecs.teardown(container_name, run_op=run, task_id="cleanup"),
        )

    return tg


class _CodeArtifactPipIndexUrlEcsOperator(EcsRunTaskOperator):
    """``EcsRunTaskOperator`` that mints a CodeArtifact-backed
    ``PIP_INDEX_URL`` inside ``_start_task()`` and injects it into
    ``containerOverrides`` in memory just before submitting to ECS.

    The token is registered with Airflow's secrets masker so it is redacted
    from task logs. It never lands in XCom, the Airflow metadata DB, or any
    templated field.
    """

    def __init__(
        self,
        *,
        codeartifact_domain: str,
        codeartifact_owner: str,
        codeartifact_repo: str,
        codeartifact_region: str,
        target_container_name: str,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._ca_domain = codeartifact_domain
        self._ca_owner = codeartifact_owner
        self._ca_repo = codeartifact_repo
        self._ca_region = codeartifact_region
        self._target_container_name = target_container_name

    def _target_container(self) -> dict[str, Any]:
        containers = self.overrides.get("containerOverrides", [])
        target = next(
            (c for c in containers if c.get("name") == self._target_container_name),
            None,
        )
        if target is None:
            raise ValueError(
                f"target_container_name={self._target_container_name!r} not found "
                f"in containerOverrides; cannot set the runner environment"
            )
        return target

    def _inject_pip_index_url(self) -> None:
        import boto3

        ca = boto3.client("codeartifact", region_name=self._ca_region)
        token = ca.get_authorization_token(
            domain=self._ca_domain,
            domainOwner=self._ca_owner,
            durationSeconds=_CODEARTIFACT_TOKEN_DURATION_SECONDS,
        )["authorizationToken"]
        mask_secret(token)
        pip_index_url = (
            f"https://aws:{token}"
            f"@{self._ca_domain}-{self._ca_owner}"
            f".d.codeartifact.{self._ca_region}.amazonaws.com"
            f"/pypi/{self._ca_repo}/simple/"
        )
        mask_secret(pip_index_url)
        # NativeEnvironment can literal_eval a JSON string back to a dict.
        environment = self._target_container().setdefault("environment", [])
        for env in environment:
            if not isinstance(env.get("value"), str):
                env["value"] = json.dumps(env["value"])
        # Retries re-run _start_task() on the same operator instance, so drop any
        # PIP_INDEX_URL this method injected on a prior attempt before adding
        # the freshly minted one -- otherwise the container sees duplicate,
        # increasingly stale entries.
        environment[:] = [e for e in environment if e.get("name") != "PIP_INDEX_URL"]
        environment.append({"name": "PIP_INDEX_URL", "value": pip_index_url})

    @override
    def _start_task(self) -> Any:
        # Only a fresh launch needs a token: when ``reattach`` finds a running
        # task, ``_start_task`` is skipped, so a CodeArtifact outage cannot
        # block reconnecting to it.
        self._inject_pip_index_url()
        # Superclass populates self.arn after the RunTask call. Emit a
        # clickable console URL as soon as the task ID is known so
        # engineers can jump straight from Airflow logs to the running
        # job. Label stays platform-neutral ("Job console") so future
        # backends can supply their own URL template without a rename.
        result = super()._start_task()
        if self.arn:
            # arn:aws:ecs:<region>:<account>:task/<cluster>/<task-id>
            region = self.arn.split(":")[3]
            task_id = self.arn.rsplit("/", 1)[-1]
            self.log.info(
                "Job console: https://%s.console.aws.amazon.com/ecs/v2/clusters/%s/tasks/%s?region=%s",
                region,
                self.cluster,
                task_id,
                region,
            )
        return result


class PythonCliRunTaskOperator(_CodeArtifactPipIndexUrlEcsOperator):
    """Run a package's console script on the ``runner-python`` image.

    An ``EcsRunTaskOperator`` that sets ``CLI_ENTRYPOINT``,
    ``PYTHON_PACKAGES`` and a freshly minted CodeArtifact ``PIP_INDEX_URL``
    on the target container's override just before it launches the task.
    Needs ``runner-python`` 1.2.0 or later.

    It registers no task definition, so several instances with different
    commands can share one. Use it directly, or bind the runner arguments
    with ``functools.partial`` and pass it to your task builder as its run
    operator.

    The script's arguments go in the container's ``command`` override,
    without the script name itself::

        overrides={"containerOverrides": [{"name": "runner", "command": [...]}]}

    ``overrides`` is templated, so the command can come from XCom. Non-string
    arguments, such as numbers from native template rendering, are converted
    to strings.

    Args:
        cli_entrypoint: Console script name, without paths or arguments.
        python_packages: Space-separated exact pins (``name==version``, extras
            allowed) installed at start. Templated.
        codeartifact_owner: AWS account ID that owns the CodeArtifact domain.
        codeartifact_domain: CodeArtifact domain.
        codeartifact_repo: CodeArtifact repository within the domain.
        codeartifact_region: AWS region of the CodeArtifact domain.
        target_container_name: Container whose override is filled in. It must
            have an entry in ``overrides["containerOverrides"]``.
        kwargs: Passed on to ``EcsRunTaskOperator``.

    Raises:
        ValueError: If `cli_entrypoint` is not a bare script name. When the
            task launches, also if `target_container_name` has no override.
        AirflowFailException: From `execute`, if `python_packages` is empty or
            has a requirement that is not an exact pin. No ECS task is started
            and the Airflow task is not retried.
    """

    template_fields: Sequence[str] = (
        *_CodeArtifactPipIndexUrlEcsOperator.template_fields,
        "python_packages",
    )

    def __init__(
        self,
        *,
        cli_entrypoint: str,
        python_packages: str,
        codeartifact_owner: str,
        codeartifact_domain: str = "overture-pypi",
        codeartifact_repo: str = "overture",
        codeartifact_region: str = "us-west-2",
        target_container_name: str = _CONTAINER_NAME,
        **kwargs: Any,
    ) -> None:
        if not _CLI_ENTRYPOINT.fullmatch(cli_entrypoint):
            raise ValueError(
                f"cli_entrypoint={cli_entrypoint!r} must be one console script name "
                "(no paths or arguments)"
            )
        super().__init__(
            codeartifact_domain=codeartifact_domain,
            codeartifact_owner=codeartifact_owner,
            codeartifact_repo=codeartifact_repo,
            codeartifact_region=codeartifact_region,
            target_container_name=target_container_name,
            **kwargs,
        )
        self.cli_entrypoint = cli_entrypoint
        self.python_packages = python_packages

    def _pinned_packages(self) -> str:
        packages = str(self.python_packages or "").split()
        if not packages or not all(_EXACT_PIN.fullmatch(p) for p in packages):
            raise AirflowFailException(
                "python_packages must be one or more exact pins of the form "
                f"name==version; got {self.python_packages!r}"
            )
        return " ".join(packages)

    @override
    def execute(self, context: Context) -> Any:
        """Check `python_packages`, then run the ECS task.

        Args:
            context: Airflow task context, passed through to the parent.

        Returns:
            Whatever ``EcsRunTaskOperator.execute`` returns.
        """
        self._pinned_packages()
        return super().execute(context)

    @override
    def _start_task(self) -> Any:
        container = self._target_container()
        runner_env = {
            "CLI_ENTRYPOINT": self.cli_entrypoint,
            "PYTHON_PACKAGES": self._pinned_packages(),
        }
        container["environment"] = [
            *(
                env
                for env in container.get("environment", [])
                if env["name"] not in runner_env
            ),
            *({"name": name, "value": value} for name, value in runner_env.items()),
        ]
        if isinstance(container.get("command"), list):
            container["command"] = [
                json.dumps(arg) if isinstance(arg, (dict, list)) else str(arg)
                for arg in container["command"]
            ]
        return super()._start_task()


def serverless_python_task_group(
    group_id: str,
    *,
    module_name: str | None = None,
    class_name: str | None = None,
    cli_entrypoint: str | None = None,
    cli_args: "Sequence[str] | None" = None,
    python_packages: str,
    task_role_arn: str,
    network_config: dict[str, Any],
    image_uri: str,
    codeartifact_owner: str,
    ecs_task_builder_factory: "Callable[..., EcsTaskBuilderLike]",
    parameters: str = "{}",
    size: Literal["xs", "s", "m", "l"] | None = None,
    cpu: str | None = None,
    memory: str | None = None,
    ephemeral_storage_gib: int = 21,
    retries: int = 0,
    job_name: str = "",
    region: str = "us-west-2",
    log_region: str | None = None,
    ecs_cluster: str = _DEFAULT_ECS_CLUSTER,
    log_group: str = _DEFAULT_LOG_GROUP,
    codeartifact_domain: str = "overture-pypi",
    codeartifact_repo: str = "overture",
    output_path: str | None = None,
    reattach: bool = True,
) -> TaskGroup:
    """Run a Python job on the AWS ECS Fargate serverless backend.

    The pip-install flavor of :func:`fargate_task_group`: it layers the runner
    contract (``PYTHON_PACKAGES`` plus a CodeArtifact-minted
    ``PIP_INDEX_URL``) on top of the generic Fargate lifecycle, in one of two
    dispatch modes:

    - **Job class:** set ``module_name`` and ``class_name``. Callers implement
      a class exposing ``run(params: str) -> None`` -- typically a
      ``ServerlessPythonJob`` subclass, but any object with that shape works.
      The class is cloud-agnostic; only this factory ties the invocation to
      Fargate.
    - **Console script:** set ``cli_entrypoint`` to run a script the package
      already installs, via :class:`PythonCliRunTaskOperator`.

    Args:
        group_id: Airflow task group ID shown in the UI.
        module_name: Dotted Python module containing the job class,
            e.g. ``"overture_addresses.collect"``.
        class_name: Name of the class to instantiate, e.g. ``"CollectionJob"``.
        cli_entrypoint: Console script name, e.g. ``"placeeval"``. Replaces
            ``module_name``, ``class_name`` and ``parameters``. Needs
            ``runner-python`` 1.2.0 or later.
        cli_args: Arguments for ``cli_entrypoint``, without the script name.
            Each item is templated.
        python_packages: Space-separated pip specs installed at run time. With
            ``cli_entrypoint``, each must be an exact ``name==version`` pin,
            checked before the ECS task starts.
        task_role_arn: Full ARN of the IAM role used as both ``taskRoleArn``
            and ``executionRoleArn``. Required -- resolve it (e.g. from an
            IAM role name via STS) before calling in; this module has no
            opinion on how role names map to ARNs in your account.
        network_config: ECS ``networkConfiguration`` dict (subnets, security
            groups, ``assignPublicIp``) as accepted by the ECS ``RunTask``
            API. Required -- resolve it from wherever your deployment stores
            VPC/subnet/security-group configuration before calling in.
        image_uri: Fully resolved runner container image URI (registry,
            repository, and tag). Required -- build it however your
            deployment maps environments/versions to image tags (e.g. via an
            ECR-URI builder keyed by account and region) before calling in.
        ecs_task_builder_factory: Callable with the same call signature as
            ``EcsTaskBuilder.__init__`` (``family``, ``container_definitions``,
            ``role_arn``, ``network_configuration``, ``cpu``, ``memory``,
            ``ephemeral_storage_gib``, ``cluster``, ``awslogs_group``,
            ``awslogs_region``, ``launch_type``, ``network_mode``,
            ``output_path``) that returns an object satisfying
            :class:`EcsTaskBuilderLike` (``register()``/``run()``/``teardown()``).
            Required -- pass your deployment's ECS task-definition builder
            (e.g. Overture's internal ``EcsTaskBuilder``); this module never
            constructs ECS task definitions on its own.
        parameters: JSON string forwarded to ``cls().run(params)``.
        size: T-shirt preset. ``xs`` (default) covers streaming I/O, API
            calls, and lightweight transforms. Presets:

            +------+-----------+------------+-----------+---------+
            | size | CPU units | Memory MiB | real vCPU | RAM     |
            +======+===========+============+===========+=========+
            | xs   | 256       | 512        | 0.25      | 0.5 GB  |
            | s    | 512       | 1024       | 0.5       | 1 GB    |
            | m    | 1024      | 2048       | 1         | 2 GB    |
            | l    | 2048      | 4096       | 2         | 4 GB    |
            +------+-----------+------------+-----------+---------+

            If ``l`` is not enough, pass ``cpu``/``memory`` explicitly.
        cpu: Escape hatch for exact Fargate CPU units. Set together with
            ``memory``.
        memory: Escape hatch for exact Fargate memory MiB. Must form a valid
            Fargate combo with ``cpu``; the wrapper validates at parse time.
            Mutually exclusive with ``size``.
        ephemeral_storage_gib: Fargate ephemeral storage in GiB (minimum 21
            when set explicitly, max 200).
        retries: Airflow-level retries on the ECS run task.
        job_name: Optional display suffix appended to the task definition
            family name in the ECS console.
        region: AWS region for Fargate, ECS, and CodeArtifact.
        log_region: AWS region for CloudWatch Logs. Defaults to ``region`` --
            override when logs live in a different region than compute.
        ecs_cluster: ECS cluster name. Defaults to Overture's reference
            runner cluster (``"overture-python-runner"``); override for any
            other deployment.
        log_group: CloudWatch Logs group for the task's container logs.
            Defaults to Overture's reference runner log group; override for
            any other deployment.
        codeartifact_owner: AWS account ID that owns the CodeArtifact domain.
            Required -- there is deliberately no default, so a caller cannot
            silently install from a stale account's index.
        codeartifact_domain: CodeArtifact domain. This backend fetches an auth
            token and assembles a ``PIP_INDEX_URL`` before invoking the runner;
            the container itself is not CodeArtifact-aware.
        codeartifact_repo: CodeArtifact repository within the domain.
        output_path: Forwarded to ``ecs_task_builder_factory`` so an
            injected builder can record container image provenance; this
            module does not interpret it itself.
        reattach: Passed to the run operator. When ``True`` (default), a
            retry or rerun of the Airflow task first looks for an ECS task
            already launched for the same task instance (matched by
            ``startedBy``) and reattaches to it instead of launching a
            duplicate container. A fresh launch still mints a new
            CodeArtifact token; a reattach does not need one.

    Raises:
        ValueError: If neither or both dispatch modes are set, `cli_args` is
            set without `cli_entrypoint`, or `cli_entrypoint` is not a bare
            script name.
    """
    codeartifact: dict[str, Any] = {
        "codeartifact_domain": codeartifact_domain,
        "codeartifact_owner": codeartifact_owner,
        "codeartifact_repo": codeartifact_repo,
        "codeartifact_region": region,
        "target_container_name": _CONTAINER_NAME,
    }
    environment: dict[str, str] | None = None
    build_run_operator: Callable[..., EcsRunTaskOperator]

    if cli_entrypoint is None:
        if module_name is None or class_name is None:
            raise ValueError(
                "Set `module_name` and `class_name`, or set `cli_entrypoint`."
            )
        if cli_args is not None:
            raise ValueError("`cli_args` requires `cli_entrypoint`.")
        dispatch_name = (module_name, class_name)
        environment = {
            "MODULE_NAME": module_name,
            "CLASS_NAME": class_name,
            "PYTHON_PACKAGES": python_packages,
            "PARAMS": parameters,
        }

        def build_run_operator(**kwargs: Any) -> EcsRunTaskOperator:
            return _CodeArtifactPipIndexUrlEcsOperator(**codeartifact, **kwargs)

    else:
        if module_name is not None or class_name is not None or parameters != "{}":
            raise ValueError(
                "`cli_entrypoint` replaces `module_name`, `class_name` and "
                "`parameters`; pass arguments in `cli_args`."
            )
        dispatch_name = (cli_entrypoint,)

        def build_run_operator(**kwargs: Any) -> EcsRunTaskOperator:
            return PythonCliRunTaskOperator(
                cli_entrypoint=cli_entrypoint,
                python_packages=python_packages,
                **codeartifact,
                **kwargs,
            )

    family_suffix = "-".join(
        part.replace(".", "-") for part in (*dispatch_name, job_name) if part
    )
    family = f"serverless-python-{family_suffix}"

    return fargate_task_group(
        group_id,
        family=family,
        image_uri=image_uri,
        task_role_arn=task_role_arn,
        network_config=network_config,
        ecs_task_builder_factory=ecs_task_builder_factory,
        command=cli_args,
        environment=environment,
        size=size,
        cpu=cpu,
        memory=memory,
        ephemeral_storage_gib=ephemeral_storage_gib,
        retries=retries,
        region=region,
        log_region=log_region,
        ecs_cluster=ecs_cluster,
        log_group=log_group,
        container_name=_CONTAINER_NAME,
        awslogs_stream_prefix=f"serverless-python/{group_id}",
        output_path=output_path,
        run_operator_factory=build_run_operator,
        reattach=reattach,
    )


__all__ = [
    "fargate_task_group",
    "serverless_python_task_group",
    "PythonCliRunTaskOperator",
    "EcsTaskBuilderLike",
]

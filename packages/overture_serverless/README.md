# overture-serverless

[![PyPI](https://img.shields.io/pypi/v/overture-serverless.svg)](https://pypi.org/project/overture-serverless/)
[![Python versions](https://img.shields.io/pypi/pyversions/overture-serverless.svg)](https://pypi.org/project/overture-serverless/)

Base class for portable, framework-agnostic "job" classes, plus the Airflow-facing backends that launch them. A published package that gets installed at run time wherever a job actually executes, and provides the contract your job subclasses.

Documentation: <https://labs.overturemaps.org/overture-core/overture_serverless/>

The base install has no dependencies, because `ServerlessPythonJob` runs inside the job container. The AWS ECS Fargate backend, `backends.fargate`, needs the `fargate` extra (`pip install 'overture-serverless[fargate]'`), which pulls in `apache-airflow` and `apache-airflow-providers-amazon`.

## Writing a job

```python
from overture_serverless.job import ServerlessPythonJob


class CollectionJob(ServerlessPythonJob):
    def execute_job(self) -> None:
        path = self.get_param("input_path")
        self.log(f"Processing {path}")
        # ... your logic
```

## Testing locally

```bash
cd packages/overture_serverless
uv run python -c "
from overture_serverless.job import ServerlessPythonJob

class ExampleJob(ServerlessPythonJob):
    def execute_job(self) -> None:
        self.log(self.get_param('input_path'))

ExampleJob().run('{\"input_path\": \"s3://...\"}')
"
```

## Launching a job on Fargate

`serverless_python_task_group` builds an Airflow `TaskGroup` that provisions an ECS Fargate task, runs your job's runner container, and tears the task definition down afterward. It has no opinion on your AWS account's VPC layout, IAM roles, or container registry — you resolve those and pass them in:

```python
from overture_serverless.backends.fargate import serverless_python_task_group

collect = serverless_python_task_group(
    group_id="collection_job",
    module_name="overture_addresses.collect",
    class_name="CollectionJob",
    python_packages="overture-addresses==1.2.3",
    task_role_arn=my_resolved_role_arn,  # e.g. via STS in your own DAG code
    network_config=my_ecs_network_config,  # ECS `networkConfiguration` dict
    image_uri=my_resolved_runner_image_uri,  # e.g. from your own ECR-URI builder
    codeartifact_owner="123456789012",  # AWS account that owns your CodeArtifact domain
    ecs_task_builder_factory=MyEcsTaskBuilder,  # your register/run/teardown builder
)
```

See the `serverless_python_task_group` docstring for the full parameter list (sizing presets, CodeArtifact coordinates, retries, etc.).

## Running a console script on Fargate

`runner-python` 1.2.0 and later can run a script your package already installs, with no job class. Pass `cli_entrypoint` and `cli_args` in place of `module_name` and `class_name`, and pin every requirement with `==`:

```python
stats = serverless_python_task_group(
    group_id="stats",
    cli_entrypoint="placeeval",
    cli_args=["stats", "generate"],  # without the script name
    python_packages="overture-evals=={{ params.evals_version }}",
    task_role_arn=my_resolved_role_arn,
    network_config=my_ecs_network_config,
    image_uri=my_resolved_runner_python_image_uri,
    codeartifact_owner="123456789012",
    ecs_task_builder_factory=MyEcsTaskBuilder,
)
```

An empty or unpinned `python_packages` fails the run task before an ECS task starts.

To run several commands on one task definition, use `PythonCliRunTaskOperator` as your builder's run operator. It takes the `EcsRunTaskOperator` arguments plus the runner's, and each run passes its arguments in the `command` override, which is templated and can come from XCom:

```python
from functools import partial

from overture_serverless.backends.fargate import PythonCliRunTaskOperator

run_operator = partial(
    PythonCliRunTaskOperator,
    cli_entrypoint="placeeval",
    python_packages="overture-evals=={{ params.evals_version }}",
    codeartifact_owner="123456789012",
    target_container_name="placeeval",
)

run_stats = run_operator(
    task_id="stats",
    cluster="my-cluster",
    task_definition=str(register.output),
    launch_type="FARGATE",
    network_configuration=my_ecs_network_config,
    overrides={
        "containerOverrides": [
            {"name": "placeeval", "command": resolve_args.output},
        ]
    },
)
```

## Launching any container on Fargate

If your image is pre-baked and doesn't need the pip-install runner contract (e.g. it's invoked by subcommand), use the generic lifecycle layer directly. It owns the same register → run → teardown scaffolding and CPU/memory sizing validation, but takes a plain image + command/environment:

```python
from overture_serverless.backends.fargate import fargate_task_group

diff = fargate_task_group(
    group_id="bundle_diff",
    family="bundle-diff",  # ECS task-definition family name
    image_uri=my_resolved_image_uri,
    command=["diff", "--bundle", "s3://..."],  # optional containerOverrides command
    environment={"LOG_LEVEL": "info"},  # optional env vars
    task_role_arn=my_resolved_role_arn,
    network_config=my_ecs_network_config,
    ecs_task_builder_factory=MyEcsTaskBuilder,
)
```

`serverless_python_task_group` is a thin wrapper over this construct.

## Publishing

See [`PACKAGE_VERSIONING.md`](https://github.com/OvertureMaps/overture-core/blob/main/PACKAGE_VERSIONING.md) for how a version bump here turns into a PyPI release.

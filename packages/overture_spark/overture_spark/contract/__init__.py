"""Declare the config, input and output parameters a Spark job accepts.

A ``JobContract`` lists a job's parameters with their role, type, default and
whether they are required. Set it as ``CONTRACT`` on a ``SparkSedonaJob``
subclass and ``run()`` validates parameters before the job starts, so Airflow
DAGs and local test scenarios invoke the job through the same checked
interface:

- ``config`` values determine results and are recorded.
- ``input`` values name data the job reads and can be bound to fixtures.
- ``output`` values name where the job writes and can be redirected.

Contracts export to plain data (``JobContract.to_dict``) and JSON Schema
(``JobContract.json_schema``). ``describe_job`` and
``python -m overture_spark.contract module:Class`` read a job's contract
without starting Spark. Nothing here imports pyspark.
"""

from overture_spark.contract.describe import describe_job, load_contract, main
from overture_spark.contract.model import (
    CONTRACT_VERSION,
    ROLES,
    TYPES,
    ContractValidationError,
    JobContract,
    ParamRole,
    ParamSpec,
    ParamType,
    config_param,
    input_param,
    is_unset,
    output_param,
)

__all__ = [
    "CONTRACT_VERSION",
    "ROLES",
    "TYPES",
    "ContractValidationError",
    "JobContract",
    "ParamRole",
    "ParamSpec",
    "ParamType",
    "config_param",
    "describe_job",
    "input_param",
    "is_unset",
    "load_contract",
    "main",
    "output_param",
]

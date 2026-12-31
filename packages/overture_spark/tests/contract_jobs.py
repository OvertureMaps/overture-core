"""Sample jobs that the contract describe and CLI tests import as module:Class."""

from typing_extensions import override

from overture_spark.contract import (
    JobContract,
    config_param,
    input_param,
    output_param,
)
from overture_spark.job import SparkSedonaJob


SAMPLE_CONTRACT = JobContract(
    input_param("input_path", kind="parquet", description="Features to read"),
    output_param("output_path", kind="parquet"),
    config_param("run_id"),
    config_param("limit", "integer", default=10),
    config_param("api_key", secret=True, default="s3cr3t-default"),
)


class ContractJob(SparkSedonaJob):
    CONTRACT = SAMPLE_CONTRACT

    @override
    def execute_job(self):
        pass


class PlainJob(SparkSedonaJob):
    @override
    def execute_job(self):
        pass


class WrongContractType:
    CONTRACT = {"run_id": "string"}


NOT_A_CLASS = 1

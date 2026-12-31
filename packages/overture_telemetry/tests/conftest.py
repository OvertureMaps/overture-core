import os
import sys
from collections.abc import Generator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TESTS_DIR = str(Path(__file__).parent)

# Ensure PySpark workers use the same Python as the test runner.
# This prevents mismatches when multiple Python versions are installed.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "spark" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.spark)


@pytest.fixture(scope="session")
def spark() -> "Generator[SparkSession, None, None]":
    """Plain SparkSession: telemetry tests need no geospatial functions."""
    from pyspark.sql import SparkSession

    spark_session = (
        SparkSession.builder.master("local[1]")
        .appName("overture-telemetry-tests")
        .config("spark.driver.memory", "1g")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.executorEnv.PYTHONPATH", TESTS_DIR)
        .getOrCreate()
    )
    yield spark_session
    spark_session.stop()

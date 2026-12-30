"""Import behavior of the package."""

import subprocess
import sys

import pytest

import overture_telemetry


def test_import_needs_no_pyspark_and_defers_the_violations_job():
    code = """
import sys

sys.modules["pyspark"] = None  # any pyspark import now raises
import overture_telemetry
import overture_telemetry.attribute_completeness_job
import overture_telemetry.corpus_load_telemetry_job
import overture_telemetry.matcher_telemetry_job
import overture_telemetry.writers

job_module = "overture_telemetry.entity_violations_update_job"
assert job_module not in sys.modules
overture_telemetry.EntityViolationsUpdateTelemetryJob
assert job_module in sys.modules
"""
    subprocess.run([sys.executable, "-c", code], check=True)


def test_lazy_exports_resolve():
    pytest.importorskip("pyspark")
    from overture_telemetry.entity_violations_update_job import (
        EntityViolationsUpdateTelemetryJob,
    )

    assert (
        overture_telemetry.EntityViolationsUpdateTelemetryJob
        is EntityViolationsUpdateTelemetryJob
    )
    assert overture_telemetry.METRIC_RECORD_SCHEMA.names[0] == "metric_id"


def test_unknown_attribute_raises():
    with pytest.raises(AttributeError, match="no attribute 'nope'"):
        overture_telemetry.nope

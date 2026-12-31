"""Tests for the Entity Violations Update telemetry wrapper."""

from unittest.mock import MagicMock, patch

import pytest
from overture_spark.job import MissingParameterError

from overture_telemetry.entity_violations_update_job import (
    EntityViolationsUpdateTelemetryJob,
)


def test_wrapper_emits_core_violation_count_metrics():
    job = EntityViolationsUpdateTelemetryJob()
    job.spark = MagicMock()
    job.result.params = {
        "stage": "feed_ingest",
        "snapshot": "20261013T000000",
        "theme": "buildings",
        "metrics_path": "s3://test/metrics",
    }
    counts = MagicMock()
    job.violation_count_metrics = counts

    with (
        patch(
            "overture_spark.entity_violations.update.EntityViolationsUpdate.execute_job"
        ) as core_execute,
        patch(
            "overture_telemetry.entity_violations_update_job.TelemetryEmitter"
        ) as emitter_class,
    ):
        job.execute_job()

    core_execute.assert_called_once_with()
    emitter_class.assert_called_once_with(
        spark=job.spark,
        stage="feed_ingest",
        snapshot="20261013T000000",
        theme="buildings",
        metrics_path="s3a://test/metrics",
    )
    emitter_class.return_value.record_dataframe.assert_called_once_with(counts)


@pytest.mark.parametrize("missing", ["stage", "snapshot"])
def test_missing_params_prevent_core_mutation(missing):
    job = EntityViolationsUpdateTelemetryJob()
    job.spark = MagicMock()
    job.result.params = {
        "stage": "feed_ingest",
        "snapshot": "20261013T000000",
    }
    job.result.params.pop(missing)

    with (
        patch(
            "overture_spark.entity_violations.update.EntityViolationsUpdate.execute_job"
        ) as core_execute,
        patch(
            "overture_telemetry.entity_violations_update_job.TelemetryEmitter"
        ) as emitter_class,
        pytest.raises(MissingParameterError),
    ):
        job.execute_job()

    core_execute.assert_not_called()
    emitter_class.assert_not_called()

"""Unified telemetry and metrics recording for Overture pipelines.

Provides a single interface for recording pipeline metrics across all stages
(feed_ingest, matching, corpus_load, merge, theme_promote) with pluggable
storage backends.
"""

from typing import TYPE_CHECKING

from overture_telemetry.emitter import TelemetryEmitter
from overture_telemetry.record import MetricRecord

if TYPE_CHECKING:
    from overture_telemetry.entity_violations_update_job import (
        EntityViolationsUpdateTelemetryJob,
    )
    from overture_telemetry.record import METRIC_RECORD_SCHEMA

__all__ = [
    "MetricRecord",
    "METRIC_RECORD_SCHEMA",
    "TelemetryEmitter",
    "EntityViolationsUpdateTelemetryJob",
]


def __getattr__(name: str) -> object:
    """Load the exports that need extra imports on first access (PEP 562)."""
    if name == "METRIC_RECORD_SCHEMA":
        # Building the schema imports pyspark.
        from overture_telemetry import record

        return record.METRIC_RECORD_SCHEMA
    if name == "EntityViolationsUpdateTelemetryJob":
        from overture_telemetry.entity_violations_update_job import (
            EntityViolationsUpdateTelemetryJob,
        )

        return EntityViolationsUpdateTelemetryJob
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

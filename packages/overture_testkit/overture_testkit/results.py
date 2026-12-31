"""Results of scenario runs, their text summaries and the JSON report."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from overture_testkit.golden import GoldenDiff

REPORT_VERSION = 1
"""Version of the JSON report format."""

ScenarioStatus = Literal["passed", "updated", "mismatch", "failed", "error"]
"""Outcome of a scenario: ``error`` means it could not run (invalid scenario
or fixture, or a broken environment); ``failed`` means a stage failed or the
run touched the network."""

ErrorKind = Literal[
    "scenario", "fixture", "setup", "stage", "golden", "network", "internal"
]
"""What kind of problem stopped a scenario."""

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_INVALID = 2
EXIT_SETUP = 3


@dataclass
class StageResult:
    """Outcome of one stage.

    Attributes:
        id: The stage id.
        job: The stage's ``module:Class``.
        seconds: Wall-clock time of ``run(params)``.
        status: ``passed`` or ``failed``.
        params: The resolved parameters the job ran with.
        error: Why the stage failed.
        log: The tail of what the job printed, kept when it failed.
    """

    id: str
    job: str
    seconds: float = 0.0
    status: Literal["passed", "failed"] = "passed"
    params: dict[str, object] = field(default_factory=dict)
    error: str | None = None
    log: str = ""

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        return {
            "id": self.id,
            "job": self.job,
            "seconds": round(self.seconds, 3),
            "status": self.status,
            "params": self.params,
            "error": self.error,
        }


OutputStatus = Literal["matched", "mismatch", "created", "updated", "unchanged"]


@dataclass
class OutputResult:
    """Outcome of comparing (or updating) one expected output.

    Attributes:
        name: The output name.
        uri: Where the job wrote it.
        rows: Rows in the output.
        seconds: Time to read, normalize and compare it.
        status: ``matched`` or ``mismatch``; in update mode ``created``,
            ``updated`` or ``unchanged``.
        diff: Differences from the goldens, when there were goldens.
    """

    name: str
    uri: str
    rows: int
    seconds: float
    status: OutputStatus
    diff: GoldenDiff | None = None

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        return {
            "name": self.name,
            "uri": self.uri,
            "rows": self.rows,
            "seconds": round(self.seconds, 3),
            "status": self.status,
            "diff": self.diff.to_dict() if self.diff is not None else None,
        }


@dataclass
class ScenarioResult:
    """Outcome of one scenario.

    Attributes:
        name: Scenario name, or the file name if it could not be loaded.
        path: The scenario file.
        storage: Storage mode used.
        status: The outcome.
        seconds: Wall-clock time of the whole scenario.
        setup_seconds: Time to validate and stage fixtures and start storage.
        session_seconds: Time to get the Spark session, including starting
            it the first time.
        session_source: Where the session came from: ``explicit``,
            ``active`` or ``built``.
        stages: Stage outcomes, in run order.
        outputs: Output outcomes.
        error: Why the scenario did not pass, when it did not.
        error_kind: What kind of problem stopped it.
        blocked: Non-loopback addresses the socket guard refused.
        run_dir: The kept run directory, when outputs were kept.
        warnings: Things that may make the result differ between machines.
        exception: The exception that stopped the scenario, if any; not part
            of the JSON report.
    """

    name: str
    path: str
    storage: str
    status: ScenarioStatus = "passed"
    seconds: float = 0.0
    setup_seconds: float = 0.0
    session_seconds: float = 0.0
    session_source: str | None = None
    stages: list[StageResult] = field(default_factory=list)
    outputs: list[OutputResult] = field(default_factory=list)
    error: str | None = None
    error_kind: ErrorKind | None = None
    blocked: list[str] = field(default_factory=list)
    run_dir: str | None = None
    warnings: list[str] = field(default_factory=list)
    exception: Exception | None = field(default=None, repr=False, compare=False)

    @property
    def ok(self) -> bool:
        """Whether the scenario passed or only updated goldens."""
        return self.status in ("passed", "updated")

    def summary(self, limit: int = 10, details: bool = True) -> str:
        """Readable multi-line summary with timings.

        Args:
            limit: Rows shown per category in output diffs.
            details: Include diffs, the error and blocked connections.
        """
        label = {
            "passed": "PASS",
            "updated": "UPDATED",
            "mismatch": "MISMATCH",
            "failed": "FAIL",
            "error": "ERROR",
        }[self.status]
        session = (
            f"session {self.session_seconds:.2f}s {self.session_source}"
            if self.session_source
            else "no session"
        )
        lines = [
            f"{label} {self.name} [{self.storage}] {self.seconds:.2f}s "
            f"({session}, setup {self.setup_seconds:.2f}s)"
        ]
        for stage in self.stages:
            lines.append(
                f"  stage {stage.id} {stage.job} {stage.seconds:.2f}s {stage.status}"
            )
        for output in self.outputs:
            lines.append(
                f"  output {output.name} {output.status} {output.rows} rows {output.seconds:.2f}s"
            )
            if details and output.diff is not None and not output.diff.matches:
                lines.extend(
                    "    " + line for line in output.diff.summary(limit).splitlines()
                )
        if details and self.error:
            lines.extend("  " + line for line in self.error.splitlines())
        if details and self.blocked:
            lines.append(f"  blocked network connections: {', '.join(self.blocked)}")
        lines.extend(f"  warning: {warning}" for warning in self.warnings)
        if self.run_dir:
            lines.append(f"  kept run directory: {self.run_dir}")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        return {
            "name": self.name,
            "path": self.path,
            "storage": self.storage,
            "status": self.status,
            "seconds": round(self.seconds, 3),
            "setup_seconds": round(self.setup_seconds, 3),
            "session_seconds": round(self.session_seconds, 3),
            "session_source": self.session_source,
            "stages": [stage.to_dict() for stage in self.stages],
            "outputs": [output.to_dict() for output in self.outputs],
            "error": self.error,
            "error_kind": self.error_kind,
            "blocked": self.blocked,
            "warnings": self.warnings,
            "run_dir": self.run_dir,
        }


@dataclass
class RunReport:
    """Outcome of a run of several scenarios.

    Attributes:
        scenarios: Scenario outcomes, in run order.
        update: Whether goldens were being updated.
        seconds: Wall-clock time of the whole run.
    """

    scenarios: list[ScenarioResult] = field(default_factory=list)
    update: bool = False
    seconds: float = 0.0

    @property
    def ok(self) -> bool:
        """Whether every scenario passed or updated."""
        return all(result.ok for result in self.scenarios)

    @property
    def exit_code(self) -> int:
        """Process exit code: 0 if ok, 3 for a broken environment, 2 for an
        invalid scenario or fixture, otherwise 1."""
        kinds = {result.error_kind for result in self.scenarios if not result.ok}
        if not kinds:
            return EXIT_OK
        if "setup" in kinds:
            return EXIT_SETUP
        if kinds & {"scenario", "fixture"}:
            return EXIT_INVALID
        return EXIT_FAILED

    def counts(self) -> dict[str, int]:
        """Number of scenarios by status."""
        counts: dict[str, int] = {}
        for result in self.scenarios:
            counts[result.status] = counts.get(result.status, 0) + 1
        return counts

    def summary_line(self) -> str:
        """One line with the scenario counts and total time."""
        counts = ", ".join(
            f"{count} {status}" for status, count in sorted(self.counts().items())
        )
        return f"litmus: {counts or 'no scenarios'} in {self.seconds:.2f}s"

    def to_dict(self) -> dict[str, object]:
        """A JSON-serializable form."""
        return {
            "version": REPORT_VERSION,
            "ok": self.ok,
            "update": self.update,
            "seconds": round(self.seconds, 3),
            "counts": self.counts(),
            "scenarios": [result.to_dict() for result in self.scenarios],
        }

    def write_json(self, path: Path) -> None:
        """Write the report as indented JSON, creating parent directories."""
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(self.to_dict(), indent=2, sort_keys=True, ensure_ascii=False)
            + "\n",
            encoding="utf-8",
        )

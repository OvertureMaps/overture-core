"""Exceptions raised by the testkit.

Every error the testkit raises on purpose derives from ``LitmusError``, so a
caller can tell a broken scenario, fixture or environment from a bug in the
job under test.
"""

from __future__ import annotations

from pathlib import Path


class LitmusError(Exception):
    """Base class for errors raised by the testkit."""


class ScenarioError(LitmusError):
    """A scenario file is invalid.

    Attributes:
        path: The scenario file.
        field: Dotted path of the offending field, or ``""`` for the whole file.
        detail: What is wrong with the field.
    """

    def __init__(self, path: Path | str, field: str, detail: str) -> None:
        self.path = str(path)
        self.field = field
        self.detail = detail
        location = f"{self.path}: {field}" if field else self.path
        super().__init__(f"{location}: {detail}")


class FixtureError(LitmusError):
    """A fixture is missing, lacks provenance metadata, or is too large."""


class GoldenError(LitmusError):
    """An output cannot be compared with its goldens.

    Raised for a missing golden, an output over the row cap, duplicate key
    values, or expectation columns the output does not have.
    """


class SetupError(LitmusError):
    """Java, Spark, Sedona or the cached JVM dependencies are unavailable."""


class ExtractError(LitmusError):
    """A fixture extraction request or its result is invalid.

    Raised for an unpinned or floating source, an invalid area, an
    unacknowledged licence, a selection over a row limit, or a fixture
    directory that cannot be written.
    """


class SourceChangedError(ExtractError):
    """A fixture's source no longer matches what was recorded when it was extracted."""


class EngineError(LitmusError):
    """The extraction engine cannot read the source.

    Raised when the ``extract`` extra is missing, credentials or the profile
    are unavailable, access is denied, or a query fails.
    """


class StageFailedError(LitmusError):
    """A stage's job returned an unsuccessful result or could not be run.

    The job's original exception, when there is one, is chained as
    ``__cause__``.

    Attributes:
        stage_id: The failed stage.
        job: The stage's ``module:Class`` reference.
        traceback_lines: The job's formatted traceback, if it reported one.
        log: The tail of what the job printed while it ran.
    """

    def __init__(
        self,
        stage_id: str,
        job: str,
        reason: str,
        traceback_lines: list[str] | None = None,
        log: str = "",
    ) -> None:
        self.stage_id = stage_id
        self.job = job
        self.traceback_lines = list(traceback_lines or [])
        self.log = log
        super().__init__(f"stage '{stage_id}' ({job}) failed: {reason}")


class NetworkBlockedError(ConnectionRefusedError, LitmusError):
    """The socket guard refused a connection to a non-loopback address.

    Attributes:
        address: The address the code tried to reach.
    """

    def __init__(self, address: str) -> None:
        self.address = address
        super().__init__(
            f"Litmus blocked a network connection to {address}: scenario runs "
            "may only reach loopback addresses. Bind inputs with fixture: and "
            "outputs with output:, and use `storage: s3` for jobs that need S3."
        )

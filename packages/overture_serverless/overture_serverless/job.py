"""Lightweight base class for a portable "serverless job" contract.

Subclass and implement ``execute_job()``; a runner (container, script, cron
job, whatever) instantiates the subclass and calls ``run()``.

Plain Python by design — no cloud SDKs, no framework dependencies. The same
subclass runs identically on any backend or on a developer laptop for local
iteration.
"""

import json
from abc import ABC, abstractmethod
from typing import Any


class ServerlessPythonJob(ABC):
    """Base class for a job that runs with JSON parameters on any backend."""

    def __init__(self) -> None:
        self._params: dict[str, Any] = {}

    def run(self, params: "str | dict[str, Any]" = "{}") -> None:
        """Load the parameters and call `execute_job`.

        Args:
            params: A dict, or a JSON string that decodes to an object.

        Raises:
            json.JSONDecodeError: If the string is not valid JSON.
            TypeError: If the parameters are not an object.
        """
        print(f"Starting job {self.__class__.__name__}")
        self._params = json.loads(params) if isinstance(params, str) else params
        if not isinstance(self._params, dict):
            raise TypeError(
                f"params must decode to a JSON object/dict, got {type(self._params).__name__}"
            )
        print(f"Received params: {sorted(self._params.keys())}")
        self.execute_job()
        print(f"Job {self.__class__.__name__} completed successfully")

    def get_param(
        self, name: str, default: Any = None, is_required: bool = True
    ) -> Any:
        """Return a job parameter.

        String values are stripped, and a blank string counts as unset.

        Args:
            name: Parameter name.
            default: Value used for a missing key, or returned for an unset
                optional parameter.
            is_required: Raise if the selected value is unset. Explicit null or
                blank values raise even when a non-blank default is supplied.

        Raises:
            ValueError: If the parameter is required and unset.
        """
        value = self._params.get(name, default)
        if isinstance(value, str):
            value = value.strip() or None
        if is_required and value is None:
            raise ValueError(f"Missing required parameter: {name}")
        return default if value is None else value

    def log(self, msg: str) -> None:
        """Print *msg* to stdout."""
        print(msg)

    @abstractmethod
    def execute_job(self) -> None:
        """Run the job's logic. Subclasses implement this."""
        ...

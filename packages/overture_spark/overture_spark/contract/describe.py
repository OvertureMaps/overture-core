"""Read a job's contract without starting Spark, from Python or the command line.

```bash
python -m overture_spark.contract overture_places.places_merge:PlacesMergeJob
python -m overture_spark.contract --json-schema mypkg.jobs:CollectionJob
```
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from importlib import import_module

from overture_spark.contract.model import JobContract


def _split_target(target: str) -> tuple[str, str]:
    module_name, sep, class_name = target.partition(":")
    if not sep or not module_name or not class_name or ":" in class_name:
        raise ValueError(f"Expected 'module:Class', got {target!r}")
    return module_name, class_name


def load_contract(target: str) -> JobContract | None:
    """Import a job class and return its ``CONTRACT``.

    The job's module is imported, so its module-level code runs, but no Spark
    session is created.

    Args:
        target: The job class as ``module:Class``, for example
            ``overture_places.places_merge:PlacesMergeJob``.

    Returns:
        The class's contract, or None if it declares none.

    Raises:
        ValueError: If ``target`` is not ``module:Class``.
        ImportError: If the module cannot be imported.
        LookupError: If the module has no attribute named ``Class``.
        TypeError: If the attribute is not a class, or its ``CONTRACT`` is
            set but is not a ``JobContract``.
    """
    module_name, class_name = _split_target(target)
    module = import_module(module_name)
    job_class: object = getattr(module, class_name, None)
    if job_class is None:
        raise LookupError(f"Module '{module_name}' has no attribute '{class_name}'")
    if not isinstance(job_class, type):
        raise TypeError(f"{target} is not a class")
    contract: object = getattr(job_class, "CONTRACT", None)
    if contract is None:
        return None
    if not isinstance(contract, JobContract):
        raise TypeError(
            f"{target}.CONTRACT must be a JobContract, got {type(contract).__name__}"
        )
    return contract


def describe_job(target: str) -> dict[str, object]:
    """Return a job's contract as JSON-serializable plain data.

    Args:
        target: The job class as ``module:Class``.

    Returns:
        ``{"job": target, "contract": ...}``, where ``contract`` is
        ``JobContract.to_dict()``, or None if the class declares no contract.

    Raises:
        ValueError: If ``target`` is not ``module:Class``.
        ImportError: If the module cannot be imported.
        LookupError: If the module has no attribute named ``Class``.
        TypeError: If the attribute is not a class or its ``CONTRACT`` is
            not a ``JobContract``.
    """
    contract = load_contract(target)
    return {
        "job": target,
        "contract": None if contract is None else contract.to_dict(),
    }


def main(argv: Sequence[str] | None = None) -> int:
    """Print a job's contract as JSON; the entry point of ``python -m overture_spark.contract``.

    Prints ``describe_job`` output, or with ``--json-schema`` the contract's
    JSON Schema, which fails when the job declares no contract.

    Args:
        argv: Command-line arguments; ``sys.argv[1:]`` when None.

    Returns:
        0 on success, 1 when the job or its contract cannot be loaded.
    """
    parser = argparse.ArgumentParser(
        prog="python -m overture_spark.contract",
        description="Print a Spark job's parameter contract as JSON without "
        "starting Spark.",
    )
    parser.add_argument(
        "job", metavar="module:Class", help="the job class, as module:Class"
    )
    parser.add_argument(
        "--json-schema",
        action="store_true",
        help="print a JSON Schema (2020-12) instead; fails if the job declares "
        "no contract",
    )
    args = parser.parse_args(argv)
    target = str(args.job)
    data: dict[str, object]
    try:
        if args.json_schema:
            contract = load_contract(target)
            if contract is None:
                raise LookupError(f"{target} declares no CONTRACT")
            data = contract.json_schema(title=target)
        else:
            data = describe_job(target)
    except (ImportError, LookupError, TypeError, ValueError) as exc:
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(data, indent=2))
    return 0

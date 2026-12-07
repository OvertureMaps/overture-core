"""HTTP response helpers shared by the API clients."""

from collections.abc import Mapping

import requests


def raise_for_status(
    response: requests.Response,
    action: str,
    hints: Mapping[int, str] | None = None,
) -> None:
    """Raise if the request failed, keeping the error details the API returned.

    `requests.Response.raise_for_status` drops the body. This adds an RFC 7807
    problem's ``detail`` (or ``message`` or ``title``), its ``request_id``, and each
    entry of its ``errors`` (prefixed by its ``line``, ``key``, ``pointer`` or
    ``parameter``), or the start of a body that isn't a JSON object.

    Args:
        response: The response to check.
        action: What the request did, e.g. ``"Uploading tasks"``. The message
            starts with it.
        hints: Advice added to the message, by status code.

    Raises:
        requests.HTTPError: The response's status is 400 or above.
    """
    if response.ok:
        return
    try:
        problem = response.json()
    except ValueError:
        problem = None
    if not isinstance(problem, dict):
        problem = {"detail": response.text[:1000]}
    message = f"{action} failed: HTTP {response.status_code}"
    detail = problem.get("detail") or problem.get("message") or problem.get("title")
    if detail:
        message += f" {detail}"
    request_id = problem.get("request_id")
    if request_id:
        message += f" (request id {request_id})"
    errors = problem.get("errors")
    for error in errors if isinstance(errors, list) else []:
        if not isinstance(error, dict):
            continue
        where = " ".join(
            str(error[field])
            for field in ("line", "key", "pointer", "parameter")
            if error.get(field) is not None
        )
        message += f"\n  {where}: {error.get('message')}"
    hint = (hints or {}).get(response.status_code)
    if hint:
        message += f"\n{hint}"
    raise requests.HTTPError(message, response=response)

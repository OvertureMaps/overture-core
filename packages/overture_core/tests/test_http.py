"""Unit tests for ``overture_core.http``."""

import json

import pytest
import requests

from overture_core.http import raise_for_status


def _response(status: int, body: object) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = (
        body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    )
    return response


def test_raise_for_status_reports_problem_details() -> None:
    response = _response(
        422,
        {
            "detail": "2 invalid features",
            "request_id": "req-1",
            "errors": [
                {"line": 1, "key": "way/1@1", "message": "invalid geometry"},
                {"pointer": "/id", "message": "must be a string"},
                "unexpected",
            ],
        },
    )

    with pytest.raises(requests.HTTPError) as raised:
        raise_for_status(response, "Uploading", {403: "Check the token."})

    assert str(raised.value) == (
        "Uploading failed: HTTP 422 2 invalid features (request id req-1)"
        "\n  1 way/1@1: invalid geometry"
        "\n  /id: must be a string"
    )
    assert raised.value.response is response


def test_raise_for_status_adds_hint_for_status() -> None:
    response = _response(403, {"title": "Forbidden"})

    with pytest.raises(requests.HTTPError) as raised:
        raise_for_status(response, "Uploading", {403: "Check the token."})

    assert str(raised.value) == (
        "Uploading failed: HTTP 403 Forbidden\nCheck the token."
    )


@pytest.mark.parametrize("body", [b"<html>timeout</html>", b'"timeout"'])
def test_raise_for_status_reports_bodies_that_are_not_objects(body: bytes) -> None:
    with pytest.raises(requests.HTTPError, match="HTTP 524 .*timeout"):
        raise_for_status(_response(524, body), "Uploading")

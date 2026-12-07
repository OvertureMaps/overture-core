"""Unit tests for the API v3 task upload in ``overture_core.apis.maproulette``."""

import gzip
import json
import math
from unittest import mock

import pytest
import requests
from requests.adapters import HTTPAdapter
from shapely.geometry import MultiPoint, Point, mapping, shape

from overture_core.apis import maproulette
from overture_core.apis.maproulette import (
    MAX_PROPERTIES_BYTES,
    MapRouletteTaskUploader,
    ndjson_line,
    task_key,
    to_v3_tasks,
)

POINT: dict[str, object] = {"type": "Point", "coordinates": [1, 2]}


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("w123@2026-11-04 05:19:08", "way/123@2026-11-04 05:19:08"),
        ("n7", "node/7"),
        ("R42@1", "relation/42@1"),
        ("way/123@1", "way/123@1"),
        ("not-osm", "not-osm"),
    ],
)
def test_task_key_uses_long_form_osm_ids(identifier: str, expected: str) -> None:
    assert task_key(identifier) == expected


def _feature(
    identifier: str | None,
    geometry: dict[str, object] = POINT,
    osm_identifier: str = "w1",
    **properties: object,
) -> dict[str, object]:
    return {
        "type": "Feature",
        "geometry": geometry,
        "properties": {
            "identifier": identifier,
            "osmIdentifier": osm_identifier,
            **properties,
        },
        "priority": 0,
    }


def test_to_v3_tasks_builds_valid_unique_tasks() -> None:
    bowtie: dict[str, object] = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]],
    }

    tasks = to_v3_tasks(
        [
            _feature("w1@1", bowtie),
            _feature("W1@1"),
            _feature(None, osm_identifier="w2"),
        ]
    )

    assert [task["id"] for task in tasks] == ["way/1@1", "way/2"]
    assert all("priority" not in task for task in tasks)
    assert shape(tasks[0]["geometry"]).is_valid
    assert shape(tasks[0]["geometry"]).geom_type == "MultiPolygon"


@pytest.mark.parametrize(
    "properties", [None, {"identifier": None, "osmIdentifier": None}]
)
def test_to_v3_tasks_rejects_features_without_identifier(
    properties: dict[str, object] | None,
) -> None:
    with pytest.raises(ValueError):
        to_v3_tasks([{"type": "Feature", "geometry": POINT, "properties": properties}])


def test_to_v3_tasks_simplifies_geometry_over_line_limit() -> None:
    circle = Point(0, 0).buffer(1, quad_segs=500)

    (task,) = to_v3_tasks([_feature("w1@1", mapping(circle))], max_line_bytes=2000)

    assert len(ndjson_line(task).encode("utf-8")) <= 2000
    assert shape(task["geometry"]).is_valid
    assert shape(task["geometry"]).intersects(Point(0.9, 0))


def test_to_v3_tasks_falls_back_to_bounding_box() -> None:
    # Simplifying doesn't shrink points, so only the bounding box fits.
    points = MultiPoint([(math.cos(i / 10), math.sin(i / 10)) for i in range(63)])

    (task,) = to_v3_tasks([_feature("w1@1", mapping(points))], max_line_bytes=500)

    assert shape(task["geometry"]).equals(points.envelope)


def test_to_v3_tasks_skips_tasks_over_line_limit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    circle = Point(0, 0).buffer(1, quad_segs=500)

    tasks = to_v3_tasks([_feature("w1@1", mapping(circle))], max_line_bytes=10)

    assert tasks == []
    assert "Skipping task way/1@1" in caplog.text


def test_to_v3_tasks_skips_oversized_properties(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tasks = to_v3_tasks(
        [
            _feature("w1@1", description="x" * MAX_PROPERTIES_BYTES),
            _feature("w1@1", description="fits"),
        ]
    )

    assert [task["properties"] for task in tasks] == [
        {"identifier": "w1@1", "osmIdentifier": "w1", "description": "fits"}
    ]
    assert "Skipping task way/1@1: its properties are" in caplog.text


class _Scalar:
    """Stands in for a numpy scalar, which pandas rows can carry."""

    def __init__(self, value: object) -> None:
        self.value = value

    def item(self) -> object:
        return self.value


def test_ndjson_line_converts_numpy_scalars() -> None:
    line = ndjson_line({"priority": _Scalar(3), "score": _Scalar(0.5)})

    assert line == '{"priority":3,"score":0.5}'


def test_ndjson_line_rejects_unserializable_values() -> None:
    with pytest.raises(TypeError, match="object is not JSON serializable"):
        ndjson_line({"value": object()})


def test_retrying_session_replays_uploads_only_when_nothing_was_applied() -> None:
    session = maproulette._retrying_session("https://maproulette.org")
    lookup = session.get_adapter("https://maproulette.org/api/v2/projectByName/p")
    upload = session.get_adapter("https://maproulette.org/api/v3/challenges/9/tasks")
    assert isinstance(lookup, HTTPAdapter)
    assert isinstance(upload, HTTPAdapter)

    for status in (502, 503, 504, 524):
        assert lookup.max_retries.is_retry("GET", status)
    assert upload.max_retries.is_retry("PUT", 503)
    for status in (502, 504, 524):
        assert not upload.max_retries.is_retry("PUT", status)
    assert upload.max_retries.read == 0


def _response(status: int, body: object) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = (
        body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    )
    return response


def _uploader(session: requests.Session) -> MapRouletteTaskUploader:
    return MapRouletteTaskUploader("https://maproulette.org/", "mrt_token", session)


def test_uploader_requires_access_token() -> None:
    with pytest.raises(ValueError, match="access token"):
        MapRouletteTaskUploader("https://maproulette.org", "")


def test_find_challenge_id_looks_up_project_then_challenge() -> None:
    session = mock.Mock(spec=requests.Session)
    session.get.side_effect = [_response(200, {"id": 7}), _response(200, {"id": 9})]

    challenge_id = _uploader(session).find_challenge_id(
        "fix_duplicate_features", "Global - Fix Duplicate Features"
    )

    assert challenge_id == 9
    assert [c.args[0] for c in session.get.call_args_list] == [
        "https://maproulette.org/api/v2/projectByName/fix_duplicate_features",
        "https://maproulette.org/api/v2/project/7/challenge/"
        "Global%20-%20Fix%20Duplicate%20Features",
    ]
    # The token is only for the v3 upload.
    assert all("headers" not in c.kwargs for c in session.get.call_args_list)


def test_find_challenge_id_explains_missing_challenge() -> None:
    session = mock.Mock(spec=requests.Session)
    session.get.side_effect = [
        _response(200, {"id": 7}),
        _response(404, {"message": "not found"}),
    ]

    with pytest.raises(requests.HTTPError, match="(?s)HTTP 404 not found.*UI"):
        _uploader(session).find_challenge_id("project", "Global - Challenge")


@pytest.mark.parametrize(
    ("project", "challenge", "lookup"),
    [
        ({"name": "project"}, {"id": 9}, "Project lookup"),
        ({"id": "7"}, {"id": 9}, "Project lookup"),
        ({"id": 7}, ["not", "an", "object"], "Challenge lookup"),
        ({"id": 7}, {"id": "9"}, "Challenge lookup"),
    ],
)
def test_find_challenge_id_rejects_unexpected_responses(
    project: object, challenge: object, lookup: str
) -> None:
    session = mock.Mock(spec=requests.Session)
    session.get.side_effect = [_response(200, project), _response(200, challenge)]

    with pytest.raises(ValueError, match=lookup):
        _uploader(session).find_challenge_id("project", "Global - Challenge")


def test_upload_tasks_puts_gzipped_ndjson() -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(200, {"created": 1, "closed": 2})
    tasks = to_v3_tasks([_feature("w1@1"), _feature("n2@1")])

    summary = _uploader(session).upload_tasks(9, tasks)

    assert summary == {"created": 1, "closed": 2}
    put = session.put.call_args
    assert put.args[0] == "https://maproulette.org/api/v3/challenges/9/tasks"
    assert put.kwargs["headers"] == {
        "Authorization": "Bearer mrt_token",
        "Content-Type": "application/x-ndjson",
        "Content-Encoding": "gzip",
    }
    lines = gzip.decompress(put.kwargs["data"]).decode("utf-8").splitlines()
    assert [json.loads(line)["id"] for line in lines] == ["way/1@1", "node/2@1"]


def test_upload_tasks_reports_rejected_lines() -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(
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
        _uploader(session).upload_tasks(9, [])

    message = str(raised.value)
    assert "HTTP 422 2 invalid features (request id req-1)" in message
    assert "1 way/1@1: invalid geometry" in message
    assert "/id: must be a string" in message
    assert "challenges:write" not in message


def test_upload_tasks_explains_rejected_token() -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(403, {"detail": "missing scope"})

    with pytest.raises(requests.HTTPError, match="(?s)HTTP 403.*challenges:write"):
        _uploader(session).upload_tasks(9, [])


def test_upload_tasks_reports_non_json_errors() -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(524, b"<html>timeout</html>")

    with pytest.raises(requests.HTTPError, match="HTTP 524 <html>timeout</html>"):
        _uploader(session).upload_tasks(9, [])

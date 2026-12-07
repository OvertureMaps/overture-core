"""Unit tests for the API v3 task upload in ``overture_core.apis.maproulette``."""

import gzip
import json
import math
from unittest import mock

import pytest
import requests
from requests.adapters import HTTPAdapter
from shapely.geometry import (
    GeometryCollection,
    MultiPoint,
    Point,
    Polygon,
    mapping,
    shape,
)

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
        ("w123\n", "w123\n"),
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
            _feature("", osm_identifier="w3"),
        ]
    )

    assert [task["id"] for task in tasks] == ["way/1@1", "way/2", "way/3"]
    assert all("priority" not in task for task in tasks)
    assert shape(tasks[0]["geometry"]).is_valid
    assert shape(tasks[0]["geometry"]).geom_type == "MultiPolygon"


def test_to_v3_tasks_flattens_collections_created_by_repair() -> None:
    # The dangling line makes repair produce a nested collection.
    polygon = Polygon([(0, 0), (2, 0), (2, 2), (0, 2), (0, 0), (1, 1), (0, 0)])
    geometry = GeometryCollection([Point(4, 4), polygon])

    (task,) = to_v3_tasks([_feature("w1@1", mapping(geometry))])

    repaired = shape(task["geometry"])
    assert isinstance(repaired, GeometryCollection)
    assert repaired.is_valid
    assert {part.geom_type for part in repaired.geoms} == {
        "Point",
        "Polygon",
        "LineString",
    }


def test_to_v3_tasks_removes_empty_collection_members() -> None:
    geometry = GeometryCollection(
        [Point(1, 2), GeometryCollection([Point(3, 4), Point()]), Polygon()]
    )

    (task,) = to_v3_tasks([_feature("w1@1", mapping(geometry))])

    repaired = shape(task["geometry"])
    assert isinstance(repaired, GeometryCollection)
    assert [part.geom_type for part in repaired.geoms] == ["Point", "Point"]
    assert repaired.covers(Point(1, 2))
    assert repaired.covers(Point(3, 4))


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


@pytest.mark.parametrize(
    "points",
    [
        MultiPoint([(math.cos(i / 10), math.sin(i / 10)) for i in range(63)]),
        MultiPoint([(0, i / 10) for i in range(63)]),
    ],
    ids=["circle", "one-meridian"],
)
def test_to_v3_tasks_falls_back_to_bounding_box(points: MultiPoint) -> None:
    # Simplifying doesn't shrink points, so only the bounding box fits.
    (task,) = to_v3_tasks([_feature("w1@1", mapping(points))], max_line_bytes=500)

    fallback = shape(task["geometry"])
    assert len(ndjson_line(task).encode("utf-8")) <= 500
    assert fallback.is_valid
    assert fallback.covers(points)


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


@pytest.mark.parametrize(
    ("identifier", "osm_element"),
    [
        ("w123@2026-12-05 13:15:00", "way/123"),
        ("way/123", "way/123"),
        ("custom", None),
        ("way/0123", None),
        ("way/123@", None),
        ("way/123@version/path", None),
    ],
)
@pytest.mark.parametrize("extra_bytes", [0, 1])
def test_to_v3_tasks_measures_server_properties(
    identifier: str, osm_element: str | None, extra_bytes: int
) -> None:
    server_properties: dict[str, object] = {
        "identifier": identifier,
        "osmIdentifier": "w1",
        "description": "é",
    }
    if osm_element is not None:
        server_properties["@id"] = osm_element
    padding = MAX_PROPERTIES_BYTES - len(ndjson_line(server_properties).encode("utf-8"))

    tasks = to_v3_tasks(
        [_feature(identifier, description="é" + "x" * (padding + extra_bytes))]
    )

    assert len(tasks) == (1 if extra_bytes == 0 else 0)


@pytest.mark.parametrize(
    ("value", "server_number"),
    [
        # MapRoulette re-serializes numbers with serde_json.
        (1e-5, "0.00001"),
        (-1e-5, "-0.00001"),
        (1e-7, "1e-7"),
        (5e-324, "5e-324"),
        (0.40906863274554556, "0.4090686327455456"),
        (-9223372036854775809, "-9.223372036854776e+18"),
        (18446744073709551616, "1.8446744073709552e+19"),
    ],
)
@pytest.mark.parametrize("extra_bytes", [0, 1])
def test_to_v3_tasks_measures_server_numeric_properties(
    value: int | float, server_number: str, extra_bytes: int
) -> None:
    context = {"number": value, "text": '1e-05 "42"'}
    server_properties = {
        "identifier": "w123@1",
        "osmIdentifier": "w1",
        "context": context,
        "description": "",
        "@id": "way/123",
    }
    serialized = ndjson_line(server_properties)
    python_number = json.dumps(value)
    serialized = serialized.replace(
        f'"number":{python_number}', f'"number":{server_number}'
    )
    padding = MAX_PROPERTIES_BYTES - len(serialized.encode("utf-8"))

    tasks = to_v3_tasks(
        [_feature("w123@1", context=context, description="x" * (padding + extra_bytes))]
    )

    assert len(tasks) == (1 if extra_bytes == 0 else 0)


def test_to_v3_tasks_skips_out_of_range_numbers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tasks = to_v3_tasks([_feature("w1@1", number=10**309)])

    assert tasks == []
    assert "its properties contain a number outside MapRoulette's range" in caplog.text


@pytest.mark.parametrize("value", [float("inf"), float("-inf"), float("nan")])
def test_to_v3_tasks_skips_nested_non_finite_numbers(
    value: float, caplog: pytest.LogCaptureFixture
) -> None:
    tasks = to_v3_tasks([_feature("w1", context={"score": value}), _feature("w1")])

    assert [task["properties"] for task in tasks] == [
        {"identifier": "w1", "osmIdentifier": "w1"}
    ]
    assert "its properties contain a number outside MapRoulette's range" in caplog.text


@pytest.mark.parametrize(("depth", "accepted"), [(125, True), (126, False)])
def test_to_v3_tasks_checks_complete_json_depth(
    depth: int, accepted: bool, caplog: pytest.LogCaptureFixture
) -> None:
    nested: object = 0
    for _ in range(depth):
        nested = [nested]

    tasks = to_v3_tasks([_feature("w1", nested=nested, text='[{"escaped": "\\"["}')])

    assert bool(tasks) is accepted
    if not accepted:
        assert "its JSON nesting exceeds" in caplog.text


def test_to_v3_tasks_skips_properties_beyond_python_recursion_limit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    nested: object = 0
    for _ in range(1500):
        nested = [nested]

    tasks = to_v3_tasks([_feature("w1", nested=nested), _feature("w1")])

    assert [task["id"] for task in tasks] == ["way/1"]
    assert "its JSON nesting exceeds" in caplog.text


def test_to_v3_tasks_drops_reserved_properties() -> None:
    feature = _feature("w1@1", name="x", maproulette={"a": 1}, **{"@id": "way/2"})

    (task,) = to_v3_tasks([feature])

    assert task["properties"] == {
        "identifier": "w1@1",
        "osmIdentifier": "w1",
        "name": "x",
    }


@pytest.mark.parametrize(
    "geometry",
    [
        None,
        {"type": "Point", "coordinates": []},
        {"type": "GeometryCollection", "geometries": []},
        {
            "type": "GeometryCollection",
            "geometries": [
                {
                    "type": "GeometryCollection",
                    "geometries": [{"type": "Point", "coordinates": []}],
                }
            ],
        },
    ],
)
def test_to_v3_tasks_skips_features_without_geometry(
    geometry: dict[str, object] | None, caplog: pytest.LogCaptureFixture
) -> None:
    features = [_feature("w1@1"), _feature("w1@1")]
    features[0]["geometry"] = geometry

    tasks = to_v3_tasks(features)

    assert [shape(task["geometry"]) for task in tasks] == [shape(POINT)]
    assert "Skipping task way/1@1: it has no geometry" in caplog.text


@pytest.mark.parametrize(
    ("identifier", "osm_identifier"),
    [("", ""), ("x" * 256, "w1"), ("a\tb", "w1")],
    ids=["empty", "too-long", "control-character"],
)
def test_to_v3_tasks_skips_invalid_ids(
    identifier: str, osm_identifier: str, caplog: pytest.LogCaptureFixture
) -> None:
    tasks = to_v3_tasks(
        [_feature(identifier, osm_identifier=osm_identifier), _feature("w2@1")]
    )

    assert [task["id"] for task in tasks] == ["way/2@1"]
    assert "Skipping task" in caplog.text


def test_to_v3_tasks_does_not_normalize_id_with_trailing_newline(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tasks = to_v3_tasks([_feature("w123\n"), _feature("w123")])

    assert [task["id"] for task in tasks] == ["way/123"]
    assert tasks[0]["properties"] == {"identifier": "w123", "osmIdentifier": "w1"}
    assert "control characters" in caplog.text


@pytest.mark.parametrize(
    "value", ["a\x00b", {"note": ["\x00"]}], ids=["string", "nested"]
)
def test_to_v3_tasks_skips_properties_with_nul(
    value: object, caplog: pytest.LogCaptureFixture
) -> None:
    tasks = to_v3_tasks([_feature("w1@1", tag=value), _feature("w1@1")])

    assert [task["properties"] for task in tasks] == [
        {"identifier": "w1@1", "osmIdentifier": "w1"}
    ]
    assert "Skipping task way/1@1: its properties contain" in caplog.text


@pytest.mark.parametrize(
    "geometry",
    [
        {"type": "Point", "coordinates": [181, 0]},
        {"type": "Point", "coordinates": [0, -91]},
        {"type": "LineString", "coordinates": [[179, 0], [181, 0]]},
    ],
    ids=["longitude", "latitude", "line"],
)
def test_to_v3_tasks_skips_coordinates_outside_wgs84(
    geometry: dict[str, object], caplog: pytest.LogCaptureFixture
) -> None:
    tasks = to_v3_tasks([_feature("w1@1", geometry), _feature("w2@1")])

    assert [task["id"] for task in tasks] == ["way/2@1"]
    assert "Skipping task way/1@1: its coordinates are outside" in caplog.text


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


def test_default_upload_session_does_not_retry() -> None:
    uploader = MapRouletteTaskUploader("https://maproulette.org", "mrt_token")

    adapter = uploader._session.get_adapter(
        "https://maproulette.org/api/v3/challenges/9/tasks"
    )

    assert isinstance(adapter, HTTPAdapter)
    assert adapter.max_retries.total == 0


def _response(status: int, body: object) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = (
        body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    )
    return response


def _uploader(session: requests.Session) -> MapRouletteTaskUploader:
    return MapRouletteTaskUploader(
        "https://maproulette.org/",
        "mrt_token",
        session,
        allow_legacy_task_reset=True,
    )


def test_uploader_requires_access_token() -> None:
    with pytest.raises(ValueError, match="access token"):
        MapRouletteTaskUploader("https://maproulette.org", "")


def test_upload_tasks_requires_legacy_status_reset_acknowledgement() -> None:
    session = mock.Mock(spec=requests.Session)
    uploader = MapRouletteTaskUploader("https://maproulette.org", "mrt_token", session)

    with pytest.raises(ValueError, match="allow_legacy_task_reset=True"):
        uploader.upload_tasks(9, [])

    session.put.assert_not_called()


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


@pytest.mark.parametrize(
    ("status", "hint"),
    [(403, "challenges:write"), (404, "no challenge 9")],
)
def test_upload_tasks_explains_rejection(status: int, hint: str) -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(status, {"detail": "rejected"})

    with pytest.raises(requests.HTTPError, match=f"(?s)HTTP {status}.*{hint}"):
        _uploader(session).upload_tasks(9, [])


def test_upload_tasks_does_not_retry_ambiguous_503() -> None:
    session = mock.Mock(spec=requests.Session)
    session.put.return_value = _response(503, {"detail": "busy"})

    with pytest.raises(requests.HTTPError, match="HTTP 503"):
        _uploader(session).upload_tasks(9, [])

    session.put.assert_called_once()


@pytest.mark.parametrize(
    ("limit", "value"), [("MAX_UPLOAD_TASKS", 1), ("MAX_UPLOAD_BYTES", 50)]
)
def test_upload_tasks_refuses_uploads_over_limits(
    monkeypatch: pytest.MonkeyPatch, limit: str, value: int
) -> None:
    monkeypatch.setattr(maproulette, limit, value)
    session = mock.Mock(spec=requests.Session)
    tasks = to_v3_tasks([_feature("w1@1"), _feature("n2@1")])

    with pytest.raises(ValueError, match="challenge 9: .* over MapRoulette's limit"):
        _uploader(session).upload_tasks(9, tasks)
    session.put.assert_not_called()


@pytest.mark.parametrize("limit", ["MAX_UPLOAD_TASKS", "MAX_UPLOAD_BYTES"])
def test_upload_tasks_stops_consuming_at_first_excess(
    monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    session = mock.Mock(spec=requests.Session)
    task = to_v3_tasks([_feature("w1")])[0]
    allowed = 1 if limit == "MAX_UPLOAD_TASKS" else len(ndjson_line(task).encode()) + 1
    monkeypatch.setattr(maproulette, limit, allowed)

    def tasks():
        yield task
        yield task
        raise AssertionError("consumed tasks after the limit was exceeded")

    with pytest.raises(ValueError, match="challenge 9: .* over MapRoulette's limit"):
        _uploader(session).upload_tasks(9, tasks())
    session.put.assert_not_called()

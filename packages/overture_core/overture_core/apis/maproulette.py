"""Framework-agnostic MapRoulette API clients.

``MapRouletteTaskUploader`` replaces a challenge's tasks through API v3, and
``to_v3_tasks`` builds those tasks from ``build_feature_collection`` features.

``MapRouletteClient`` owns the project/challenge lifecycle against the
MapRoulette API for a single project: create-or-update, admin sync (via the
raw ``/user/project/{id}`` endpoint the python client doesn't wrap), challenge
upsert with a drift check, rebuild with retry handling for transient
gateway/"already in progress" errors, delete, and building GeoJSON challenge
task collections from a violations dataframe.

It knows nothing about how it's invoked (Airflow, a script, a test) or where
its ``maproulette.Configuration`` credentials come from -- callers own both.
Location/admin lists (e.g. a fixed set of cities or countries, a default
admin roster) are deployment config owned by the caller, not this module.

The project/challenge/user API clients (each with its own MapRoulette
health-check ping on first use) are built lazily on first access rather than
eagerly in ``__init__``, so a caller that only needs ``rebuild_challenge`` or
``delete_project`` never pays for the user API client that only
``update_project``'s admin sync uses.

Requires the ``maproulette`` extra (``overture-core[maproulette]``): the
``maproulette``, ``geojson``, and ``shapely`` packages aren't hard
dependencies of ``overture_core`` since most consumers of this package don't
need them.
"""

from __future__ import annotations

import gzip
import json
import logging
import math
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from string import Template
from typing import Any, TypeVar

import geojson
import maproulette
import requests
from maproulette.api.errors import (
    HttpError,
    InvalidJsonError,
    MapRouletteBaseException,
    NotFoundError,
)
from maproulette.api.maproulette_server import MapRouletteServer
from requests.adapters import HTTPAdapter
from shapely import make_valid, wkb
from shapely.geometry import GeometryCollection, mapping, shape
from shapely.geometry.base import BaseGeometry
from urllib3.util.retry import Retry

from overture_core.http import raise_for_status

DEFAULT_TASK_LIMIT = 10000

logger = logging.getLogger(__name__)

_Api = TypeVar("_Api", bound=MapRouletteServer)


def simplified(name: str) -> str:
    """Slugify *name*: lowercase, non-alphanumerics collapsed to underscores."""
    formatted = name.lower()
    formatted = re.sub(r"[^a-zA-Z0-9]+", "_", formatted)
    return formatted.strip("_")


def _retrying_client(
    api_cls: type[_Api], configuration: "maproulette.Configuration"
) -> _Api:
    """Build a MapRoulette API client whose session retries transient gateway errors.

    The MapRoulette gateway intermittently returns 502 (bad gateway) and 524
    (origin timeout) under load. urllib3 retries the request up to 3 times
    (backoff 2s, 4s, 8s) at the transport layer.
    """
    # Retry all methods incl. non-idempotent POST/PUT: a gateway error may mean the
    # origin already applied the change, but MapRoulette upserts are name-keyed so a
    # replay is safe. Add 503/504 here if they start showing up too.
    client = api_cls(configuration)
    retry = Retry(
        total=3,
        status_forcelist=[502, 524],
        backoff_factor=2,
        allowed_methods=None,
        raise_on_status=False,
    )
    _mount_retries(client.session, retry, "https://", "http://")
    return client


def _mount_retries(session: requests.Session, retry: Retry, *prefixes: str) -> None:
    adapter = HTTPAdapter(max_retries=retry)
    for prefix in prefixes:
        session.mount(prefix, adapter)


class MapRouletteClient:
    """One MapRoulette project (and its per-location challenges), API-only."""

    def __init__(
        self,
        configuration: "maproulette.Configuration",
        name: str,
        description: str,
        common_instructions: str,
        violation_descriptions: Mapping[str, Mapping[str, str]],
        checkin_comment: str,
        locations: Sequence[Mapping[str, str]],
        output_bucket: str,
        keywords: list[str] | None = None,
        admins: list[str] | None = None,
        limit: int = DEFAULT_TASK_LIMIT,
    ) -> None:
        """
        Args:
            configuration: MapRoulette API credentials/host.
            name: Project display name.
            description: Project and challenge description.
            common_instructions: Appended to each task's instruction, after
                the per-violation ``violation_description``.
            violation_descriptions: Violation name -> {context kind ->
                instruction template} (or a single default template), used
                by `build_feature_collection` to render each task's
                instruction.
            checkin_comment: Prefix for each task's changeset comment.
            locations: One challenge is created per location, each a dict
                with at least a ``name`` key.
            output_bucket: S3 bucket hosting the published
                ``maproulette/{simple_name}/{location}.json`` GeoJSON that
                challenges point ``remote_geojson`` at. Publishing that
                GeoJSON to the bucket is the caller's responsibility.
            keywords: Extra challenge keywords, in addition to
                ``["osm_checks", simplified(name)]``.
            admins: Usernames granted admin on the project. No default --
                callers own their admin roster.
            limit: Max tasks per challenge, highest severity first.
        """
        self.name = name
        self.simple_name = simplified(name)
        self.description = description
        self.common_instructions = common_instructions
        self.violation_descriptions = violation_descriptions
        self.checkin_comment = checkin_comment
        self.locations = locations
        self.output_bucket = output_bucket
        self.keywords = ["osm_checks", self.simple_name] + (keywords or [])
        self.admins = admins or []
        self.limit = limit

        self._configuration = configuration
        self.__project_api: maproulette.Project | None = None
        self.__challenge_api: maproulette.Challenge | None = None
        self.__user_api: maproulette.User | None = None

    @property
    def _project_api(self) -> maproulette.Project:
        if self.__project_api is None:
            self.__project_api = _retrying_client(
                maproulette.Project, self._configuration
            )
        return self.__project_api

    @_project_api.setter
    def _project_api(self, value: maproulette.Project) -> None:
        self.__project_api = value

    @property
    def _challenge_api(self) -> maproulette.Challenge:
        if self.__challenge_api is None:
            self.__challenge_api = _retrying_client(
                maproulette.Challenge, self._configuration
            )
        return self.__challenge_api

    @_challenge_api.setter
    def _challenge_api(self, value: maproulette.Challenge) -> None:
        self.__challenge_api = value

    @property
    def _user_api(self) -> maproulette.User:
        if self.__user_api is None:
            self.__user_api = _retrying_client(maproulette.User, self._configuration)
        return self.__user_api

    @_user_api.setter
    def _user_api(self, value: maproulette.User) -> None:
        self.__user_api = value

    def _remote_geojson_url(self, location: Mapping[str, str]) -> str:
        return (
            f"https://{self.output_bucket}.s3.us-west-2.amazonaws.com/maproulette/"
            f"{self.simple_name}/{simplified(location['name'])}.json"
        )

    def _challenge_name(self, location: Mapping[str, str]) -> str:
        return f"{location['name']} - {self.name}"

    # ── Project + admins ────────────────────────────────────────────────────

    def _get_or_create_project(self) -> int:
        try:
            project = self._project_api.get_project_by_name(self.simple_name)
        except NotFoundError:
            print(f"Creating project {self.name}")
            project = self._project_api.create_project(
                data={
                    "name": self.simple_name,
                    "description": self.description,
                    "displayName": self.name,
                }
            )
        else:
            print(f"Updating project {self.name}")
            self._project_api.update_project(
                project_id=project["data"]["id"],
                data={"description": self.description},
            )
        project_id = project["data"]["id"]
        if not isinstance(project_id, int):
            raise ValueError(
                f"Project {self.name}: expected an integer id, got {project_id!r}"
            )
        return project_id

    @staticmethod
    def _get_project_manager_ids(
        user_api: maproulette.User, project_id: int
    ) -> set[int]:
        """Return the MapRoulette user IDs already managing the project.

        The python client has no wrapper for this, so we hit the raw endpoint:
        GET /user/project/{id} -> list of ProjectManager objects keyed by userId.
        """
        managers = user_api.get(endpoint=f"/user/project/{project_id}").get("data", [])
        return {manager["userId"] for manager in managers}

    def _sync_project_admins(self, project_id: int) -> None:
        """Grant each configured admin a role on the project, skipping those who
        already hold one to avoid throwaway writes (and upstream load) on every run."""
        existing_manager_ids = self._get_project_manager_ids(self._user_api, project_id)
        for user_name in self.admins:
            try:
                user = self._user_api.find_user_by_username(user_name)
                if not user.get("data"):
                    print(f"User {user_name} not found, skipping")
                    continue
                user_id = user["data"][0]["id"]
                if user_id in existing_manager_ids:
                    print(
                        f"User {user_name} already manages project {self.name}, skipping"
                    )
                    continue
                self._user_api.add_user_to_project(
                    user_id=user_id,
                    project_id=project_id,
                    group_type=1,  # (1 - Admin, 2 - Write, 3 - Read)
                    is_osm_user_id="false",
                )
            except NotFoundError:
                print(f"User {user_name} not found, skipping")
                continue
            except MapRouletteBaseException as e:
                print(
                    f"Failed to add user {user_name} to project {self.name}. ({e.message})"
                )

    # ── Challenges ───────────────────────────────────────────────────────────

    def _upsert_challenge(self, project_id: int, location: Mapping[str, str]) -> None:
        challenge_name = self._challenge_name(location)
        challenge_data = maproulette.ChallengeModel(
            name=challenge_name,
            description=self.description,
            parent=project_id,
            instruction=f"{{{{violation_description}}}} {self.common_instructions}",
            check_in_comment=f"{self.checkin_comment}: {{{{violation_description}}}}",
            osm_id_property="identifier",
            keywords=self.keywords,
            remote_geojson=self._remote_geojson_url(location),
        )
        try:
            # If this line does not throw, a challenge with this name already exists.
            challenge = self._challenge_api.get_challenge_by_name(
                project_id, challenge_name
            )
        except NotFoundError:
            print(f"Creating challenge {challenge_name}")
            self._challenge_api.create_challenge(challenge_data)
            return

        if (
            challenge["data"]["description"] != challenge_data.description
            or challenge["data"]["instruction"] != challenge_data.instruction
            or challenge["data"]["checkinComment"] != challenge_data.check_in_comment
            or challenge["data"]["remoteGeoJson"] != challenge_data.remote_geojson
        ):
            print(f"Updating challenge {challenge_name}")
            self._challenge_api.update_challenge(
                challenge["data"]["id"], challenge_data
            )
        else:
            print(f"Challenge {challenge_name} up to date")

    def update_project(self) -> int:
        """Create or update the project, sync its admins, and upsert every
        configured challenge (creating it if missing, updating it on drift).

        Returns:
            The MapRoulette project ID.
        """
        project_id = self._get_or_create_project()
        self._sync_project_admins(project_id)
        for location in self.locations:
            self._upsert_challenge(project_id, location)
        return project_id

    def rebuild_challenge(
        self, location: Mapping[str, str], purge: bool = True
    ) -> None:
        """Rebuild a single challenge's tasks from its ``remote_geojson``.

        Args:
            location: The location whose challenge to rebuild.
            purge: Whether to remove unmatched tasks (``remove_unmatched``).
        """
        project = self._project_api.get_project_by_name(self.simple_name)
        project_id = project["data"]["id"]
        challenge_name = self._challenge_name(location)
        print(f"Rebuilding {challenge_name}")
        challenge = self._challenge_api.get_challenge_by_name(
            project_id, challenge_name
        )
        try:
            self._challenge_api.rebuild_challenge(
                challenge_id=challenge["data"]["id"],
                remove_unmatched=purge,
                skip_snapshot=True,
            )
        except HttpError as e:
            if e.status == 502:
                print(
                    f"Rebuild triggered for {challenge_name} but server returned 502 "
                    f"(rebuild is likely still running). Treating as success."
                )
            else:
                raise
        except InvalidJsonError as e:
            # MapRoulette returns 400 "Task build is already in progress" when a rebuild
            # is still running upstream; same in-progress condition as the 502 above.
            # Match str(e): .message holds the parsed string, but the dict repr is what
            # surfaces in tracebacks, so this is robust to either form.
            if e.status == 400 and "already in progress" in str(e).lower():
                print(
                    f"Rebuild already in progress for {challenge_name}. Treating as success."
                )
            else:
                raise
        # TODO Archive challenges if no remaining tasks (swagger api only)

    def delete_project(self) -> None:
        """Delete the project and all of its challenges.

        Does not touch the published GeoJSON in ``output_bucket``: cleaning
        that up needs cloud-provider access this client intentionally doesn't
        have, so it stays the caller's responsibility.
        """
        try:
            project = self._project_api.get_project_by_name(self.simple_name)
        except NotFoundError:
            print(f"Project {self.name} not found")
            return

        project_id = project["data"]["id"]
        self._project_api.delete_project(project_id=project_id, immediate="true")
        for location in self.locations:
            challenge_name = self._challenge_name(location)
            print(f"deleting challenge {challenge_name}")
            try:
                challenge = self._challenge_api.get_challenge_by_name(
                    project_id, challenge_name
                )
                self._challenge_api.delete_challenge(
                    challenge_id=challenge["data"]["id"], immediate="true"
                )
            except NotFoundError:
                print(f"Challenge {challenge_name} not found, skipping")
                continue
            except MapRouletteBaseException as e:
                print(f"Failed to delete challenge {challenge_name} ({e.message})")

    # ── GeoJSON ──────────────────────────────────────────────────────────────

    def build_feature_collection(self, df: Any) -> geojson.FeatureCollection:
        """Convert violation rows into the challenge's GeoJSON task collection.

        Args:
            df: A pandas DataFrame of violation rows with columns ``id``,
                ``type``, ``flag_id``, ``severity``, ``violation_name``,
                ``context``, ``tags``, and ``geometry`` (WKB).
        """
        return geojson.FeatureCollection(self._build_features(df))

    def _build_features(self, df: Any) -> list[geojson.Feature]:
        features = []
        sorted_df = df.sort_values(by="severity", ascending=False).head(self.limit)

        for _, row in sorted_df.iterrows():
            osm_id = f"{row['type'][0]}{row['id']}"
            vdescs = self.violation_descriptions[row["violation_name"]]
            if (
                isinstance(row["context"], str)
                and json.loads(row["context"]).get("kind") in vdescs
            ):
                description = Template(vdescs[json.loads(row["context"]).get("kind")])
            else:
                description = Template(list(vdescs.values())[0])

            properties = {
                "identifier": row["flag_id"],
                "osmIdentifier": osm_id,
                "priority": row["severity"],
                "violation": row["violation_name"],
            }
            properties.update(dict(row["tags"]))
            if isinstance(row["context"], str):
                properties.update(json.loads(row["context"]))

            properties["violation_description"] = (
                f"{osm_id} {description.safe_substitute(properties)}"
            )

            # Replace NaN/Inf values that are not JSON-serializable.
            for k, v in properties.items():
                if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                    properties[k] = None

            features.append(
                geojson.Feature(
                    properties=properties,
                    geometry=wkb.loads(row["geometry"]),
                    priority=row["severity"],
                )
            )
        return features


# ── API v3 ──────────────────────────────────────────────────────────────────

MAX_LINE_BYTES = 2 * 1024 * 1024
"""MapRoulette rejects an upload with a task line longer than this."""

MAX_PROPERTIES_BYTES = 64 * 1024
"""MapRoulette rejects an upload with a task whose serialized properties exceed this."""

MAX_KEY_CHARS = 255
"""MapRoulette rejects an upload with a task id longer than this many characters."""

MAX_UPLOAD_BYTES = 100 * 1024 * 1024
"""MapRoulette rejects an upload whose uncompressed body is larger than this."""

MAX_UPLOAD_TASKS = 100_000
"""MapRoulette rejects an upload with more tasks than this."""

# MapRoulette gives itself 10 minutes to receive an upload's body, then applies it.
_UPLOAD_TIMEOUT = (30, 15 * 60)
_SIMPLIFY_TOLERANCE = 0.00005
_MAX_JSON_DEPTH = 127
_OSM_KEY_TYPES = {"n": "node", "w": "way", "r": "relation"}
_SHORT_OSM_KEY = re.compile(r"([nwr])(\d+)(@.*)?", re.IGNORECASE)
_OSM_TASK_KEY = re.compile(r"((?:node|way|relation)/[1-9][0-9]*)(?:@[^/]+)?")
# MapRoulette reserves "maproulette", and sets "@id" from an OSM task's id, rejecting
# any other value. Tags and context can carry either.
_RESERVED_PROPERTIES = frozenset({"maproulette", "@id"})


def task_key(identifier: str) -> str:
    """The long-form OSM key (``way/123@...``) API v3 requires for a task id.

    ``flag_id`` uses the short form (``w123@<version timestamp>``), which v3 rejects.
    Identifiers that aren't short-form OSM keys are returned unchanged.
    """
    match = _SHORT_OSM_KEY.fullmatch(identifier)
    if match is None:
        return identifier
    kind, osm_id, suffix = match.groups()
    return f"{_OSM_KEY_TYPES[kind.lower()]}/{osm_id}{suffix or ''}"


def to_v3_tasks(
    features: Iterable[Mapping[str, object]],
    max_line_bytes: int = MAX_LINE_BYTES,
) -> list[dict[str, object]]:
    """Convert `MapRouletteClient.build_feature_collection` features into v3 tasks.

    v3 rejects a whole upload over one bad task, so tasks are repaired or
    shrunk to fit its rules. Any that still break them are skipped with a
    warning: those with no geometry, coordinates outside longitude -180 to 180
    or latitude -90 to 90, an invalid id, or properties that are too large,
    too deeply nested, contain U+0000, or contain numbers outside MapRoulette's
    range. The reserved ``maproulette`` and ``@id`` properties are dropped.
    Geometry collections are flattened and empty members removed. An empty
    ``identifier`` falls back to ``osmIdentifier``. Features arrive sorted by
    severity, so keeping the first task for each id keeps the most severe violation.

    Raises:
        ValueError: A feature has no string ``identifier`` or ``osmIdentifier``.
    """
    tasks = []
    seen = set()
    for feature in features:
        properties = feature["properties"]
        if not isinstance(properties, dict):
            raise ValueError(f"feature properties must be an object: {properties!r}")
        identifier = properties.get("identifier")
        if not isinstance(identifier, str) or not identifier:
            identifier = properties.get("osmIdentifier")
        if not isinstance(identifier, str):
            raise ValueError(f"feature has no identifier: {properties!r}")
        key = task_key(identifier)
        key_problem = _key_problem(key)
        if key_problem is not None:
            logger.warning("Skipping task %r: its id %s", key, key_problem)
            continue
        if key.lower() in seen:
            continue
        properties = {
            name: value
            for name, value in properties.items()
            if name not in _RESERVED_PROPERTIES
        }
        osm_key = _OSM_TASK_KEY.fullmatch(key)
        try:
            serialized = ndjson_line(
                {**properties, "@id": osm_key.group(1)} if osm_key else properties
            )
        except ValueError as exc:
            if not str(exc).startswith(
                "Out of range float values are not JSON compliant"
            ):
                raise
            logger.warning(
                "Skipping task %s: its properties contain a number outside "
                "MapRoulette's range",
                key,
            )
            continue
        except RecursionError:
            logger.warning("Skipping task %s: its JSON nesting exceeds the limit", key)
            continue
        if _json_too_deep(serialized, initial_depth=1):
            logger.warning("Skipping task %s: its JSON nesting exceeds the limit", key)
            continue
        # MapRoulette stores properties as Postgres jsonb, which can't hold U+0000.
        if "\\u0000" in serialized:
            logger.warning(
                "Skipping task %s: its properties contain the character U+0000", key
            )
            continue
        try:
            properties_bytes = _properties_bytes(serialized)
        except OverflowError:
            logger.warning(
                "Skipping task %s: its properties contain a number outside "
                "MapRoulette's range",
                key,
            )
            continue
        if properties_bytes > MAX_PROPERTIES_BYTES:
            logger.warning(
                "Skipping task %s: its properties are %d bytes, over MapRoulette's "
                "%d-byte limit",
                key,
                properties_bytes,
                MAX_PROPERTIES_BYTES,
            )
            continue
        geometry = feature.get("geometry")
        geometry = None if geometry is None else _normalize_geometry(shape(geometry))
        if geometry is None or geometry.is_empty:
            logger.warning("Skipping task %s: it has no geometry", key)
            continue
        min_x, min_y, max_x, max_y = geometry.bounds
        if not (-180 <= min_x and max_x <= 180 and -90 <= min_y and max_y <= 90):
            logger.warning(
                "Skipping task %s: its coordinates are outside longitude -180 to 180 "
                "or latitude -90 to 90",
                key,
            )
            continue
        task: dict[str, object] = {
            "type": "Feature",
            "id": key,
            "geometry": mapping(geometry),
            "properties": properties,
        }
        fitted = _fit_line(task, geometry, max_line_bytes)
        if fitted is None:
            logger.warning(
                "Skipping task %s: it is over %d bytes even with its bounding box",
                key,
                max_line_bytes,
            )
            continue
        if _json_too_deep(ndjson_line(fitted)):
            logger.warning("Skipping task %s: its JSON nesting exceeds the limit", key)
            continue
        seen.add(key.lower())
        tasks.append(fitted)
    return tasks


def _key_problem(key: str) -> str | None:
    if not 1 <= len(key) <= MAX_KEY_CHARS:
        return f"must be 1 to {MAX_KEY_CHARS} characters"
    if any(unicodedata.category(char) == "Cc" for char in key):
        return "must not contain control characters"
    return None


def _json_too_deep(serialized: str, initial_depth: int = 0) -> bool:
    # serde_json accepts at most 127 nested objects/arrays, including the Feature.
    depth = initial_depth
    in_string = False
    escaped = False
    for char in serialized:
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char in "[{":
            depth += 1
            if depth > _MAX_JSON_DEPTH:
                return True
        elif char in "]}":
            depth -= 1
    return False


def _properties_bytes(serialized: str) -> int:
    # Parsing collapses any duplicate JSON object keys, as MapRoulette does.
    properties = json.loads(serialized)
    if not isinstance(properties, dict):
        raise TypeError("Serialized properties must be an object")
    serialized = ndjson_line(properties)
    numeric_difference = 0

    def count_number(number: str) -> int:
        nonlocal numeric_difference
        numeric_difference += _serde_json_number_bytes(number) - len(number)
        return 0

    json.loads(serialized, parse_int=count_number, parse_float=count_number)
    return len(serialized.encode("utf-8")) + numeric_difference


def _serde_json_number_bytes(number: str) -> int:
    # MapRoulette uses serde_json's default parser, which converts a u64
    # significand and decimal exponent to f64:
    # https://github.com/serde-rs/json/blob/v1.0.154/src/de.rs#L462-L673
    if "." not in number and "e" not in number.lower():
        integer = int(number)
        if -(2**63) <= integer <= 2**64 - 1:
            return len(number)

    negative = number.startswith("-")
    mantissa, _, exponent_part = number.lstrip("-").lower().partition("e")
    integer_part, _, decimal_part = mantissa.partition(".")
    exponent = int(exponent_part or 0)
    significand = 0
    for index, digit in enumerate(integer_part):
        candidate = significand * 10 + int(digit)
        if candidate > 2**64 - 1:
            exponent += len(integer_part) - index
            break
        significand = candidate
    else:
        for digit in decimal_part:
            candidate = significand * 10 + int(digit)
            if candidate > 2**64 - 1:
                break
            significand = candidate
            exponent -= 1

    value = float(significand)
    while exponent < -308 and value:
        value /= 1e308
        exponent += 308
    if exponent > 308:
        raise OverflowError("JSON number is outside MapRoulette's range")
    if exponent >= 0:
        value *= float(f"1e{exponent}")
    elif value:
        value /= float(f"1e{-exponent}")
    if not math.isfinite(value):
        raise OverflowError("JSON number is outside MapRoulette's range")
    if negative:
        value = -value

    formatted = repr(value)
    if "e" not in formatted:
        return len(formatted)
    mantissa, exponent_part = formatted.split("e")
    exponent = int(exponent_part)
    # serde_json uses fixed notation for 1e-5 and doesn't zero-pad exponents.
    if exponent == -5:
        return 6 + len(mantissa.lstrip("-").replace(".", "")) + int(negative)
    return len(mantissa) + 2 + len(str(abs(exponent)))


def _normalize_geometry(geometry: BaseGeometry) -> BaseGeometry:
    if not geometry.is_valid:
        repaired = make_valid(geometry)
        if not isinstance(repaired, BaseGeometry):
            raise TypeError("Geometry repair did not return a geometry")
        geometry = repaired
    if isinstance(geometry, GeometryCollection):
        parts: list[BaseGeometry] = []
        for part in geometry.geoms:
            part = _normalize_geometry(part)
            if part.is_empty:
                continue
            if isinstance(part, GeometryCollection):
                parts.extend(part.geoms)
            else:
                parts.append(part)
        return GeometryCollection(parts)
    return geometry


def _line_bytes(task: Mapping[str, object]) -> int:
    return len(ndjson_line(task).encode("utf-8"))


def _fit_line(
    task: dict[str, object], geometry: BaseGeometry, max_line_bytes: int
) -> dict[str, object] | None:
    tolerance = _SIMPLIFY_TOLERANCE
    while _line_bytes(task) > max_line_bytes:
        if tolerance > 1:
            # Points along one meridian or parallel have a zero-width envelope,
            # which is an invalid polygon.
            envelope = _normalize_geometry(geometry.envelope)
            task["geometry"] = mapping(envelope)
            return task if _line_bytes(task) <= max_line_bytes else None
        smaller = _normalize_geometry(
            geometry.simplify(tolerance, preserve_topology=True)
        )
        task["geometry"] = mapping(smaller)
        tolerance *= 4
    return task


def _json_default(value: object) -> object:
    # pandas rows can carry numpy scalars, which json can't serialize.
    item = getattr(value, "item", None)
    if callable(item):
        return item()
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def ndjson_line(task: Mapping[str, object]) -> str:
    """Serialize one task as an NDJSON line, without the newline."""
    return json.dumps(
        task,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
        default=_json_default,
    )


def _json_object(response: requests.Response, action: str) -> dict[str, object]:
    body = response.json()
    if not isinstance(body, dict):
        raise ValueError(f"{action}: expected a JSON object, got {body!r}")
    return {str(key): value for key, value in body.items()}


class MapRouletteTaskUploader:
    """Replaces the tasks of MapRoulette challenges through API v3."""

    def __init__(
        self,
        base_url: str,
        access_token: str,
        session: requests.Session | None = None,
        *,
        allow_legacy_task_reset: bool = False,
    ) -> None:
        """
        Args:
            base_url: MapRoulette's URL, e.g. ``https://maproulette.org``.
            access_token: A personal access token with the ``challenges:write``
                scope.
            session: Defaults to a session without automatic retries. Replaying a
                complete task replacement after an ambiguous response can overwrite
                a newer task set.
            allow_legacy_task_reset: Acknowledge that v3's long-form OSM task ids
                won't match legacy v2 short-form ids. On the first upload, this can
                close old tasks and create new open tasks without carrying over
                mapper status or history. Defaults to ``False`` to prevent that
                migration from happening accidentally.

        Raises:
            ValueError: ``access_token`` is empty.
        """
        if not access_token:
            raise ValueError("A MapRoulette personal access token is required.")
        self.base_url = base_url.rstrip("/")
        self._access_token = access_token
        self._session = session or requests.Session()
        self._allow_legacy_task_reset = allow_legacy_task_reset

    def upload_tasks(
        self, challenge_id: int, tasks: Iterable[Mapping[str, object]]
    ) -> dict[str, object]:
        """Replace the challenge's tasks with ``tasks`` (see `to_v3_tasks`).

        ``tasks`` is the challenge's complete task set, matched to its tasks by
        id, ignoring case. MapRoulette creates tasks for new ids, rewrites
        tasks whose definitions changed, reopens closed ones and closes open
        tasks whose ids are absent, so an empty ``tasks`` closes every open
        task. Statuses set by mappers, such as fixed, are kept. The upload is
        applied in one transaction: one invalid task rejects all of it.

        The v3 long-form OSM ids don't match legacy v2 short-form ids. Until those
        ids have been migrated, the first upload closes the old tasks and creates
        new open tasks without carrying over their mapper status or history.
        Construct this uploader with ``allow_legacy_task_reset=True`` only after
        deciding that this one-time reset is acceptable.

        New tasks get the challenge's default priority. MapRoulette doesn't apply
        the challenge's priority rules or change an existing task's priority.
        For challenges with priority rules, save the rules again in the
        MapRoulette UI to recalculate priorities for newly created tasks.

        Returns:
            MapRoulette's upload summary.

        Raises:
            ValueError: ``tasks`` exceeds MapRoulette's limits, or the uploader
                wasn't configured to allow a legacy task reset.
            requests.HTTPError: MapRoulette rejected the upload.
        """
        if not self._allow_legacy_task_reset:
            raise ValueError(
                "Uploading replaces the complete task set. Set "
                "allow_legacy_task_reset=True only after deciding that legacy v2 "
                "task statuses and history may be reset."
            )
        action = f"Uploading tasks to challenge {challenge_id}"
        body = bytearray()
        for count, task in enumerate(tasks, start=1):
            if count > MAX_UPLOAD_TASKS:
                raise ValueError(
                    f"{action}: {count} tasks is over MapRoulette's limit of "
                    f"{MAX_UPLOAD_TASKS}. Lower the task limit."
                )
            line = (ndjson_line(task) + "\n").encode("utf-8")
            size = len(body) + len(line)
            if size > MAX_UPLOAD_BYTES:
                raise ValueError(
                    f"{action}: {size} bytes is over MapRoulette's limit of "
                    f"{MAX_UPLOAD_BYTES}. Lower the task limit."
                )
            body.extend(line)
        response = self._session.put(
            f"{self.base_url}/api/v3/challenges/{challenge_id}/tasks",
            data=gzip.compress(body),
            headers={
                "Authorization": f"Bearer {self._access_token}",
                "Content-Type": "application/x-ndjson",
                "Content-Encoding": "gzip",
            },
            timeout=_UPLOAD_TIMEOUT,
        )
        token_hint = (
            "Check the access token: it needs the challenges:write scope and write "
            "access to the challenge."
        )
        raise_for_status(
            response,
            action,
            {
                401: token_hint,
                403: token_hint,
                404: f"Check the challenge id: MapRoulette has no challenge "
                f"{challenge_id}.",
            },
        )
        return _json_object(response, "Upload")

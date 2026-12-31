"""Extraction from S3 and Athena, against moto: nothing here reaches AWS."""

import io
import json
import re
from dataclasses import replace

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from overture_testkit.errors import EngineError, ExtractError, SourceChangedError
from overture_testkit.extract import (
    EngineOptions,
    ExtractRequest,
    extract_fixture,
    refresh_fixture,
)
from overture_testkit.extract.engines import AthenaEngine, _partition_literal
from overture_testkit.extract.source import Location
from overture_testkit.extract.store import S3Store, bucket_region

from .extract_data import PLACES, RUN, VERSION, bundle, connectors, places, segments

REGION = "eu-west-3"
BUCKET = "litmus-src"
PLACE = "theme=places/type=place"
PINNED = f"s3://{BUCKET}/places/version={VERSION}/run={RUN}"


@pytest.fixture
def aws(tmp_path, monkeypatch):
    """Moto in process, with credentials, profiles and regions from tmp files only."""
    config = tmp_path / "aws-config"
    config.write_text(
        "[default]\n"
        "[profile litmus-test]\n"
        "aws_access_key_id = profile-key\n"
        "aws_secret_access_key = profile-secret\n"
        f"region = {REGION}\n"
    )
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-credentials"))
    for name in (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
        "AWS_SESSION_TOKEN",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        yield boto3.Session(region_name=REGION).client("s3")


def make_bucket(s3, name=BUCKET, versioned=False):
    s3.create_bucket(
        Bucket=name, CreateBucketConfiguration={"LocationConstraint": REGION}
    )
    if versioned:
        s3.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"}
        )


def make_public(s3, name=BUCKET):
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:ListBucket"],
                "Resource": [f"arn:aws:s3:::{name}", f"arn:aws:s3:::{name}/*"],
            }
        ],
    }
    s3.put_bucket_policy(Bucket=name, Policy=json.dumps(policy))


def upload(s3, local_root, prefix, bucket=BUCKET):
    for path in sorted(local_root.rglob("*")):
        if path.is_file():
            key = f"{prefix}/{path.relative_to(local_root).as_posix()}"
            s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())


def ids(path):
    return pq.read_table(path).column("id").to_pylist()


def place_request(source, **overrides):
    base = ExtractRequest(
        source=source, area="10,20,11,21", license="CDLA-Permissive-2.0"
    )
    return replace(base, **overrides)


def doc(result):
    """The result's litmus.json document, as plain JSON."""
    return json.loads(json.dumps(result.provenance))


@pytest.fixture
def places_bucket(aws, tmp_path):
    make_bucket(aws)
    bundle(tmp_path / "local", {PLACE: places(PLACES)}, files=2)
    upload(aws, tmp_path / "local", "places")
    return aws


def test_s3_anonymous_and_profile(tmp_path, places_bucket):
    source = f"{PINNED}/data/{PLACE}/"
    with pytest.raises(EngineError, match="403"):
        extract_fixture(
            place_request(source),
            tmp_path / "x",
            EngineOptions(anonymous=True, region=REGION),
        )
    make_public(places_bucket)
    out = tmp_path / "anonymous"
    result = extract_fixture(
        place_request(source), out, EngineOptions(anonymous=True, region=REGION)
    )
    assert ids(out / "data" / PLACE / "part-00000.parquet") == ["p1", "p2", "p3", "p5"]
    assert (out / "metadata.json").is_file() and (out / "success").is_file()
    extract = doc(result)["extract"]
    assert doc(result)["source"] == f"{PINNED}/data/{PLACE}"
    assert extract["engine"]["auth"] == "anonymous"
    assert extract["engine"]["region"] == REGION
    assert extract["bundle_root"] == PINNED
    assert extract["parts"][0]["objects"]["count"] == 2
    assert (
        f"read_parquet('{PINNED}/data/{PLACE}/**/*.parquet'"
        in extract["parts"][0]["queries"][0]
    )
    # The refresh reuses the recorded anonymous access and region.
    assert refresh_fixture(out, check=True).status == "matches"

    profiled = extract_fixture(
        place_request(source),
        tmp_path / "profile",
        EngineOptions(profile="litmus-test"),
    )
    engine = doc(profiled)["extract"]["engine"]
    assert (engine["auth"], engine["region"]) == ("credentials", REGION)
    assert "profile" not in json.dumps(engine)

    # Without a configured region, the bucket's comes from HeadBucket.
    detected = extract_fixture(place_request(source), tmp_path / "detected")
    assert doc(detected)["extract"]["engine"]["region"] == REGION

    single = f"{PINNED}/data/{PLACE}/part-00001-abc.c000.zstd.parquet"
    result = extract_fixture(
        place_request(single), tmp_path / "single", EngineOptions(region=REGION)
    )
    assert result.rows == 1


def test_s3_source_changes_and_errors(tmp_path, places_bucket):
    source = f"{PINNED}/data/{PLACE}"
    options = EngineOptions(region=REGION)
    out = tmp_path / "fixture"
    extract_fixture(place_request(source), out, options)
    key = f"places/version={VERSION}/run={RUN}/data/{PLACE}/part-00000-abc.c000.zstd.parquet"
    buffer = io.BytesIO()
    pq.write_table(places([("p7", 10.3, 20.3)]), buffer)
    places_bucket.put_object(Bucket=BUCKET, Key=key, Body=buffer.getvalue())
    with pytest.raises(SourceChangedError):
        refresh_fixture(out, check=True)

    with pytest.raises(ExtractError, match="has no Parquet files"):
        extract_fixture(
            place_request(f"{PINNED}/data/theme=none"), tmp_path / "x", options
        )
    with pytest.raises(EngineError, match="NoSuchBucket"):
        extract_fixture(
            place_request(f"s3://litmus-missing/version=1/run=2/data"),
            tmp_path / "x",
            options,
        )
    with pytest.raises(ExtractError, match="has no Parquet files"):
        extract_fixture(
            place_request(f"{PINNED}/data/{PLACE}/missing.parquet"),
            tmp_path / "x",
            options,
        )
    endpoint = extract_fixture(
        place_request(source),
        tmp_path / "endpoint",
        EngineOptions(region=REGION, endpoint_url=f"https://s3.{REGION}.amazonaws.com"),
    )
    assert doc(endpoint)["extract"]["engine"]["endpoint_url"].startswith("https://")


def test_s3_object_versions(tmp_path, aws):
    make_bucket(aws, "litmus-versioned", versioned=True)
    local = tmp_path / "local" / PLACE
    from .extract_data import write_files

    write_files(local, places(PLACES))
    upload(aws, tmp_path / "local", "places", bucket="litmus-versioned")
    source = f"s3://litmus-versioned/places/{PLACE}"
    options = EngineOptions(region=REGION)
    with pytest.raises(ExtractError, match="is not pinned"):
        extract_fixture(place_request(source), tmp_path / "x", options)
    out = tmp_path / "versioned"
    result = extract_fixture(
        place_request(source, pin_object_versions=True), out, options
    )
    assert doc(result)["extract"]["pin"] == {"kind": "object-versions"}
    (version,) = doc(result)["extract"]["parts"][0]["objects"]["versions"]
    assert version["path"] == "part-00000-abc.c000.zstd.parquet"
    assert version["version_id"] not in (None, "null")

    # Overwriting the object makes a new version; the refresh reads the pinned one.
    key = f"places/{PLACE}/part-00000-abc.c000.zstd.parquet"
    buffer = io.BytesIO()
    pq.write_table(places([("p8", 10.3, 20.3)]), buffer)
    aws.put_object(Bucket="litmus-versioned", Key=key, Body=buffer.getvalue())
    assert refresh_fixture(out, check=True).status == "matches"
    fresh = extract_fixture(
        place_request(source, pin_object_versions=True), tmp_path / "fresh", options
    )
    assert fresh.rows == 1

    single = extract_fixture(
        place_request(
            f"{source}/part-00000-abc.c000.zstd.parquet", pin_object_versions=True
        ),
        tmp_path / "single",
        options,
    )
    assert single.rows == 1

    aws.delete_object(
        Bucket="litmus-versioned", Key=key, VersionId=version["version_id"]
    )
    with pytest.raises(SourceChangedError, match="no longer exists"):
        refresh_fixture(out, check=True)

    make_bucket(aws, "litmus-plain")
    upload(aws, tmp_path / "local", "places", bucket="litmus-plain")
    with pytest.raises(ExtractError, match="does not keep versions"):
        extract_fixture(
            place_request(
                f"s3://litmus-plain/places/{PLACE}", pin_object_versions=True
            ),
            tmp_path / "x",
            options,
        )


def test_s3_store_details(aws):
    from botocore.exceptions import EndpointConnectionError

    make_bucket(aws)
    store = S3Store(aws)
    with pytest.raises(OSError):
        store.filesystem.info(f"{BUCKET}/missing.parquet")
    assert store.read_bytes(Location.parse(f"s3://{BUCKET}/missing")) is None
    assert store.filesystem.modified(f"{BUCKET}/x").year == 1970
    assert bucket_region(aws, "litmus-missing") is None

    class Unreachable:
        def head_bucket(self, **kwargs):
            raise EndpointConnectionError(endpoint_url="http://nowhere")

        head_object = head_bucket

    assert bucket_region(Unreachable(), BUCKET) is None
    with pytest.raises(EngineError, match="nowhere"):
        S3Store(Unreachable()).head(Location.parse(f"s3://{BUCKET}/k"))


# --- Athena ---------------------------------------------------------------------


class FakeAthena:
    """Runs each UNLOAD's SELECT with DuckDB over local Hive-partitioned copies of
    the Glue tables, and writes the result to (moto) S3, as Athena would."""

    def __init__(self, s3, tables, states=None):
        self.s3 = s3
        self.tables = tables
        self.states = list(states or ["QUEUED", "RUNNING", "SUCCEEDED"])
        self.queries = []
        self.stopped = []

    def start_query_execution(self, QueryString, WorkGroup, ResultConfiguration):
        self.queries.append(
            (QueryString, WorkGroup, ResultConfiguration["OutputLocation"])
        )
        match = re.fullmatch(
            r"UNLOAD \((.*)\) TO '(s3://[^']+)' WITH \(format = 'PARQUET', compression = 'SNAPPY'\)",
            QueryString,
            re.S,
        )
        assert match, QueryString
        inner, target = match.groups()
        for name, root in self.tables.items():
            inner = inner.replace(
                name,
                f"read_parquet('{root}/**/*.parquet', hive_partitioning = true, union_by_name = true)",
            )
        connection = duckdb.connect()
        result = connection.sql(inner).arrow()
        table = (
            result.read_all() if isinstance(result, pa.RecordBatchReader) else result
        )
        if table.num_rows:
            bucket, _, prefix = target[len("s3://") :].partition("/")
            buffer = io.BytesIO()
            pq.write_table(table, buffer)
            self.s3.put_object(
                Bucket=bucket, Key=f"{prefix}part-0.parquet", Body=buffer.getvalue()
            )
            self.s3.put_object(Bucket=bucket, Key=f"{prefix}_manifest", Body=b"")
        return {"QueryExecutionId": f"q{len(self.queries)}"}

    def get_query_execution(self, QueryExecutionId):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {
            "QueryExecution": {
                "Status": {"State": state, "StateChangeReason": "bad SQL"}
            }
        }

    def stop_query_execution(self, QueryExecutionId):
        self.stopped.append(QueryExecutionId)


class FakeSession:
    region_name = None

    def __init__(self, athena):
        self.athena = athena
        self.real = boto3.Session(region_name=REGION)

    def client(self, name, region_name=None, endpoint_url=None, config=None):
        if name == "athena":
            return self.athena
        return self.real.client(
            name, region_name=region_name, endpoint_url=endpoint_url, config=config
        )


ROADS = f"s3://{BUCKET}/roads/version={VERSION}/run={RUN}/data"
SEGMENT = "theme=transportation/type=segment"
CONNECTOR = "theme=transportation/type=connector"


@pytest.fixture
def athena(aws, tmp_path):
    make_bucket(aws)
    make_bucket(aws, "litmus-results")
    data = bundle(
        tmp_path / "roads",
        {
            SEGMENT: segments(
                [
                    ("s1", [(10.1, 20.1), (10.2, 20.2)], ["c1", "c2"]),
                    ("s2", [(10.2, 20.2), (12.0, 22.0)], ["c2", "c3"]),
                ]
            ),
            CONNECTOR: connectors(
                [("c1", 10.1, 20.1), ("c2", 10.2, 20.2), ("c3", 12.0, 22.0)]
            ),
        },
    )
    upload(aws, tmp_path / "roads", "roads")
    glue = boto3.client("glue", region_name=REGION)
    glue.create_database(DatabaseInput={"Name": "litmus"})
    for name, location, keys in [
        ("transportation", ROADS + "/", [("theme", "string"), ("type", "string")]),
        ("elsewhere", f"s3://{BUCKET}/other/", []),
    ]:
        glue.create_table(
            DatabaseName="litmus",
            TableInput={
                "Name": name,
                "StorageDescriptor": {"Location": location, "Columns": []},
                "PartitionKeys": [{"Name": k, "Type": t} for k, t in keys],
            },
        )
    fake = FakeAthena(aws, {'"litmus"."transportation"': data.as_posix()})
    return fake


def athena_options(fake, **overrides):
    base = EngineOptions(
        engine="athena",
        region=REGION,
        athena_workgroup="litmus-wg",
        athena_output="s3://litmus-results/athena",
        athena_tables={
            f"{ROADS}/{SEGMENT}": "litmus.transportation",
            f"{ROADS}/{CONNECTOR}/": "litmus.transportation",
        },
        session_factory=lambda **kwargs: FakeSession(fake),
    )
    return replace(base, **overrides)


def road_request(**overrides):
    base = ExtractRequest(
        source=f"{ROADS}/{SEGMENT}",
        area="10,20,10.5,20.5",
        license="ODbL-1.0",
        closure=("transportation-connectors",),
    )
    return replace(base, **overrides)


def test_athena_engine(tmp_path, athena, monkeypatch):
    monkeypatch.setattr(
        "overture_testkit.extract.engines.time.sleep", lambda seconds: None
    )
    out = tmp_path / "athena"
    result = extract_fixture(road_request(), out, athena_options(athena))
    data = out / "data" / "theme=transportation"
    assert ids(data / "type=segment" / "part-00000.parquet") == ["s1", "s2"]
    assert ids(data / "type=connector" / "part-00000.parquet") == ["c1", "c2", "c3"]
    assert (out / "metadata.json").is_file()

    extract = doc(result)["extract"]
    assert extract["engine"] == {
        "name": "athena",
        "workgroup": "litmus-wg",
        "output": "s3://litmus-results/athena",
        "region": REGION,
        "tables": {
            f"{ROADS}/{CONNECTOR}": "litmus.transportation",
            f"{ROADS}/{SEGMENT}": "litmus.transportation",
        },
    }
    segment_query = extract["parts"][0]["queries"][0]
    assert segment_query.startswith(
        'SELECT "id", "bbox", "geometry", "connectors" FROM "litmus"."transportation"'
    )
    assert (
        '"theme" = \'transportation\' AND "type" = \'segment\' AND ("bbox"."xmin" <= 10.5'
        in segment_query
    )
    query, workgroup, output = athena.queries[0]
    assert query.startswith("UNLOAD (SELECT")
    assert "TO 's3://litmus-results/athena/litmus-extract/" in query
    assert (workgroup, output) == ("litmus-wg", "s3://litmus-results/athena/")

    # The same fixture, re-extracted with Athena and then with DuckDB, matches.
    assert refresh_fixture(out, athena_options(athena), check=True).status == "matches"
    duckdb_options = EngineOptions(engine="duckdb", region=REGION)
    assert refresh_fixture(out, duckdb_options, check=True).status == "matches"

    empty = extract_fixture(
        road_request(area="0,0,1,1", closure=()),
        tmp_path / "empty",
        athena_options(athena),
    )
    assert empty.rows == 0
    assert pq.read_table(
        tmp_path / "empty" / "data" / SEGMENT / "part-00000.parquet"
    ).column_names == [
        "id",
        "bbox",
        "geometry",
        "connectors",
    ]


def test_athena_engine_errors(tmp_path, athena, monkeypatch):
    monkeypatch.setattr(
        "overture_testkit.extract.engines.time.sleep", lambda seconds: None
    )
    for overrides, message in [
        ({"athena_workgroup": None}, "neither has a default"),
        ({"athena_output": None}, "neither has a default"),
        ({"athena_output": "/tmp/results"}, "must be an s3:// location"),
        ({"athena_tables": {}}, "--athena-table"),
        ({"athena_tables": {f"{ROADS}/{SEGMENT}": "nodot"}}, "DATABASE.TABLE"),
        (
            {"athena_tables": {f"{ROADS}/{SEGMENT}": "litmus.elsewhere"}},
            "does not hold",
        ),
        ({"athena_tables": {f"{ROADS}/{SEGMENT}": "litmus.missing"}}, "EntityNotFound"),
    ]:
        error = EngineError if "EntityNotFound" in message else ExtractError
        with pytest.raises(error, match=message):
            extract_fixture(
                road_request(), tmp_path / "x", athena_options(athena, **overrides)
            )

    glue = boto3.client("glue", region_name=REGION)
    glue.create_table(
        DatabaseName="litmus",
        TableInput={
            "Name": "unpartitioned",
            "StorageDescriptor": {"Location": ROADS, "Columns": []},
        },
    )
    tables = {f"{ROADS}/{SEGMENT}": "litmus.unpartitioned"}
    with pytest.raises(ExtractError, match="not one of its partitions"):
        extract_fixture(
            road_request(), tmp_path / "x", athena_options(athena, athena_tables=tables)
        )

    athena.states = ["FAILED"]
    with pytest.raises(EngineError, match="failed: bad SQL"):
        extract_fixture(road_request(), tmp_path / "x", athena_options(athena))
    athena.states = ["RUNNING"]
    with pytest.raises(EngineError, match="did not finish in 0s"):
        extract_fixture(
            road_request(), tmp_path / "x", athena_options(athena, athena_timeout=0)
        )
    assert athena.stopped


def test_partition_literals():
    assert _partition_literal("int", "2026") == "2026"
    assert _partition_literal("bigint", "-1") == "-1"
    assert _partition_literal("string", "x'y") == "'x''y'"
    assert _partition_literal("date", "2026-01-01") == "'2026-01-01'"
    with pytest.raises(ExtractError, match="is not a int"):
        _partition_literal("int", "abc")
    with pytest.raises(ExtractError, match="DATABASE.TABLE"):
        AthenaEngine(
            None,
            region=None,
            workgroup="w",
            output="s3://b/o",
            tables={"s3://b/x": "a.b.c"},
        )

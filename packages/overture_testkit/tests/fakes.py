"""JVM-free stand-ins for the parts of a SparkSession the runner touches."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse
import socket as _socket

_REAL_GETADDRINFO = _socket.getaddrinfo


class FakeHadoopConf:
    def __init__(self, values=None):
        self.values = dict(values or {})

    def getRaw(self, name):
        return self.values.get(name)

    def set(self, name, value):
        self.values[name] = value

    def unset(self, name):
        self.values.pop(name, None)


class FakeJsc:
    def __init__(self, conf):
        self._conf = conf

    def hadoopConfiguration(self):
        return self._conf


class FakeContext:
    def __init__(self):
        self._jsc = object()


class FakeConf:
    def __init__(self, master="local[2]", zone="UTC"):
        self.values = {"spark.master": master, "spark.sql.session.timeZone": zone}

    def get(self, key, default=None):
        return self.values.get(key, default)


class FakeCatalog:
    def __init__(self, sedona=True):
        self.sedona = sedona

    def functionExists(self, name):
        return self.sedona


class FakeRow(dict[str, object]):
    def asDict(self, recursive=False):
        return dict(self)


@dataclass
class FakeSchema:
    fields: list[dict[str, object]]

    def json(self):
        return json.dumps({"type": "struct", "fields": self.fields})


@dataclass
class FakeFrame:
    rows: list[FakeRow]
    fields: list[dict[str, object]] = field(default_factory=list)

    @property
    def columns(self):
        return [f["name"] for f in self.fields]

    @property
    def schema(self):
        return FakeSchema(self.fields)

    def drop(self, *names):
        return FakeFrame(
            [
                FakeRow({k: v for k, v in r.items() if k not in names})
                for r in self.rows
            ],
            [f for f in self.fields if f["name"] not in names],
        )

    def limit(self, n):
        return FakeFrame(self.rows[:n], self.fields)

    def collect(self):
        return list(self.rows)


class FakeReader:
    def __init__(self, spark):
        self.spark = spark

    def format(self, name):
        return self

    def options(self, **options):
        return self

    def load(self, uri):
        path = Path(urlparse(uri).path)
        document = json.loads((path / "data.json").read_text())
        return FakeFrame([FakeRow(r) for r in document["rows"]], document["fields"])


class FakeSpark:
    """Enough of a SparkSession for the runner, reading JSON written by fake jobs."""

    def __init__(self, master="local[2]", sedona=True, hadoop=None, zone="UTC"):
        self._sc = FakeContext()
        self.sparkContext = self._sc
        self.conf = FakeConf(master, zone)
        self.catalog = FakeCatalog(sedona)
        self.hadoop = FakeHadoopConf(hadoop)
        self._jsc = FakeJsc(self.hadoop)
        self.read = FakeReader(self)

    def stop(self):
        self._sc._jsc = None


def write_fake_output(uri, rows, fields):
    path = Path(urlparse(uri).path)
    path.mkdir(parents=True, exist_ok=True)
    (path / "data.json").write_text(json.dumps({"rows": rows, "fields": fields}))


def field_of(name, dtype="string", nullable=True):
    return {"name": name, "type": dtype, "nullable": nullable, "metadata": {}}


class FakeResult:
    def __init__(self, success, exception=None, traceback=None):
        self.isSuccess = success
        self.exception = exception
        self.exception_traceback = traceback or []


class RowsJob:
    """Writes the rows given in params to output_uri, after reading input_uri."""

    def __init__(self):
        self.spark = None

    def run(self, params):
        print(f"RowsJob params {sorted(params)}")
        source = Path(urlparse(params["input_uri"]).path)
        assert source.exists(), source
        rows = params.get("rows", [{"id": 1, "name": "a"}])
        write_fake_output(
            params["output_uri"], rows, [field_of("id", "integer"), field_of("name")]
        )
        return FakeResult(True)


class CopyJob:
    """Copies the fake output at input_uri to output_uri."""

    def __init__(self):
        self.spark = None

    def run(self, params):
        source = Path(urlparse(params["input_uri"]).path) / "data.json"
        target = Path(urlparse(params["output_uri"]).path)
        target.mkdir(parents=True, exist_ok=True)
        (target / "data.json").write_text(source.read_text())
        return FakeResult(True)


class FailingJob:
    def __init__(self):
        self.spark = None

    def run(self, params):
        print("about to fail")
        try:
            raise ValueError("boom")
        except ValueError as exc:
            return FakeResult(
                False, exc, ["Traceback (most recent call last):", "ValueError: boom"]
            )


class RaisingJob:
    def run(self, params):
        raise RuntimeError("exploded")


class MethodResultJob:
    def __init__(self):
        self.spark = None

    def run(self, params):
        result = FakeResult(True)
        result.isSuccess = lambda: False
        return result


class NetworkJob:
    def __init__(self):
        self.spark = None

    def run(self, params):
        import socket

        try:
            socket.create_connection(("203.0.113.10", 443), timeout=1)
        except OSError:
            pass
        write_fake_output(params["output_uri"], [], [field_of("id", "integer")])
        return FakeResult(True)


class GuardProbeJob:
    """Records whether the socket guard is installed."""

    guarded = None

    def __init__(self):
        self.spark = None

    def run(self, params):
        import socket

        GuardProbeJob.guarded = socket.getaddrinfo is not _REAL_GETADDRINFO
        write_fake_output(params["output_uri"], [], [field_of("id", "integer")])
        return FakeResult(True)


class EnvJob:
    """Records the AWS environment it sees."""

    seen: dict[str, str] = {}
    platform = None

    def __init__(self):
        self.spark = None
        self.spark_platform = None

    def run(self, params):
        import os

        EnvJob.seen = {k: v for k, v in os.environ.items() if k.startswith("AWS_")}
        EnvJob.platform = self.spark_platform
        write_fake_output(params["output_uri"], [], [field_of("id", "integer")])
        return FakeResult(True)


NOT_A_CLASS = 42


class NoRun:
    pass

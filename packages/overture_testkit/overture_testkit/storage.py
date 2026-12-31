"""Run-scoped storage for fixtures and outputs.

``local`` storage stages fixtures in the run directory and gives jobs
``file://`` URIs. ``s3`` storage starts moto's S3-compatible server on a
random loopback port, uploads fixtures to a fake bucket and gives jobs
``s3://`` URIs; Spark reaches it through S3A, and boto3 through
``AWS_ENDPOINT_URL``, both with dummy keys.

In both modes the run points S3A at loopback with dummy keys and no
filesystem cache, so a job cannot reach real S3 even through a session built
with real credentials; in ``local`` mode the endpoint is a closed port.
"""

from __future__ import annotations

import logging
import shutil
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any

from overture_testkit.errors import SetupError
from overture_testkit.fixtures import Fixture, stage_fixture
from overture_testkit.hermetic import (
    FAKE_ACCESS_KEY,
    FAKE_REGION,
    FAKE_SECRET_KEY,
    closed_loopback_port,
)
from overture_testkit.scenario import StorageMode

if TYPE_CHECKING:
    from moto.server import ThreadedMotoServer

FAKE_BUCKET = "litmus-local"
"""The bucket on the loopback S3 endpoint; it exists nowhere else."""

S3A_FILESYSTEM = "org.apache.hadoop.fs.s3a.S3AFileSystem"
S3A_SIMPLE_CREDENTIALS = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"


def s3a_settings(endpoint: str, *, fail_fast: bool = False) -> dict[str, str]:
    """Hadoop settings that point S3A at a loopback endpoint with dummy keys.

    Args:
        endpoint: ``http://127.0.0.1:<port>``.
        fail_fast: Disable retries, for an endpoint nothing listens on.

    Returns:
        Hadoop configuration entries.
    """
    settings = {
        "fs.s3a.endpoint": endpoint,
        "fs.s3a.path.style.access": "true",
        "fs.s3a.connection.ssl.enabled": "false",
        "fs.s3a.aws.credentials.provider": S3A_SIMPLE_CREDENTIALS,
        "fs.s3a.access.key": FAKE_ACCESS_KEY,
        "fs.s3a.secret.key": FAKE_SECRET_KEY,
        "fs.s3a.impl.disable.cache": "true",
        "fs.s3.impl": S3A_FILESYSTEM,
        "fs.s3.impl.disable.cache": "true",
    }
    if fail_fast:
        settings.update(
            {
                "fs.s3a.attempts.maximum": "0",
                "fs.s3a.retry.limit": "0",
                "fs.s3a.connection.establish.timeout": "1000",
            }
        )
    return settings


class Storage(ABC):
    """Where one run's fixtures and outputs live.

    Attributes:
        mode: The storage mode.
        run_dir: The run's local directory.
        run_id: Unique id of the run.
    """

    mode: StorageMode

    def __init__(self, run_dir: Path, run_id: str) -> None:
        self.run_dir = run_dir
        self.run_id = run_id
        self.staging = run_dir / "data"

    @abstractmethod
    def fixture_uri(self, relative: str) -> str:
        """URI of a staged fixture path, relative to the scenario directory."""

    @abstractmethod
    def output_uri(self, name: str) -> str:
        """URI of an output location; nothing exists there yet."""

    @abstractmethod
    def hadoop_settings(self) -> dict[str, str]:
        """Hadoop settings to apply for the run."""

    def environment(self) -> dict[str, str]:
        """Environment variables to set for the run."""
        return {}

    def stage(self, fixtures: list[Fixture]) -> None:
        """Copy fixtures, without ``litmus.json``, into the run's staging area."""
        for fixture in fixtures:
            stage_fixture(
                fixture.root, self.staging / "fixtures" / fixture.relative_root
            )

    def keep(self) -> None:
        """Make the run's outputs available under ``run_dir`` for inspection."""

    def close(self) -> None:
        """Release the storage's resources."""


def local_uri(path: Path) -> str:
    """A ``file://`` URI that Spark and Hadoop read as written.

    ``Path.as_uri()`` percent-encodes characters such as ``=``, and Hadoop
    does not decode them, so a Hive-style directory such as ``theme=places``
    would not be found.

    Args:
        path: A local path.

    Returns:
        ``file://`` followed by the absolute POSIX path.
    """
    return "file://" + path.absolute().as_posix()


class LocalStorage(Storage):
    """Fixtures and outputs in the run directory, as ``file://`` URIs."""

    mode: StorageMode = "local"

    def fixture_uri(self, relative: str) -> str:
        """``file://`` URI of a staged fixture path."""
        return local_uri(self.staging / "fixtures" / relative)

    def output_uri(self, name: str) -> str:
        """``file://`` URI under the run directory."""
        return local_uri(self.staging / "outputs" / name)

    def hadoop_settings(self) -> dict[str, str]:
        """S3A pointed at a closed loopback port, so S3 access fails fast."""
        return s3a_settings(
            f"http://127.0.0.1:{closed_loopback_port()}", fail_fast=True
        )


class S3Storage(Storage):
    """Fixtures and outputs on an in-process S3 endpoint on loopback.

    Attributes:
        endpoint: The endpoint URL.
        prefix: Key prefix of this run in ``FAKE_BUCKET``.
    """

    mode: StorageMode = "s3"

    def __init__(self, run_dir: Path, run_id: str) -> None:
        super().__init__(run_dir, run_id)
        try:
            import boto3
            from moto.server import ThreadedMotoServer
        except ImportError as exc:
            raise SetupError(
                "`storage: s3` needs moto and boto3: install overture-testkit[s3]."
            ) from exc
        # werkzeug logs every request at INFO through its own handler.
        self._werkzeug = logging.getLogger("werkzeug")
        self._werkzeug_level = self._werkzeug.level
        self._werkzeug.setLevel(logging.WARNING)
        self._server: ThreadedMotoServer = ThreadedMotoServer(
            ip_address="127.0.0.1", port=0, verbose=False
        )
        self._server.start()
        host, port = self._server.get_host_and_port()
        self.endpoint = f"http://{host}:{port}"
        self.prefix = f"runs/{run_id}"
        try:
            self._client: Any = boto3.session.Session(
                aws_access_key_id=FAKE_ACCESS_KEY,
                aws_secret_access_key=FAKE_SECRET_KEY,
                region_name=FAKE_REGION,
            ).client("s3", endpoint_url=self.endpoint)
            # moto keeps state per process, so an earlier run may have made it.
            buckets = self._client.list_buckets().get("Buckets", [])
            if FAKE_BUCKET not in {bucket["Name"] for bucket in buckets}:
                self._client.create_bucket(Bucket=FAKE_BUCKET)
        except Exception:
            self._stop()
            raise

    def _uri(self, *parts: str) -> str:
        return f"s3://{FAKE_BUCKET}/{'/'.join((self.prefix, *parts))}"

    def fixture_uri(self, relative: str) -> str:
        """``s3://`` URI of an uploaded fixture path."""
        return self._uri("fixtures", relative)

    def output_uri(self, name: str) -> str:
        """``s3://`` URI under the run's prefix."""
        return self._uri("outputs", name)

    def hadoop_settings(self) -> dict[str, str]:
        """S3A pointed at the loopback endpoint."""
        return s3a_settings(self.endpoint)

    def environment(self) -> dict[str, str]:
        """boto3 settings for the loopback endpoint, with dummy keys."""
        return {
            "AWS_ACCESS_KEY_ID": FAKE_ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": FAKE_SECRET_KEY,
            "AWS_DEFAULT_REGION": FAKE_REGION,
            "AWS_REGION": FAKE_REGION,
            "AWS_ENDPOINT_URL": self.endpoint,
            "AWS_ENDPOINT_URL_S3": self.endpoint,
        }

    def stage(self, fixtures: list[Fixture]) -> None:
        """Stage fixtures locally, then upload them under the run's prefix."""
        super().stage(fixtures)
        root = self.staging / "fixtures"
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            key = f"{self.prefix}/fixtures/{path.relative_to(root).as_posix()}"
            self._client.upload_file(str(path), FAKE_BUCKET, key)

    def _keys(self) -> list[str]:
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=FAKE_BUCKET, Prefix=f"{self.prefix}/"):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return keys

    def keep(self) -> None:
        """Download the run's objects to ``run_dir/s3/<bucket>/``."""
        for key in self._keys():
            target = self.run_dir / "s3" / FAKE_BUCKET / key
            target.parent.mkdir(parents=True, exist_ok=True)
            self._client.download_file(FAKE_BUCKET, key, str(target))

    def close(self) -> None:
        """Delete the run's objects and stop the endpoint."""
        try:
            keys = self._keys()
            for start in range(0, len(keys), 1000):
                self._client.delete_objects(
                    Bucket=FAKE_BUCKET,
                    Delete={
                        "Objects": [{"Key": key} for key in keys[start : start + 1000]]
                    },
                )
        finally:
            self._stop()

    def _stop(self) -> None:
        self._server.stop()
        self._werkzeug.setLevel(self._werkzeug_level)


def make_storage(mode: StorageMode, run_dir: Path, run_id: str) -> Storage:
    """Create the storage for a run.

    Raises:
        SetupError: If ``s3`` storage's dependencies are missing.
    """
    if mode == "s3":
        return S3Storage(run_dir, run_id)
    return LocalStorage(run_dir, run_id)


def remove_tree(path: Path) -> None:
    """Delete a run directory, ignoring files that are already gone."""
    shutil.rmtree(path, ignore_errors=True)

"""Hermetic runs: credential isolation, a loopback-only socket guard, and an
offline JVM.

During a run, ``hermetic_environment`` removes every ``AWS_*`` variable,
points the AWS config and credentials files at an empty file, disables the
EC2 metadata service, and drops boto3's cached default session; everything is
restored afterwards. ``SocketGuard`` makes Python refuse connections and name
lookups for anything but loopback addresses and records what it blocked.
``offline_java_options`` routes a new JVM's HTTP(S) to non-loopback hosts
through a closed loopback port, so nothing in it can download or reach AWS.
"""

from __future__ import annotations

import atexit
import ipaddress
import os
import socket
import sys
import tempfile
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from pathlib import Path
from types import TracebackType
from typing import Any, Self

from overture_testkit.errors import NetworkBlockedError

FAKE_ACCESS_KEY = "litmus"
"""Dummy access key given to clients of the loopback S3 endpoint."""

FAKE_SECRET_KEY = "litmus"
"""Dummy secret key given to clients of the loopback S3 endpoint."""

FAKE_REGION = "us-east-1"
"""Region name given to clients of the loopback S3 endpoint."""

LOOPBACK_NON_PROXY_HOSTS = "localhost|127.*|[::1]"
"""JVM ``http.nonProxyHosts`` value that exempts loopback from the proxy."""

_LOOPBACK_NAMES = {
    "localhost",
    "localhost.localdomain",
    "ip6-localhost",
    "ip6-loopback",
}
_empty_file: Path | None = None


def empty_file() -> Path:
    """An empty file private to this process, for AWS config file variables.

    The AWS SDKs log errors for the null device, but read an empty file as
    "no profiles". The file is removed when the process exits.
    """
    global _empty_file
    if _empty_file is None or not _empty_file.is_file():
        handle, name = tempfile.mkstemp(prefix="litmus-empty-aws-")
        os.close(handle)
        _empty_file = Path(name)
        atexit.register(_empty_file.unlink, missing_ok=True)
    return _empty_file


def _restore_environ(saved: Mapping[str, str]) -> None:
    for name in [name for name in os.environ if name not in saved]:
        del os.environ[name]
    for name, value in saved.items():
        if os.environ.get(name) != value:
            os.environ[name] = value


@contextmanager
def hermetic_environment(
    overrides: Mapping[str, str] | None = None,
) -> Generator[None, None, None]:
    """Run a block without AWS credentials or configuration.

    Removes every ``AWS_*`` variable, points ``AWS_CONFIG_FILE`` and
    ``AWS_SHARED_CREDENTIALS_FILE`` at an empty file, sets
    ``AWS_EC2_METADATA_DISABLED`` to ``true``, applies *overrides*, and clears
    ``boto3.DEFAULT_SESSION``. On exit the whole environment, including
    changes the block made, and boto3's default session are restored.

    Args:
        overrides: Variables to set after the AWS ones are removed, such as a
            loopback ``AWS_ENDPOINT_URL`` and dummy keys.

    Yields:
        Nothing; the environment is hermetic inside the block.
    """
    saved = dict(os.environ)
    boto3_module = sys.modules.get("boto3")
    saved_session = getattr(boto3_module, "DEFAULT_SESSION", None)
    try:
        for name in [name for name in os.environ if name.startswith("AWS_")]:
            del os.environ[name]
        empty = str(empty_file())
        os.environ["AWS_CONFIG_FILE"] = empty
        os.environ["AWS_SHARED_CREDENTIALS_FILE"] = empty
        os.environ["AWS_EC2_METADATA_DISABLED"] = "true"
        os.environ.update(overrides or {})
        if boto3_module is not None:
            setattr(boto3_module, "DEFAULT_SESSION", None)
        yield
    finally:
        _restore_environ(saved)
        boto3_module = sys.modules.get("boto3")
        if boto3_module is not None:
            setattr(boto3_module, "DEFAULT_SESSION", saved_session)


def pyspark_python_defaults() -> dict[str, str]:
    """Interpreter variables for a new Spark session, where unset.

    PySpark starts Python workers with ``PYSPARK_PYTHON`` (default
    ``python3``), which in a virtual environment can be a different
    interpreter than the driver's and fail with a version mismatch.

    Returns:
        ``PYSPARK_PYTHON`` and ``PYSPARK_DRIVER_PYTHON`` mapped to
        ``sys.executable``, for whichever of them the environment leaves
        unset or empty.
    """
    return {
        name: sys.executable
        for name in ("PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON")
        if not os.environ.get(name)
    }


def is_loopback_host(host: object) -> bool:
    """Whether *host* names this machine's loopback interface.

    Args:
        host: A host name or IP address, as passed to ``connect`` or
            ``getaddrinfo``. ``None``, ``""`` and unspecified addresses count
            as loopback.

    Returns:
        True for loopback names and addresses.
    """
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    if host is None or host == "":
        return True
    if not isinstance(host, str):
        return False
    name = host.strip("[]").split("%", 1)[0].lower()
    if name in _LOOPBACK_NAMES or name.endswith(".localhost"):
        return True
    try:
        address = ipaddress.ip_address(name)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address.is_loopback or address.is_unspecified


def _describe(address: object) -> str:
    if isinstance(address, tuple) and len(address) >= 2:
        return f"{address[0]}:{address[1]}"
    return str(address)


class SocketGuard:
    """Refuse non-loopback connections and name lookups from Python.

    While active, ``socket.socket.connect``, ``connect_ex`` and ``sendto``
    and ``socket.getaddrinfo`` raise ``NetworkBlockedError`` for any address
    that is not loopback. Looking up this machine's own host name is
    allowed, so logging code that does so keeps working; connecting to the
    result still has to be loopback. Unix sockets are allowed. Every refused
    address is recorded in ``blocked``.

    Attributes:
        blocked: Addresses refused so far, as ``host:port``.
    """

    def __init__(self) -> None:
        self.blocked: list[str] = []
        self._saved: dict[str, Any] = {}

    def _check(self, address: object) -> None:
        if isinstance(address, tuple) and address and not is_loopback_host(address[0]):
            described = _describe(address)
            self.blocked.append(described)
            raise NetworkBlockedError(described)

    def __enter__(self) -> Self:
        guard = self
        real_connect = socket.socket.connect
        real_connect_ex = socket.socket.connect_ex
        real_sendto = socket.socket.sendto
        real_getaddrinfo = socket.getaddrinfo
        own_name = socket.gethostname().lower()
        self._saved = {
            "connect": real_connect,
            "connect_ex": real_connect_ex,
            "sendto": real_sendto,
            "getaddrinfo": real_getaddrinfo,
        }

        def connect(sock: socket.socket, address: Any) -> None:
            guard._check(address)
            return real_connect(sock, address)

        def connect_ex(sock: socket.socket, address: Any) -> int:
            guard._check(address)
            return real_connect_ex(sock, address)

        def sendto(sock: socket.socket, *args: Any) -> int:
            if args:
                guard._check(args[-1])
            return real_sendto(sock, *args)

        def getaddrinfo(host: Any, *args: Any, **kwargs: Any) -> Any:
            own = isinstance(host, str) and host.lower() == own_name
            if not own and not is_loopback_host(host):
                port = args[0] if args else kwargs.get("port")
                described = f"{host}:{port}"
                guard.blocked.append(described)
                raise NetworkBlockedError(described)
            return real_getaddrinfo(host, *args, **kwargs)

        _set(socket.socket, "connect", connect)
        _set(socket.socket, "connect_ex", connect_ex)
        _set(socket.socket, "sendto", sendto)
        _set(socket, "getaddrinfo", getaddrinfo)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        _set(socket.socket, "connect", self._saved["connect"])
        _set(socket.socket, "connect_ex", self._saved["connect_ex"])
        _set(socket.socket, "sendto", self._saved["sendto"])
        _set(socket, "getaddrinfo", self._saved["getaddrinfo"])


def _set(owner: object, name: str, value: Callable[..., Any]) -> None:
    setattr(owner, name, value)


def closed_loopback_port() -> int:
    """A loopback TCP port nothing is listening on.

    Returns:
        A port that was free a moment ago; connections to it are refused.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def offline_java_options(port: int) -> str:
    """JVM options that send HTTP(S) through a closed loopback port.

    Ivy and the AWS SDK both honour these properties, so anything that would
    download from, or connect to, a non-loopback host fails fast instead.
    Loopback hosts bypass the proxy.

    Args:
        port: A closed loopback port, see ``closed_loopback_port``.

    Returns:
        Options for ``spark.driver.extraJavaOptions``.
    """
    proxies = [
        f"-D{scheme}.proxy{part}={value}"
        for scheme in ("http", "https")
        for part, value in (("Host", "127.0.0.1"), ("Port", str(port)))
    ]
    # The AWS SDK reads these properties too, but only skips the proxy for
    # hosts listed explicitly, so loopback S3 needs this to bypass it.
    return " ".join([*proxies, f"-Dhttp.nonProxyHosts={LOOPBACK_NON_PROXY_HOSTS}"])

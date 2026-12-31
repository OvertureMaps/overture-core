import os
import socket
import sys
import types

import pytest

from overture_testkit.errors import NetworkBlockedError
from overture_testkit.hermetic import (
    LOOPBACK_NON_PROXY_HOSTS,
    SocketGuard,
    closed_loopback_port,
    empty_file,
    hermetic_environment,
    is_loopback_host,
    offline_java_options,
    pyspark_python_defaults,
)


def test_hermetic_environment_strips_and_restores(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "real")
    monkeypatch.setenv("AWS_PROFILE", "prod")
    monkeypatch.setenv("AWS_CONFIG_FILE", "/home/me/.aws/config")
    monkeypatch.setenv("UNRELATED", "kept")
    monkeypatch.delenv("AWS_EC2_METADATA_DISABLED", raising=False)
    before = dict(os.environ)
    with hermetic_environment({"AWS_ENDPOINT_URL": "http://127.0.0.1:1"}):
        assert "AWS_ACCESS_KEY_ID" not in os.environ
        assert "AWS_PROFILE" not in os.environ
        assert os.environ["AWS_CONFIG_FILE"] == str(empty_file())
        assert os.environ["AWS_SHARED_CREDENTIALS_FILE"] == str(empty_file())
        assert os.environ["AWS_EC2_METADATA_DISABLED"] == "true"
        assert os.environ["AWS_ENDPOINT_URL"] == "http://127.0.0.1:1"
        assert os.environ["UNRELATED"] == "kept"
        os.environ["UNRELATED"] = "changed"
        os.environ["ADDED_BY_JOB"] = "1"
    assert dict(os.environ) == before


def test_hermetic_environment_restores_after_errors(monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "real")
    with pytest.raises(RuntimeError):
        with hermetic_environment():
            raise RuntimeError("job crashed")
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == "real"


def test_hermetic_environment_resets_boto3_default_session(monkeypatch):
    fake_boto3 = types.ModuleType("boto3")
    cached = object()
    setattr(fake_boto3, "DEFAULT_SESSION", cached)
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)
    with hermetic_environment():
        assert getattr(fake_boto3, "DEFAULT_SESSION") is None
        setattr(fake_boto3, "DEFAULT_SESSION", object())
    assert getattr(fake_boto3, "DEFAULT_SESSION") is cached


def test_empty_file_is_empty_and_reused():
    path = empty_file()
    assert path.read_text() == ""
    assert empty_file() == path
    path.unlink()
    assert empty_file() != path


def test_pyspark_python_defaults(monkeypatch):
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.setenv("PYSPARK_DRIVER_PYTHON", "")
    assert pyspark_python_defaults() == {
        "PYSPARK_PYTHON": sys.executable,
        "PYSPARK_DRIVER_PYTHON": sys.executable,
    }
    monkeypatch.setenv("PYSPARK_PYTHON", "/opt/python")
    monkeypatch.setenv("PYSPARK_DRIVER_PYTHON", "/opt/python")
    assert pyspark_python_defaults() == {}


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("127.0.0.1", True),
        ("127.8.9.10", True),
        ("::1", True),
        ("[::1]", True),
        ("::ffff:127.0.0.1", True),
        ("0.0.0.0", True),
        ("", True),
        (None, True),
        (b"localhost", True),
        ("LOCALHOST", True),
        ("api.localhost", True),
        ("fe80::1%lo0", False),
        ("10.0.0.1", False),
        ("203.0.113.10", False),
        ("s3.amazonaws.com", False),
        (12, False),
    ],
)
def test_is_loopback_host(host, expected):
    assert is_loopback_host(host) is expected


@pytest.fixture
def loopback_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(4)  # the backlog completes connections without accept()
    yield server.getsockname()
    server.close()


def test_socket_guard_blocks_non_loopback_and_allows_loopback(loopback_server):
    originals = (
        socket.socket.connect,
        socket.socket.connect_ex,
        socket.socket.sendto,
        socket.getaddrinfo,
    )
    with SocketGuard() as guard:
        with socket.create_connection(loopback_server, timeout=2):
            pass
        with pytest.raises(NetworkBlockedError) as info:
            socket.create_connection(("203.0.113.10", 443), timeout=1)
        assert "203.0.113.10:443" in str(info.value)
        assert isinstance(info.value, ConnectionRefusedError)
        with pytest.raises(NetworkBlockedError):
            socket.getaddrinfo("s3.amazonaws.com", 443)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        with pytest.raises(NetworkBlockedError):
            sock.connect_ex(("198.51.100.1", 80))
        sock.close()
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        with pytest.raises(NetworkBlockedError):
            udp.sendto(b"x", ("198.51.100.2", 53))
        assert udp.sendto(b"x", ("127.0.0.1", closed_loopback_port())) == 1
        udp.close()
        assert socket.getaddrinfo("localhost", 80)
    assert guard.blocked == [
        "203.0.113.10:443",
        "s3.amazonaws.com:443",
        "198.51.100.1:80",
        "198.51.100.2:53",
    ]
    assert (
        socket.socket.connect,
        socket.socket.connect_ex,
        socket.socket.sendto,
        socket.getaddrinfo,
    ) == originals


def test_socket_guard_allows_looking_up_this_host(monkeypatch):
    looked_up = []
    monkeypatch.setattr(
        socket, "getaddrinfo", lambda host, *args: looked_up.append(host) or []
    )
    with SocketGuard() as guard:
        socket.getaddrinfo(socket.gethostname().upper(), None)
        with pytest.raises(NetworkBlockedError):
            socket.getaddrinfo("example.com", 80)
    assert looked_up == [socket.gethostname().upper()]
    assert guard.blocked == ["example.com:80"]


def test_socket_guard_allows_loopback_connect_ex(loopback_server):
    with SocketGuard() as guard:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        assert sock.connect_ex(loopback_server) == 0
        sock.close()
    assert guard.blocked == []


def test_closed_loopback_port_refuses_connections():
    port = closed_loopback_port()
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", port), timeout=2)


def test_offline_java_options():
    options = offline_java_options(4321).split(" ")
    assert options == [
        "-Dhttp.proxyHost=127.0.0.1",
        "-Dhttp.proxyPort=4321",
        "-Dhttps.proxyHost=127.0.0.1",
        "-Dhttps.proxyPort=4321",
        f"-Dhttp.nonProxyHosts={LOOPBACK_NON_PROXY_HOSTS}",
    ]

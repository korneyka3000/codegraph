"""local_server без настоящего сервера: когда запускать нельзя и что бывает при неудаче."""

from __future__ import annotations

import socket
import subprocess
import time
from pathlib import Path

import pytest

from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb import local_server
from codegraph.stores.falkordb.connection import StoreUnavailable, connect


def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return s.getsockname()[1]


@pytest.fixture
def launches(monkeypatch, tmp_path) -> list[list[str]]:
    """Пакет «установлен», а запуск только записывается: сервер после него не появится."""
    calls: list[list[str]] = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        assert kwargs["stdout"] == subprocess.DEVNULL  # под serve stdout -- канал MCP
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(local_server, "bin_dir", lambda: Path("/pkg/bin"))
    monkeypatch.setattr(local_server, "data_dir", lambda port: tmp_path / str(port))
    monkeypatch.setattr(local_server, "START_TIMEOUT_S", 0.3)
    monkeypatch.setattr(local_server.subprocess, "run", run)
    return calls


def test_refused_local_port_starts_the_server_and_waiting_for_it_is_bounded(launches, tmp_path):
    port = _free_port()
    started = time.monotonic()
    with pytest.raises(StoreUnavailable, match="redis.log"):
        connect(FalkorDBConfig(port=port))
    assert time.monotonic() - started < 3
    [cmd] = launches
    assert cmd[0] == "/pkg/bin/redis-server"
    assert cmd[cmd.index("--port") + 1] == str(port)
    assert cmd[cmd.index("--bind") + 1] == "127.0.0.1"
    assert cmd[cmd.index("--dir") + 1] == str(tmp_path / str(port))


@pytest.mark.parametrize("cfg", [{"autostart": False}, {"host": "db.example.com"}])
def test_server_is_not_started_for_a_foreign_host_or_when_switched_off(
    launches, monkeypatch, cfg
):
    monkeypatch.setattr(local_server, "_refused", lambda cfg: True)
    assert local_server.start_if_down(FalkorDBConfig(**cfg)) is False
    assert launches == []


def test_server_is_not_started_when_something_already_listens(launches, silent_server):
    with pytest.raises(Exception):  # noqa: B017
        connect(FalkorDBConfig(port=silent_server.port), timeout=0.2)
    assert launches == []


def test_without_the_package_the_connection_error_stays_as_it_was(launches, monkeypatch):
    monkeypatch.setattr(local_server, "bin_dir", lambda: None)
    with pytest.raises(Exception, match="refused"):
        connect(FalkorDBConfig(port=_free_port()))
    assert launches == []


@pytest.mark.parametrize("failure", [
    lambda cmd, **kw: subprocess.CompletedProcess(cmd, -9),
    lambda cmd, **kw: (_ for _ in ()).throw(PermissionError("not allowed")),
])
def test_failed_launch_is_reported_at_once_not_after_the_full_wait(
    launches, monkeypatch, failure
):
    monkeypatch.setattr(local_server, "START_TIMEOUT_S", 30)
    monkeypatch.setattr(local_server.subprocess, "run", failure)
    started = time.monotonic()
    with pytest.raises(StoreUnavailable, match="falkordblite"):
        connect(FalkorDBConfig(port=_free_port()))
    assert time.monotonic() - started < 3

"""Настоящий сервер из falkordblite: свободный порт и временный HOME, Docker не нужен."""

from __future__ import annotations

import contextlib
import os
import socket
import subprocess
import sys
import time

import pytest
import redis
from falkordb import FalkorDB

from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb import local_server
from codegraph.stores.falkordb.connection import StoreUnavailable, connect

_real_bin_dir = local_server.bin_dir  # до подмены в tests/conftest.py

pytestmark = pytest.mark.skipif(
    _real_bin_dir() is None, reason="falkordblite has no build for this platform"
)

WRITER = """
import sys
from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb.connection import connect
g = connect(FalkorDBConfig(port=int(sys.argv[1]))).select_graph("g")
g.query(f"CREATE (:N {{i: {sys.argv[2]}}})")
"""


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(local_server, "bin_dir", _real_bin_dir)
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    cfg = FalkorDBConfig(port=port)
    yield cfg
    # не через stop(): он здесь под проверкой. Порт случайный -- кроме нашего, там никого
    with contextlib.suppress(redis.exceptions.ConnectionError):
        redis.Redis(host="127.0.0.1", port=port, retry=None).shutdown(nosave=True)


def _values(cfg: FalkorDBConfig, timeout: float | None = None) -> list[int]:
    res = connect(cfg, timeout).select_graph("g").query("MATCH (n:N) RETURN n.i ORDER BY n.i")
    return [row[0] for row in res.result_set]


def test_connect_starts_the_server_and_data_survive_stop_and_start(cfg):
    connect(cfg).select_graph("g").query("CREATE (:N {i: 1})")
    assert local_server.stop(cfg) is True
    assert local_server.stop(cfg) is False  # уже остановлен
    assert _values(cfg) == [1]  # connect поднял его снова


def test_processes_starting_at_once_share_one_server_and_lose_nothing(cfg):
    env = {**os.environ}
    writers = [
        subprocess.Popen(
            [sys.executable, "-c", WRITER, str(cfg.port), str(i)], env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for i in range(4)
    ]
    outputs = [w.communicate(timeout=60) for w in writers]
    assert [w.returncode for w in writers] == [0] * 4, outputs
    assert [out for out, _ in outputs] == [""] * 4  # под serve stdout -- канал MCP
    assert _values(cfg) == [0, 1, 2, 3]  # сервер пережил процессы, которые его запускали


def test_stop_leaves_a_foreign_server_alone(cfg, tmp_path, monkeypatch):
    connect(cfg)
    with monkeypatch.context() as m:
        m.setattr(local_server, "data_dir", lambda port: tmp_path / "other")
        assert local_server.stop(cfg) is False
    assert FalkorDB(port=cfg.port).list_graphs() == []  # всё ещё отвечает


def test_damaged_snapshot_fails_at_once_and_says_what_to_do(cfg):
    data = local_server.data_dir(cfg.port)
    data.mkdir(parents=True)
    (data / "falkordb.rdb").write_bytes(b"garbage")
    started = time.monotonic()
    with pytest.raises(StoreUnavailable, match="codegraph load"):
        connect(cfg)
    assert time.monotonic() - started < 5  # а не START_TIMEOUT_S
    assert (data / "falkordb.rdb").read_bytes() == b"garbage"


def test_codegraph_keeps_using_its_server_when_docker_takes_the_wildcard_address(cfg):
    """Docker открывает 0.0.0.0 и [::] поверх занятых локальных адресов, без ошибки."""
    connect(cfg).select_graph("g").query("CREATE (:N {i: 1})")
    with socket.create_server(("::", cfg.port), family=socket.AF_INET6, dualstack_ipv6=True):
        assert cfg.host == "localhost"  # сначала ведёт на ::1
        assert _values(cfg, timeout=2) == [1]
        assert local_server.stop(cfg) is True

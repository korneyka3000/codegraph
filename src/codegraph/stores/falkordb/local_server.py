"""FalkorDB без Docker: сервер из пакета falkordblite на локальном порту.

Из пакета берутся только бинарники. Его обёртка (`redislite`) не годится: при одновременном
старте каждый процесс поднимает свой сервер на одном файле данных, и выживают записи
только одного. Здесь от этого защищает порт: второй сервер не может его занять и
завершается, не тронув данные. Замеры -- docs/superpowers/reports/2026-12-17-falkordblite-spike.md.

Сервер остаётся работать после выхода codegraph: им пользуются все `serve` сразу."""

from __future__ import annotations

import importlib.util
import logging
import socket
import subprocess
import time
from pathlib import Path

import redis

from codegraph.config.models import FalkorDBConfig

logger = logging.getLogger(__name__)

START_TIMEOUT_S = 15.0
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})
# те же значения, что FALKORDB_ARGS в образе falkordb/falkordb
_MODULE_ARGS = ("MAX_QUEUED_QUERIES", "25", "TIMEOUT", "1000", "RESULTSET_SIZE", "10000")


class LocalServerError(Exception):
    pass


def bin_dir() -> Path | None:
    """Каталог с redis-server и falkordb.so; None, если пакета нет (или стоит обычный
    redislite, без FalkorDB)."""
    spec = importlib.util.find_spec("redislite")
    for location in (spec.submodule_search_locations or []) if spec else []:
        path = Path(location) / "bin"
        if (path / "redis-server").is_file() and (path / "falkordb.so").is_file():
            return path
    return None


def data_dir(port: int) -> Path:
    """Свой каталог на каждый порт: два сервера на одном файле затёрли бы данные друг друга."""
    return Path.home() / ".codegraph" / "falkordb" / str(port)


def start_if_down(cfg: FalkorDBConfig) -> bool:
    """Запускает сервер, только если соединение именно отклонено. Порт, который занят, но
    молчит (Docker ещё поднимает контейнер), -- не повод запускать второй. False -- запускать
    не стал."""
    if not cfg.autostart or cfg.host not in _LOCAL_HOSTS or not _refused(cfg):
        return False
    binaries = bin_dir()
    if binaries is None:
        return False
    data = data_dir(cfg.port)
    log = data / "redis.log"
    try:
        data.mkdir(parents=True, exist_ok=True)
        done = subprocess.run(
            [
                str(binaries / "redis-server"),
                "--port", str(cfg.port), "--bind", "127.0.0.1",
                "--dir", str(data), "--dbfilename", "falkordb.rdb",
                "--save", "60 1",  # снимок не позже чем через минуту после записи
                "--daemonize", "yes", "--logfile", str(log),
                "--loadmodule", str(binaries / "falkordb.so"), *_MODULE_ARGS,
            ],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            check=False, timeout=START_TIMEOUT_S,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        raise LocalServerError(f"cannot start FalkorDB from falkordblite: {e}") from e
    if done.returncode != 0:
        raise LocalServerError(
            f"FalkorDB from falkordblite exited with code {done.returncode}, see {log}"
        )
    _wait_ready(cfg, log)
    logger.warning(
        "started FalkorDB on port %d, data in %s; if a graph is missing there, "
        "run 'codegraph load'", cfg.port, data,
    )
    return True


def stop(cfg: FalkorDBConfig) -> bool:
    """Сохраняет данные и останавливает сервер. False -- на порту никого или сервер не наш
    (Docker, чужой Redis): его не трогаем."""
    if cfg.host not in _LOCAL_HOSTS or _refused(cfg):
        return False
    client = _redis(cfg, timeout=10)
    directory = client.config_get("dir").get("dir", "")
    if Path(directory).resolve() != data_dir(cfg.port).resolve():
        return False
    client.shutdown(save=True)
    return True


def _redis(cfg: FalkorDBConfig, timeout: float) -> redis.Redis:
    # retry=None: иначе redis-py сам повторяет попытки с паузами до нескольких секунд
    return redis.Redis(host=cfg.host, port=cfg.port, socket_timeout=timeout, retry=None)


def _refused(cfg: FalkorDBConfig) -> bool:
    try:
        with socket.create_connection((cfg.host, cfg.port), timeout=1):
            return False
    except ConnectionRefusedError:
        return True
    except OSError:
        return False


def _wait_ready(cfg: FalkorDBConfig, log: Path) -> None:
    """Ждёт ответа на PING: пока читается снимок, сервер отвечает LOADING."""
    deadline = time.monotonic() + START_TIMEOUT_S
    client = _redis(cfg, timeout=1)
    while True:
        try:
            client.ping()
            return
        except redis.exceptions.RedisError as e:
            if time.monotonic() >= deadline:
                raise LocalServerError(
                    f"FalkorDB from falkordblite did not answer in {START_TIMEOUT_S:g} s "
                    f"({e}), see {log}"
                ) from e
        time.sleep(0.05)

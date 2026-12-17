"""FalkorDB без Docker: сервер из пакета falkordblite на локальном порту.

Из пакета берутся только бинарники. Его обёртка (`redislite`) не годится: при одновременном
старте каждый процесс поднимает свой сервер на одном файле данных, и выживают записи
только одного. Здесь от этого защищает порт: второй сервер не может его занять и
завершается, не тронув данные. Замеры -- docs/superpowers/reports/2026-12-17-falkordblite-spike.md.

Сервер остаётся работать после выхода codegraph: им пользуются все `serve` сразу."""

from __future__ import annotations

import importlib.util
import logging
import os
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
    pid_file, log = data / "redis.pid", data / "redis.log"
    deadline = time.monotonic() + START_TIMEOUT_S
    try:
        data.mkdir(parents=True, exist_ok=True)
        pid_file.unlink(missing_ok=True)  # от прошлого запуска; см. _wait_ready
        done = subprocess.run(
            [
                str(binaries / "redis-server"), "--port", str(cfg.port),
                # Оба локальных адреса: Docker открывает 0.0.0.0 и [::] поверх них без
                # ошибки, и незанятый ::1 увёл бы `localhost` в контейнер.
                "--bind", "127.0.0.1", "-::1",
                "--dir", str(data), "--dbfilename", "falkordb.rdb",
                "--save", "60 1",  # снимок не позже чем через минуту после записи
                "--daemonize", "yes", "--pidfile", str(pid_file), "--logfile", str(log),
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
    _wait_ready(cfg, pid_file, log, deadline)
    logger.warning(
        "started FalkorDB on port %d, data in %s; if a graph is missing there, "
        "run 'codegraph load'", cfg.port, data,
    )
    return True


def stop(cfg: FalkorDBConfig) -> bool:
    """Сохраняет данные и останавливает сервер. False -- на порту никого или сервер не наш
    (Docker, чужой Redis): его не трогаем. Данные не сохранились -- сервер продолжает
    работать, LocalServerError."""
    if cfg.host not in _LOCAL_HOSTS or _refused(cfg):
        return False
    data = data_dir(cfg.port)
    try:
        directory = _redis(cfg, timeout=2).config_get("dir").get("dir", "")
    except redis.exceptions.RedisError:
        return False  # молчит или не Redis
    if Path(directory).resolve() != data.resolve():
        return False
    try:
        _redis(cfg, timeout=60).shutdown(save=True)
    except redis.exceptions.RedisError as e:
        raise LocalServerError(
            f"FalkorDB could not save its data and keeps running, see {data / 'redis.log'}"
        ) from e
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


def _wait_ready(cfg: FalkorDBConfig, pid_file: Path, log: Path, deadline: float) -> None:
    """Ждёт ответа на PING. Код возврата демона всегда 0, поэтому его гибель (например, на
    повреждённом снимке) видна только так: процесса из pid-файла уже нет, а порт свободен.
    Порядок важен: при одновременном старте в pid-файле может стоять проигравший, но он
    завершается, только когда порт уже занят победителем."""
    client = _redis(cfg, timeout=1)
    while True:
        try:
            client.ping()
            return
        except redis.exceptions.RedisError as e:
            exited = _exited(pid_file)
            refused = _refused(cfg)
            if exited and refused:
                raise LocalServerError(
                    "FalkorDB from falkordblite stopped while starting, the reason is at the "
                    f"end of {log}; if it is a damaged snapshot, move "
                    f"{log.with_name('falkordb.rdb')} away and run 'codegraph load'"
                ) from e
            if time.monotonic() >= deadline:
                state = "did not start" if refused else "is still loading its data"
                raise LocalServerError(
                    f"FalkorDB from falkordblite {state} after {START_TIMEOUT_S:g} s, "
                    f"retry in a few minutes or see {log}"
                ) from e
        time.sleep(0.05)


def _exited(pid_file: Path) -> bool:
    try:
        os.kill(int(pid_file.read_text()), 0)
    except ProcessLookupError:
        return True
    except (OSError, ValueError):  # файла ещё нет или он не дописан
        return False
    return False

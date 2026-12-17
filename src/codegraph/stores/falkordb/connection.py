"""Единственная точка создания подключений к FalkorDB."""

from __future__ import annotations

import redis.exceptions
from falkordb import FalkorDB

from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb import local_server


class StoreUnavailable(Exception):
    pass


class LocalStartFailed(StoreUnavailable):
    """Своя база не поднялась; что делать, уже сказано в самом сообщении."""


# Алиас базового класса всех ошибок redis-py (ConnectionError/TimeoutError/
# ResponseError -- все его наследники) для потребителей вне stores/falkordb/:
# cli ловит недоступность store через (StoreError, StoreUnavailable), не
# импортируя redis напрямую (граница импортов -- redis живёт только здесь).
StoreError = redis.exceptions.RedisError


def store_error_text(e: Exception, hint: str = "") -> str:
    """Текст ошибки store для человека и агента. `hint` (как запустить базу) добавляется,
    только если до базы не достучались: ответ работающей базы (таймаут запроса, ошибка
    Cypher, отказ в доступе) запуском не лечится."""
    not_reached = isinstance(
        e, (StoreUnavailable, redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)
    ) and not isinstance(
        # в redis-py ошибки доступа -- наследники ConnectionError, но база прислала их сама
        e, (
            LocalStartFailed,
            redis.exceptions.AuthenticationError, redis.exceptions.AuthorizationError,
        )
    )
    return f"falkordb unreachable: {e}" + (f" -- {hint}" if hint and not_reached else "")


def connect(cfg: FalkorDBConfig, timeout: float | None = None) -> FalkorDB:
    """timeout (секунды на подключение и на каждый ответ) -- для
    MCP-сервера: порт, который принял соединение и молчит (проброс Docker, пока
    контейнер поднимается), иначе подвесил бы его навсегда. None -- ждать сколько нужно:
    запись графа при `load` может идти долго.

    Локальная база не запущена -> поднимает свою (см. local_server) и пробует ещё раз."""
    try:
        return _client(cfg, timeout)  # подключается сразу, в конструкторе
    except redis.exceptions.ConnectionError:
        try:
            if not local_server.start_if_down(cfg):
                raise
        except local_server.LocalServerError as e:
            raise LocalStartFailed(str(e)) from e
    return _client(cfg, timeout)


def _client(cfg: FalkorDBConfig, timeout: float | None) -> FalkorDB:
    return FalkorDB(
        host=cfg.host, port=cfg.port, socket_timeout=timeout, socket_connect_timeout=timeout,
    )


def ping(cfg: FalkorDBConfig) -> str:
    try:
        db = connect(cfg)
        db.connection.ping()
    except (redis.exceptions.RedisError, ConnectionError, OSError) as e:
        raise StoreUnavailable(f"FalkorDB not reachable at {cfg.host}:{cfg.port}: {e}") from e
    return "ok"

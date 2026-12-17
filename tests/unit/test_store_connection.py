"""connection.py без живой FalkorDB: таймаут на молчащем порту и текст ошибок store."""

from __future__ import annotations

import socket
import time

import pytest
import redis.exceptions

from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb.connection import StoreError, StoreUnavailable, store_error_text
from codegraph.stores.falkordb.store import FalkorStore

HINT = "start it"


@pytest.fixture
def silent_port():
    """Порт, который принимает соединение и молчит: так ведёт себя проброс порта Docker,
    пока контейнер ещё поднимается."""
    with socket.create_server(("127.0.0.1", 0)) as server:
        yield server.getsockname()[1]


def test_store_timeout_bounds_a_server_that_never_answers(silent_port):
    store = FalkorStore(FalkorDBConfig(host="127.0.0.1", port=silent_port), "g", timeout=0.2)
    started = time.monotonic()
    with pytest.raises(StoreError):
        store.graph_exists()
    assert time.monotonic() - started < 2  # одна попытка, без повторов redis-py


@pytest.mark.parametrize("error", [
    redis.exceptions.ConnectionError("Error 61 connecting to localhost:6379."),
    redis.exceptions.TimeoutError("Timeout reading from socket"),
    StoreUnavailable("down"),
])
def test_hint_is_added_when_the_database_was_not_reached(error):
    assert store_error_text(error, HINT) == f"falkordb unreachable: {error} -- {HINT}"
    assert store_error_text(error) == f"falkordb unreachable: {error}"


@pytest.mark.parametrize("error", [
    redis.exceptions.ResponseError("Query timed out"),
    redis.exceptions.AuthenticationError("Authentication required."),
    redis.exceptions.AuthorizationError("no permissions"),
])
def test_hint_is_absent_when_the_database_answered(error):
    assert store_error_text(error, HINT) == f"falkordb unreachable: {error}"

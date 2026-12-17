"""connection.py без живой FalkorDB: таймаут на молчащем порту и текст ошибок store."""

from __future__ import annotations

import pytest
import redis.exceptions

from codegraph.config.models import FalkorDBConfig
from codegraph.stores.falkordb.connection import StoreUnavailable, store_error_text
from codegraph.stores.falkordb.store import FalkorStore

HINT = "start it"


def test_store_timeout_bounds_a_server_that_never_answers(silent_server):
    cfg = FalkorDBConfig(host="127.0.0.1", port=silent_server.port)
    with pytest.raises(redis.exceptions.TimeoutError):
        FalkorStore(cfg, "g", timeout=0.2).graph_exists()
    assert silent_server.connections == 1  # одна попытка, без повторов redis-py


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

"""Общее для всех тестов: codegraph не поднимает свою FalkorDB сам.

Иначе прогон без базы запустил бы постоянный сервер на порту и в каталоге пользователя.
Тесты самого запуска (test_local_server*.py) берут `local_server.bin_dir` до подмены."""

from __future__ import annotations

import pytest

from codegraph.stores.falkordb import local_server


@pytest.fixture(autouse=True)
def _no_database_autostart(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(local_server, "bin_dir", lambda: None)

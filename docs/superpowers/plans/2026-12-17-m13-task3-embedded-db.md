# FalkorDB без Docker: план реализации (M13, задача 3)

**Goal:** любая команда codegraph сама поднимает локальную FalkorDB, если она не запущена.

**Architecture:** бинарники берутся из `falkordblite==0.10.0`, сервер запускает codegraph
(`stores/falkordb/local_server.py`), точка входа прежняя — `connection.connect()`. Обоснование и замеры:
`docs/superpowers/reports/2026-12-17-falkordblite-spike.md`.

## Global Constraints

- Обёртку `redislite` не импортировать: она теряет данные при одновременном старте.
- Запускать, только если соединение именно отклонено, адрес — `localhost`/`127.0.0.1`, пакет установлен и
  `storage.falkordb.autostart` не выключен. Работающий Docker на том же порту — ничего не менять.
- Ни байта в stdout: под `serve` это канал MCP.
- Сервер переживает процесс, который его запустил; одновременный старт даёт один сервер.
- Параметры модуля те же, что в образе: `MAX_QUEUED_QUERIES 25 TIMEOUT 1000 RESULTSET_SIZE 10000`.
- Тесты не запускают сервер на порту и в каталоге пользователя.
- `tests/eval/`, `fixtures/`, `src/codegraph/evalx/` не трогать; `ruff format` не запускать.

## Task 1: сервер из пакета

**Files:** Create `src/codegraph/stores/falkordb/local_server.py`, `tests/conftest.py`,
`tests/unit/test_local_server.py`, `tests/integration/test_local_server_live.py`. Modify
`stores/falkordb/connection.py`, `config/models.py` (`FalkorDBConfig.autostart: bool = True`),
`pyproject.toml`, `uv.lock`.

**Interfaces:** `bin_dir() -> Path | None`, `data_dir(port: int) -> Path`, `start_if_down(cfg) -> bool`,
`stop(cfg) -> bool`, `LocalServerError` (в `connect()` превращается в `StoreUnavailable`).

- [x] Юнит-тесты: не запускает при выключенном `autostart`, чужом хосте, отвечающем порте, отсутствии
      пакета; ненулевой код и молчание после старта → `StoreUnavailable` с путём к логу за конечное время.
- [x] Живые тесты на свободном порту и временном каталоге: запись и чтение; 4 процесса одновременно → один
      сервер, 4 записи; остановка и новый старт → данные на месте; `stop` не трогает чужой сервер.
- [x] Реализация, зависимость с маркером `darwin`/`arm64`/macOS 15+/Python < 3.15 (другое не проверено).

## Task 2: команда остановки и документация

- [x] `codegraph db-stop [TARGET]`: сохранить данные и остановить только свой сервер.
- [x] README (требования, быстрый старт, режимы деградации, ограничения), `codegraph.example.yaml`,
      бриф рабочей машины, чекбокс в плане M13.

## Проверка

Полный прогон на Docker 4.18.11 и на встроенном сервере, `-m scip`, `ruff`; живой CLI: машина без базы →
`index` → `serve` отвечает → `db-stop` → `serve` поднимает базу сам.

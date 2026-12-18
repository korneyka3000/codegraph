"""FastMCP сервер: 9 read-only инструментов (M1 v0: graph_stats/get_source/
expand_neighbors/who_calls; M2 T8: trace_process/find_paths/list_processes/
find_entrypoint; M3 T7: search_code + find_entrypoint становится гибридным), тонкая
делегация в query.api.GraphQuery -- ни одного Cypher-запроса и ни одного обращения к
GraphStore.raw() в этом модуле (см. stores/graph.py: GraphStore.raw() docstring --
"internal-only", не для MCP).

Локальная переменная -- `gq` (не `query`): find_entrypoint's собственный
параметр -- ИМЕННО `query: str` (см. mcp/schemas.py FindEntrypointInput /
query.api.GraphQuery.find_entrypoint) -- назови эту переменную `query`, и
find_entrypoint's тело закрыло бы её собственным строковым параметром
(shadowing), сделав GraphQuery-инстанс недостижимым внутри своего же tool-а.

Инструменты принимают ПЛОСКИЕ kwargs (не единственный pydantic-параметр): fastmcp
разворачивает функцию с одним BaseModel-параметром во ВЛОЖЕННЫЙ inputSchema
(`{"params": {node_id: ..., ...}}`), что заставляет MCP-клиента оборачивать аргументы --
живьём проверено на fastmcp 2.14.7 (см. m1b-task-7-report.md §fastmcp API notes).
Плоские kwargs дают плоский inputSchema (`{"node_id": ..., ...}`), как у любого обычного
MCP-инструмента; mcp/schemas.py остаётся источником истины для формы этих же полей.

Каждый инструмент -- голая передача в GraphQuery.<метод>(...) без своего try/except:
GraphQuery САМА отвечает за error-dict-контракт (amendment 3 -- node/file not found,
store unreachable -> {"error": ...}, никогда исключение), так что обёртке здесь нечего
перехватывать. Живьём проверено (см. отчёт): успешный dict и {"error": ...}-словарь оба
приходят в MCP-клиент как обычный (`isError=False`) результат с этим словарём в
structured_content/data -- то есть "структурированная ошибка вместо MCP-исключения" не
требует никакого специального кода на этом уровне, только "не мешать" GraphQuery.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Literal

from fastmcp import FastMCP

from codegraph.config.models import WorkspaceConfig
from codegraph.core.errors import CodegraphError
from codegraph.embedding.base import Embedder
from codegraph.embedding.factory import make_embedder
from codegraph.query.api import GraphQuery
from codegraph.stores.falkordb.store import FalkorStore

logger = logging.getLogger(__name__)

# База сама обрывает запрос на чтение через 1 с (`TIMEOUT 1000` в FALKORDB_ARGS образа
# falkordb/falkordb) и присылает "Query timed out", так что 10 с молчания означают
# неработающую базу, а не долгий запрос.
STORE_TIMEOUT_S = 10.0
START_HINT = (
    "start it (`docker compose up -d` in the codegraph repo), or wait a few minutes if it is "
    "still loading its data, and retry; no server restart needed"
)


# Агент видит это при подключении сервера и по нему решает, брать ли граф вообще.
INSTRUCTIONS = """\
codegraph -- граф кода этих сервисов: функции, классы, HTTP-маршруты, Kafka-топики, события,
Temporal-воркфлоу и связи между ними, в том числе МЕЖДУ сервисами: кто публикует в топик и кто
его читает, в какой обработчик приходит вызов клиента.

Вопрос о связях между сервисами начинайте с графа, а не с поиска по файлам: один вызов заменяет
десятки чтений, а связь через топик, событие или HTTP-клиент поиском по тексту легко пропустить.

- «что происходит после запроса X», «какие сервисы участвуют» -- trace_process с селектором
  "<сервис>:<МЕТОД> <путь>", например "billing-api:POST /invoices": вся цепочка через границы
  сервисов за один вызов;
- «кто публикует или читает событие, топик, сигнал», «кто вызывает маршрут» -- expand_neighbors
  по узлу канала. Его id известен заранее: "chan:event_type:<Имя>", "chan:kafka_topic:<имя>",
  "chan:temporal_signal:<имя>", "chan:http:<сервис>:<МЕТОД> <путь>". В ответе PRODUCES и
  CALLS_HTTP -- кто пишет, CONSUMES и HANDLES -- кто принимает; дальше -- trace_process от
  принимающего. Пустой ответ -- такого канала в графе нет;
- «кто вызывает функцию X» -- who_calls; «как связаны A и B» -- find_paths;
- узел по имени -- find_entrypoint; «где в коде про X», когда имя неизвестно -- search_code;
  готовые процессы -- list_processes.
id найденного узла подходит для trace_process, who_calls и expand_neighbors.

Найденное сверяйте с кодом: у узла есть relpath и start_line (get_source или чтение файла).
Поиск по файлам -- для проверки и для вопросов внутри одного файла.

Граф построен статическим анализом. У связи есть confidence: низкое значение -- предположение,
проверьте его по коду. Если граф не нашёл связь, это ещё не значит, что её нет: имена топиков,
собранные на лету, и вызовы через рефлексию он не видит."""

SELECTOR_HINT = (
    '; pass a node id (from list_processes, find_entrypoint or search_code) or a selector '
    '"<service>:<METHOD> <path>" / "<service>:<module.name>"'
)


def _default_embedder_factory(cfg: WorkspaceConfig) -> Callable[[], Embedder | None]:
    """M3 T7 default wiring for `build_server`'s new `embedder_factory` param: lazily
    build the workspace's configured embedder (`cfg.embedding`) the same
    catch-CodegraphError-and-degrade way `cli._make_embedder_or_warn` does for
    `codegraph index`'s S8 stage -- provider package not installed/API key missing
    degrades search_code/find_entrypoint to text-only (see query.retrieval's own
    docstring for that degradation path) instead of crashing the whole MCP server.
    Uses `logger.warning` (stderr), NOT `console.print`/any stdout write -- unlike
    cli.py's own yellow-warning variant, THIS factory runs inside a live MCP server
    process, typically talking to its client over stdio (see cli.py's `serve`
    docstring); writing anything to stdout here would corrupt that protocol stream."""

    def factory() -> Embedder | None:
        # M4 T2: logged immediately before the real (possibly multi-second --
        # sentence-transformers model load/download, or a first provider API
        # handshake) construction call, NOT after -- a user watching `codegraph
        # serve`'s stderr on their first search_code/find_entrypoint call sees WHY
        # the server is pausing instead of it looking hung. Fires exactly once per
        # GraphQuery lifetime in practice: GraphQuery._get_embedder() caches any
        # non-None result and never calls this factory again afterwards (see its own
        # docstring) -- this factory has no cache of its own, that's deliberate,
        # _get_embedder already owns caching policy.
        logger.info("loading embedding model %s (provider=%s)...", cfg.embedding.model,
                    cfg.embedding.provider)
        try:
            return make_embedder(cfg.embedding)
        except CodegraphError as e:
            logger.warning("search_code/find_entrypoint vector mode unavailable: %s", e)
            return None

    return factory


def build_server(
    cfg: WorkspaceConfig,
    graph_name: str,
    embedder_factory: Callable[[], Embedder | None] | None = None,
) -> FastMCP:
    """graph_name -- отдельный параметр (не cfg.graph_name напрямую), т.к. cli.serve
    поддерживает `--graph` override -- та же проводка, что _resolve_graph_name даёт
    index/load/stats (см. cli.py). service_paths строится из cfg.services -- пути уже
    абсолютны/резолвлены к этому моменту (config.loader.load_workspace резолвит
    ServiceConfig.path относительно расположения codegraph.yaml до того, как cfg сюда
    попадёт), так что GraphQuery.get_source не нуждается в собственном base-dir.

    store_factory -- `lambda: FalkorStore(cfg.storage.falkordb, graph_name)`: ФУНКЦИЯ,
    не готовый store (amendment 1/T3 stale-handle -- см. query.api.GraphQuery докстринг).
    Каждый tool-call этого сервера получает свежий FalkorStore и, значит, свежий
    falkordb.Graph -- сервер может жить неделями, переживая произвольное число
    `codegraph index` в других процессах, не рискуя декодировать данные через
    устаревший schema-кэш клиента.

    embedder_factory (M3 T7, опционален): None (единственный способ вызвать эту
    функцию из cli.py serve -- см. её докстринг, интерфейс НЕ менялся) -> строится
    дефолтный `_default_embedder_factory(cfg)` внутри. Параметр существует ради
    тестов (contract-тест подменяет его на `lambda: FakeEmbedder(...)`, санкционировано
    планом T7 -- не нужно поднимать реальный sentence-transformers/OpenAI/Voyage только
    чтобы живьём проверить vector-режим search_code) -- ни cli.py, ни любой другой
    реальный вызывающий код НЕ передаёт этот параметр явно.
    """
    service_paths: dict[str, Path] = {svc.name: svc.path for svc in cfg.services}
    gq = GraphQuery(
        store_factory=lambda: FalkorStore(
            cfg.storage.falkordb, graph_name, timeout=STORE_TIMEOUT_S
        ),
        service_paths=service_paths,
        embedder_factory=(
            embedder_factory if embedder_factory is not None else _default_embedder_factory(cfg)
        ),
        unreachable_hint=START_HINT,
    )

    mcp = FastMCP("codegraph", instructions=INSTRUCTIONS)

    @mcp.tool
    def graph_stats() -> dict:
        """Сколько в графе узлов каждого вида и рёбер каждого типа. Быстрая проверка, что
        граф загружен и какие связи в нём есть."""
        return gq.graph_stats()

    @mcp.tool
    def get_source(node_id: str, context_lines: int = 0) -> dict:
        """Исходный текст узла по его id: файл, строки, код (context_lines -- сколько строк
        добавить вокруг). stale=true -- файл изменился после индексации, граф мог устареть."""
        return gq.get_source(node_id, context_lines=context_lines)

    @mcp.tool
    def expand_neighbors(
        node_id: str,
        edge_types: list[str] | None = None,
        direction: Literal["out", "in", "both"] = "both",
        depth: int = 1,
        limit: int = 50,
    ) -> dict:
        """С чем связан узел: что он вызывает, куда публикует, кто на него ссылается. Для
        канала (топик, событие, HTTP-маршрут) показывает, кто в него пишет и кто читает --
        так находят получателя в другом сервисе.

        depth -- глубина обхода, 1..3; не больше limit связей, truncated=true -- их было
        больше. edge_types -- оставить только эти типы рёбер (их список даёт graph_stats);
        пусто -- все. direction у каждой связи: "out" -- от узла, "in" -- к узлу."""
        return gq.expand_neighbors(
            node_id, edge_types=edge_types, direction=direction, depth=depth, limit=limit
        )

    @mcp.tool
    def who_calls(node_id: str, transitive: bool = False, max_depth: int = 3) -> dict:
        """Кто вызывает функцию или метод: прямые вызывающие либо вся цепочка вверх
        (transitive=true, max_depth 1..5). Для Temporal-активности в ответе есть и
        воркфлоу, которые её запускают (у них mechanism="invokes_activity")."""
        return gq.who_calls(node_id, transitive=transitive, max_depth=max_depth)

    @mcp.tool
    def trace_process(
        entrypoint_id: str,
        direction: Literal["downstream", "upstream"] = "downstream",
        max_segments: int = 12,
        min_confidence: float = 0.3,
        include_source: bool = False,
        compact: bool = True,
    ) -> dict:
        """Что происходит после точки входа: вызовы внутри сервиса и переходы в другие
        сервисы через HTTP, Kafka, события и Temporal -- вся цепочка за один вызов. Главный
        инструмент для вопроса «что дальше после запроса или события X».

        entrypoint_id -- id узла (из list_processes, find_entrypoint, search_code) либо
        селектор: "<сервис>:<МЕТОД> <путь>" (например "billing-api:POST /invoices") или
        "<сервис>:<модуль.имя>".

        Ответ: segments -- по одному на участок внутри сервиса: entry (точка входа), steps
        (вызовы), exits (каналы, через которые процесс уходит дальше; next_entry_ids --
        точки входа следующих сегментов, external=true -- вызов наружу). confidence --
        наименьшая уверенность среди пройденных связей; связи слабее min_confidence
        отброшены. truncated=true -- цепочка обрезана (max_segments 1..20, глубина
        сегмента 15). include_source=true добавляет код каждого узла. compact=false
        показывает и длинные линейные участки, которые иначе свёрнуты в {"collapsed": N}.
        Только direction="downstream"."""
        options = {
            "direction": direction, "max_segments": max_segments,
            "min_confidence": min_confidence, "include_source": include_source,
            "compact": compact,
        }
        result = gq.trace_process(entrypoint_id, **options)
        if str(result.get("error", "")).startswith("entrypoint not found"):
            resolved = gq.resolve_selector(entrypoint_id)
            if "node_id" in resolved:
                return gq.trace_process(resolved["node_id"], **options)
            result["error"] += SELECTOR_HINT
        return result

    @mcp.tool
    def find_paths(
        from_id: str,
        to_id: str,
        max_hops: int = 8,
        edge_types: list[str] | None = None,
    ) -> dict:
        """Как связаны два узла: кратчайший путь между ними по рёбрам в любую сторону
        (max_hops 1..12). path -- узлы по порядку, у каждого тип и направление ребра,
        которым до него дошли. Пути нет -- {"path": null}, это не ошибка."""
        return gq.find_paths(from_id, to_id, max_hops=max_hops, edge_types=edge_types)

    @mcp.tool
    def list_processes() -> dict:
        """Бизнес-процессы, известные графу (из конфигурации и Temporal-воркфлоу).
        entrypoint_id каждого можно сразу передать в trace_process."""
        return gq.list_processes()

    @mcp.tool
    def find_entrypoint(query: str, kinds: list[str] | None = None, k: int = 5) -> dict:
        """Найти узел по словам: имя функции или класса, название процесса. Даёт id для
        trace_process, who_calls и expand_neighbors. kinds -- оставить только эти виды
        узлов (например ["Function"]); k -- сколько вернуть, 1..20. Пустой results -- ничего
        не нашлось, это не ошибка. mode_used="text" -- искали только по тексту (векторный
        поиск недоступен)."""
        return gq.find_entrypoint(query, kinds=kinds, k=k)

    @mcp.tool
    def search_code(
        query: str,
        k: int = 8,
        service: str | None = None,
        mode: Literal["hybrid", "vector", "text"] = "hybrid",
    ) -> dict:
        """Поиск по коду, когда точное имя неизвестно: по смыслу и по словам. Возвращает k
        (1..20) разных функций и классов с файлом, строками и фрагментом; symbol_id
        годится для trace_process, who_calls и expand_neighbors.

        service -- искать в одном сервисе. Вопрос «где обрабатывается X» -- указывайте
        сервис-владелец обработчика: без фильтра верх списка занимают клиенты, их больше.
        Вопрос «кто вызывает X» -- без фильтра.

        mode: "hybrid" (по умолчанию) -- смысл и слова вместе; "text" -- только слова;
        "vector" -- только смысл, без эмбеддера вернёт {"error": ...}. mode_used="text"
        в ответе -- векторный поиск недоступен, искали по словам.

        items: chunk_id, symbol_id, qualified_name, enclosing_symbol, chunk_kind
        ("Module" / "Class" / "Function" -- что покрывает фрагмент), service, relpath,
        start_line, end_line, snippet, score, sibling_chunks (сколько ещё фрагментов
        того же класса подошло)."""
        return gq.search_code(query, k=k, service=service, mode=mode)

    return mcp

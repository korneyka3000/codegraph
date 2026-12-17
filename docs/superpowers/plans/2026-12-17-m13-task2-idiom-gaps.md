# M13 Task 2: индексатор показывает пробелы идиом — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `codegraph index` сам называет классы, похожие на Kafka-консьюмеры и HTTP-клиенты, по которым идиомы не дали ни одного ребра, и предупреждает о падении чисел по сервису против прошлого отчёта.

**Architecture:** Пофайловый детектор в `extractors/idiom_gaps.py` работает в S5 после доменных экстракторов и пишет claims вида `idiom_gap` — так он получает инкрементальность даром (claims живут и стираются пофайлово). `pipeline/coverage.py` после линковки собирает из staging пробелы, числа по сервисам и регрессию; `report.py` печатает, `cli.py` связывает.

**Tech Stack:** Python, tree-sitter-факты (`parsing/facts.py`), SQLite staging, rich, pytest.

## Global Constraints

- Только диагностика: рёбер, узлов, ролей не создаёт, `confidence` не меняет, код возврата `index` не меняет.
- Отсутствие предупреждения должно означать «проверено и чисто». Сервис, чей staging собран до этой проверки, называется явно.
- Гейты `tests/eval/`, `fixtures/`, `src/codegraph/evalx/` не трогать. `SCHEMA_VERSION` и формулу `config_fingerprint` не менять.
- Новые параметры и ключи отчёта — аддитивные, с дефолтом (`None` → прежний dict).
- Текст из чужого кода в rich-печати — только через `escape()` (иначе `BaseConsumer[Event]` съест разметка).
- `ruff check src tests` чист. `ruff format` не запускать.
- Имена боевых сервисов и их код в репозиторий не попадают.

---

### Task 1: Детектор пробелов и claims `idiom_gap`

**Files:**
- Create: `src/codegraph/extractors/idiom_gaps.py`
- Modify: `src/codegraph/pipeline/analyze.py` (`_extract_join_and_stage`, `_analyze_full`)
- Test: `tests/unit/test_idiom_gaps.py`

**Interfaces:**
- Consumes: `FileContext` (`extractors/base.py`); `_scan_class_bases`, `_ClassBaseToken` (`extractors/kafka_ext.py`); `_enclosing_class`, `_enclosing_method_and_class`, `_is_candidate_call`, `_mini_call`, `_resolve_path` (`extractors/http_client_ext.py`); `ConstTable.build(facts, source)`, `resolve_arg(arg, consts)` (`parsing/consts.py`).
- Produces: `find_idiom_gaps(ctx: FileContext, node_ids: dict[int | None, str], idioms: ServiceIdioms, consumer_srcs: set[str], http_srcs: set[str]) -> list[dict]`; claims `idiom_gap` с ключами `kind` (`"consumer"` | `"http_client"`), `class_name`, `line`, `evidence`, `hint`; функция `gaps_checked_key(service: str) -> str` и meta-запись по этому ключу после каждого полного анализа сервиса.

**Правила детектора:**
- *Консьюмер:* у класса есть база вида `<...Consumer...>[...]`, и ни один метод класса не стал источником `CONSUMES` от `kafka_ext`. Если generic-аргумент — `TypeVar`, объявленный в этом же файле, это промежуточная база: молчим.
- *HTTP-клиент:* имя класса подходит под `*Client`, в нём есть HTTP-вызов с путём, и ни один метод класса не стал источником `http_call`. HTTP-вызов с путём — декоратор метода с аргументом-путём (`@path_template("/documents/{id}")`) либо `x.get/post/put/delete/patch(...)` с аргументом, который `_resolve_path` приводит к строке на `/`.
- *Известный промах (записать в докстринг):* `session.get(url)` с непонятной переменной не считается HTTP-вызовом — он неотличим от `cache.get(key)`.
- `hint` говорит, чего не хватает: нет идиомы; идиома есть, но нет `handler_method`; идиома есть, но не сработала.

- [x] **Step 1: Падающие тесты**

Создать `tests/unit/test_idiom_gaps.py`:

```python
"""idiom_gaps: классы, похожие на консьюмеры/HTTP-клиенты, которых не накрыла ни одна
идиома. Через analyze_service с деградированным runner'ом (без scip-python) -- заодно
проверяется проводка в S5 и пофайловая жизнь claims."""

from __future__ import annotations

from pathlib import Path

import pytest

from codegraph.config.loader import effective_idioms, load_workspace
from codegraph.config.models import (
    ConsumerIdiom,
    GenericArgSpec,
    HttpClientIdiom,
    ServiceConfig,
    ServiceIdioms,
)
from codegraph.extractors.idiom_gaps import gaps_checked_key
from codegraph.pipeline.analyze import analyze_service
from codegraph.resolvers.scip import scip_pb2
from codegraph.resolvers.scip.runner import ScipRunError, ScipRunResult
from codegraph.stores.staging import Staging

FIXTURES = Path(__file__).parents[2] / "fixtures"


class _FailRunner:
    def run(self, service_name, service_path, venv, cache_dir, tree_hash):
        raise ScipRunError("simulated scip-python failure")


class _EmptyIndexRunner:
    """Валидный пустой SCIP-индекс: инкрементальный путь без деградации."""

    def run(self, service_name, service_path, venv, cache_dir, tree_hash):
        cache_dir.mkdir(parents=True, exist_ok=True)
        out = cache_dir / f"{service_name}-{tree_hash}.scip"
        out.write_bytes(scip_pb2.Index().SerializeToString())
        return ScipRunResult(scip_path=out, from_cache=False)


def _realstack(service: str) -> tuple[ServiceConfig, ServiceIdioms]:
    cfg = load_workspace(FIXTURES / "realstack" / "workspace.yaml")
    svc = next(s for s in cfg.services if s.name == service)
    return svc, effective_idioms(cfg, svc)


def _gaps(tmp_path: Path, svc: ServiceConfig, idioms: ServiceIdioms | None) -> list[dict]:
    st = Staging(tmp_path / "s.db")
    analyze_service(svc, st, tmp_path / "cache", runner=_FailRunner(), idioms=idioms)
    return st.claims_for("idiom_gap", svc.name)


def _service(tmp_path: Path, source: str, relpath: str = "app/clients/x.py") -> ServiceConfig:
    f = tmp_path / "svc" / relpath
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(source)
    return ServiceConfig(name="svc", path=tmp_path / "svc")


# -- полные идиомы: тишина --


@pytest.mark.parametrize("workspace", ["workspace.yaml", "realstack/workspace.yaml"])
def test_fully_configured_fixture_workspaces_have_no_gaps(tmp_path, workspace):
    cfg = load_workspace(FIXTURES / workspace)
    for svc in cfg.services:
        base = tmp_path / svc.name
        base.mkdir()
        assert _gaps(base, svc, effective_idioms(cfg, svc)) == []


# -- вырезанная идиома: предупреждение называет класс --


def test_missing_consumer_idiom_names_the_class(tmp_path):
    svc, idioms = _realstack("worker")
    idioms = idioms.model_copy(
        update={"consumers": [c for c in idioms.consumers if c.kind != "base_class"]}
    )
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["kind"] == "consumer"
    assert gap["class_name"] == "DocSubmittedConsumer"
    assert gap["_relpath"] == "app/consumers/doc_submitted.py"
    assert gap["evidence"] == "BaseConsumer[DocSubmittedEvent]"
    assert gap["hint"] == "no base_class consumer idiom for BaseConsumer"


def test_missing_http_idioms_name_every_client_but_not_the_base(tmp_path):
    svc, idioms = _realstack("gateway")
    gaps = _gaps(tmp_path, svc, idioms.model_copy(update={"http_clients": []}))
    assert {g["class_name"] for g in gaps} == {"DocClient", "StatusClient", "AuditClient"}
    assert {g["kind"] for g in gaps} == {"http_client"}
    doc = next(g for g in gaps if g["class_name"] == "DocClient")
    assert doc["evidence"] == "@path_template('/documents/{doc_uid}')"
    assert doc["hint"] == "no http_clients idiom with route_from covers this file and class"


def test_service_without_any_idioms_is_still_checked(tmp_path):
    svc, _ = _realstack("worker")
    assert [g["class_name"] for g in _gaps(tmp_path, svc, None)] == ["DocSubmittedConsumer"]


# -- идиома есть, но не сработала: подсказка говорит, что сверить --


def _consumer_idiom(**over) -> ConsumerIdiom:
    return ConsumerIdiom(**{
        "name": "shared-base", "kind": "base_class",
        "base_class": "kyc_base_consumer.base.BaseConsumer",
        "handler_method": "process_event",
        "event_type_from": GenericArgSpec(generic_arg=0), **over,
    })


def test_wrong_handler_method_is_named_in_hint(tmp_path):
    svc, _ = _realstack("worker")
    idioms = ServiceIdioms(consumers=[_consumer_idiom(handler_method="handle")])
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["hint"] == "idiom names this base, but handler_method handle is not in the class"


def test_generic_arg_out_of_range_hint(tmp_path):
    svc, _ = _realstack("worker")
    idioms = ServiceIdioms(
        consumers=[_consumer_idiom(event_type_from=GenericArgSpec(generic_arg=3))]
    )
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["hint"] == (
        "idiom names this base but gave no CONSUMES: check base_class and generic_arg"
    )


_VERB_CLIENT = '''
class DocsClient:
    async def fetch(self, doc_id):
        return await self._session.get(f"{self._base_url}/documents/{doc_id}")
'''


def test_verb_call_client_outside_file_glob(tmp_path):
    svc = _service(tmp_path, _VERB_CLIENT)
    idioms = ServiceIdioms(http_clients=[HttpClientIdiom(name="d", file_glob="**/sdk/*.py")])
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["class_name"] == "DocsClient"
    assert gap["evidence"] == ".get('/documents/{doc_id}')"
    assert gap["hint"] == "no http_clients idiom without route_from covers this file and class"


def test_verb_call_client_covered_is_silent(tmp_path):
    svc = _service(tmp_path, _VERB_CLIENT)
    idioms = ServiceIdioms(http_clients=[HttpClientIdiom(name="d", file_glob="**/clients/*.py")])
    assert _gaps(tmp_path, svc, idioms) == []


def test_covering_idiom_that_gave_nothing_is_named(tmp_path):
    svc = _service(tmp_path, '''
class DocsClient:
    async def fetch(self):
        return await self._session.get(url=f"{self._base_url}/documents")
''')
    idioms = ServiceIdioms(http_clients=[HttpClientIdiom(name="d", file_glob="**/clients/*.py")])
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["hint"] == "idiom d covers this class but gave no http_call"


# -- ложные срабатывания --


@pytest.mark.parametrize("source", [
    # *Client без HTTP
    "class CacheClient:\n    def read(self, key):\n        return self._cache.get(key)\n",
    "class CacheClient:\n    def read(self, p, k):\n        return self._cache.get(f'{p}:{k}')\n",
    "class ConfigClient:\n    timeout: int = 5\n",
    # HTTP-подобный вызов вне *Client
    "class Loader:\n    def read(self):\n        return self._s.get('/documents')\n",
    # консьюмер без generic-аргумента -- его считает consumer_base_class_no_generic
    "from lib import BaseConsumer\n\n\nclass A(BaseConsumer):\n    pass\n",
    # промежуточная generic-база
    "from typing import TypeVar\nfrom lib import BaseConsumer\n\nT = TypeVar('T')\n\n\n"
    "class LocalConsumer(BaseConsumer[T]):\n    pass\n",
    # generic-база, не консьюмер
    "from lib import Repository\n\n\nclass A(Repository[int]):\n    pass\n",
])
def test_lookalikes_are_silent(tmp_path, source):
    assert _gaps(tmp_path, _service(tmp_path, source), None) == []


# -- жизнь claims --


def test_gap_disappears_after_incremental_fix(tmp_path):
    svc = _service(
        tmp_path, "from lib import BaseConsumer\n\n\nclass A(BaseConsumer[int]):\n    pass\n"
    )
    st = Staging(tmp_path / "s.db")
    cache = tmp_path / "cache"
    analyze_service(svc, st, cache, runner=_EmptyIndexRunner())
    assert [g["class_name"] for g in st.claims_for("idiom_gap", "svc")] == ["A"]

    (svc.path / "app/clients/x.py").write_text("class A:\n    pass\n")
    report = analyze_service(svc, st, cache, runner=_EmptyIndexRunner(), incremental=True)
    assert report["mode"] == "incremental"
    assert st.claims_for("idiom_gap", "svc") == []


def test_only_full_analysis_marks_service_as_checked(tmp_path):
    svc = _service(tmp_path, "x = 1\n")
    st = Staging(tmp_path / "s.db")
    cache = tmp_path / "cache"
    analyze_service(svc, st, cache, runner=_EmptyIndexRunner(), incremental=True)
    assert st.get_meta(gaps_checked_key("svc")) is None
    analyze_service(svc, st, cache, runner=_EmptyIndexRunner())
    assert st.get_meta(gaps_checked_key("svc")) == "1"


def test_gaps_create_no_edges_or_nodes(tmp_path):
    svc = _service(
        tmp_path, "from lib import BaseConsumer\n\n\nclass A(BaseConsumer[int]):\n    pass\n"
    )
    st = Staging(tmp_path / "s.db")
    analyze_service(svc, st, tmp_path / "cache", runner=_FailRunner())
    assert len(st.claims_for("idiom_gap", "svc")) == 1
    assert {e.type for e in st.iter_edges()} <= {"CONTAINS", "IMPORTS"}
    assert not any(n.roles for n in st.iter_nodes())
```

- [x] **Step 2: Убедиться, что падают**

Run: `uv run python -m pytest tests/unit/test_idiom_gaps.py -q`
Expected: ошибка сбора `ModuleNotFoundError: No module named 'codegraph.extractors.idiom_gaps'`

- [x] **Step 3: Детектор**

Создать `src/codegraph/extractors/idiom_gaps.py`:

```python
"""idiom_gaps: классы, похожие на Kafka-консьюмер или HTTP-клиент, по которым идиомы не
дали ни одного CONSUMES / http_call (M13 Task 2).

Только диагностика: рёбер, узлов и ролей не создаёт. Результат -- пофайловые claims
"idiom_gap" (staging.add_claims), их читает pipeline/coverage.py. Claims стираются и
переписываются вместе с файлом, поэтому full и incremental ведут себя одинаково, а смена
идиом меняет config_fingerprint и сама форсирует full.

Зачем: потерянная в ws.yaml идиома раньше давала тихий ноль рёбер -- три такие идиомы
нашлись только сверкой со старыми отчётами.

Признаки намеренно узкие -- ложное предупреждение на каждом прогоне хуже пропуска:
  - консьюмер: база `<...Consumer...>[...]`. База без generic-аргумента сюда не входит,
    её считает consumer_base_class_no_generic. TypeVar этого же файла в аргументе --
    промежуточная база, не консьюмер.
  - HTTP-клиент: класс `*Client` и путь, начинающийся с "/", в декораторе метода или в
    аргументе get/post/put/delete/patch.
Известный промах: `session.get(url)`, где url -- переменная, неотличим от
`cache.get(key)` и пробелом не считается.
"""

from __future__ import annotations

from fnmatch import fnmatchcase

from codegraph.config.models import ServiceIdioms
from codegraph.extractors.base import FileContext
from codegraph.extractors.http_client_ext import (
    _enclosing_class,
    _enclosing_method_and_class,
    _is_candidate_call,
    _mini_call,
    _resolve_path,
)
from codegraph.extractors.kafka_ext import _ClassBaseToken, _scan_class_bases
from codegraph.parsing.consts import ConstTable, resolve_arg
from codegraph.parsing.facts import CallFact, DefFact

_CLIENT_GLOB = "*Client"


def gaps_checked_key(service: str) -> str:
    """Ключ staging.meta: полный анализ сервиса уже прошёл через эту проверку. Без него
    пустой список пробелов ничего не значит -- staging собран более старой версией."""
    return f"idiom_gaps_checked:{service}"


def _covered_classes(
    defs_by_index: dict[int, DefFact], node_ids: dict[int | None, str], srcs: set[str],
) -> set[int]:
    covered = set()
    for idx, node_id in node_ids.items():
        if idx is None or node_id not in srcs:
            continue
        cls = _enclosing_class(defs_by_index, defs_by_index[idx])
        if cls is not None:
            covered.add(cls.index)
    return covered


def _gap(kind: str, cls: DefFact, evidence: str, hint: str) -> dict:
    return {
        "kind": kind, "class_name": cls.name, "line": cls.start_line,
        "evidence": evidence, "hint": hint,
    }


# -- консьюмеры --


def _consumer_hint(
    ctx: FileContext, cls: DefFact, tok: _ClassBaseToken, idioms: ServiceIdioms,
) -> str:
    named = [
        i for i in idioms.consumers
        if i.kind == "base_class" and i.base_class is not None
        and fnmatchcase(tok.name_text, i.base_class.rsplit(".", 1)[-1])
    ]
    if not named:
        return f"no base_class consumer idiom for {tok.name_text}"
    methods = {
        d.name for d in ctx.facts.defs if d.kind == "function" and d.parent == cls.index
    }
    handlers = {i.handler_method for i in named if i.handler_method is not None}
    if not handlers & methods:
        return (
            f"idiom names this base, but handler_method {', '.join(sorted(handlers))} "
            "is not in the class"
        )
    return "idiom names this base but gave no CONSUMES: check base_class and generic_arg"


def _consumer_gaps(
    ctx: FileContext, classes: list[DefFact], idioms: ServiceIdioms, covered: set[int],
) -> list[dict]:
    suspects = [
        c for c in classes
        if c.index not in covered and any("Consumer" in b and "[" in b for b in c.base_exprs)
    ]
    if not suspects:
        return []
    base_tokens = _scan_class_bases(ctx.source)
    typevars = {a.target for a in ctx.facts.assigns if a.callee_name == "TypeVar"}
    gaps = []
    for cls in suspects:
        tok = next(
            (
                t for t in base_tokens.get((cls.name_start_byte, cls.name_end_byte), [])
                if t.is_subscript and "Consumer" in t.name_text
                and not typevars & set(t.generic_arg_texts)
            ),
            None,
        )
        if tok is None:
            continue
        evidence = f"{tok.name_text}[{', '.join(tok.generic_arg_texts)}]"
        gaps.append(_gap("consumer", cls, evidence, _consumer_hint(ctx, cls, tok, idioms)))
    return gaps


# -- HTTP-клиенты --


def _path_arg(call: CallFact, consts: ConstTable) -> str | None:
    for arg in call.args:
        path, _ = _resolve_path(resolve_arg(arg, consts))
        if path is not None and path.startswith("/"):
            return path
    return None


def _http_evidence(
    ctx: FileContext, cls: DefFact, defs_by_index: dict[int, DefFact], consts: ConstTable,
) -> tuple[str, bool] | None:
    """(что нашли, это декоратор?) -- первый HTTP-признак класса, либо None."""
    for method in ctx.facts.defs:
        if method.kind != "function" or _enclosing_class(defs_by_index, method) is not cls:
            continue
        for dec_text in method.decorators:
            call = _mini_call(dec_text)
            path = _path_arg(call, consts) if call is not None else None
            if path is not None:
                return f"@{call.callee_name}({path!r})", True
    for call in ctx.facts.calls:
        if not _is_candidate_call(call):
            continue
        hit = _enclosing_method_and_class(defs_by_index, call)
        if hit is None or hit[1] is not cls:
            continue
        path = _path_arg(call, consts)
        if path is not None:
            return f".{call.callee_name}({path!r})", False
    return None


def _http_hint(
    ctx: FileContext, cls: DefFact, by_decorator: bool, idioms: ServiceIdioms,
) -> str:
    covering = [
        i.name for i in idioms.http_clients
        if (i.route_from is not None) == by_decorator
        and fnmatchcase(ctx.relpath, i.file_glob) and fnmatchcase(cls.name, i.class_glob)
    ]
    if covering:
        return f"idiom {', '.join(covering)} covers this class but gave no http_call"
    mode = "with" if by_decorator else "without"
    return f"no http_clients idiom {mode} route_from covers this file and class"


def _http_gaps(
    ctx: FileContext, classes: list[DefFact], defs_by_index: dict[int, DefFact],
    idioms: ServiceIdioms, covered: set[int],
) -> list[dict]:
    suspects = [
        c for c in classes if c.index not in covered and fnmatchcase(c.name, _CLIENT_GLOB)
    ]
    if not suspects:
        return []
    consts = ConstTable.build(ctx.facts, ctx.source)
    gaps = []
    for cls in suspects:
        found = _http_evidence(ctx, cls, defs_by_index, consts)
        if found is not None:
            evidence, by_decorator = found
            hint = _http_hint(ctx, cls, by_decorator, idioms)
            gaps.append(_gap("http_client", cls, evidence, hint))
    return gaps


def find_idiom_gaps(
    ctx: FileContext, node_ids: dict[int | None, str], idioms: ServiceIdioms,
    consumer_srcs: set[str], http_srcs: set[str],
) -> list[dict]:
    """consumer_srcs -- src рёбер CONSUMES от kafka_ext, http_srcs -- src_id claims
    http_call, оба из ЭТОГО файла. Класс с хотя бы одним таким методом накрыт."""
    classes = [d for d in ctx.facts.defs if d.kind == "class"]
    if not classes:
        return []
    defs_by_index = {d.index: d for d in ctx.facts.defs}
    return [
        *_consumer_gaps(
            ctx, classes, idioms, _covered_classes(defs_by_index, node_ids, consumer_srcs),
        ),
        *_http_gaps(
            ctx, classes, defs_by_index, idioms,
            _covered_classes(defs_by_index, node_ids, http_srcs),
        ),
    ]
```

- [x] **Step 4: Проводка в `analyze.py`**

Импорт рядом с остальными экстракторами:

```python
from codegraph.extractors.idiom_gaps import find_idiom_gaps, gaps_checked_key
```

В `_extract_join_and_stage`, в цикле `for rp in relpaths`: построение `node_ids` (вместе с его комментарием и строкой `node_ids[None] = ...`) вынести ИЗ `if domain_active:` — поставить перед ним, на уровень цикла, без изменений внутри. Сразу после него:

```python
            consumer_srcs: set[str] = set()
            http_srcs: set[str] = set()
```

(отступ — уровень тела цикла). В ветке `kafka_active`, после `domain_edges.extend(kr.edges)`:

```python
                consumer_srcs.update(e.src for e in kr.edges if e.type == "CONSUMES")
```

В ветке `http_client_active`, после `staging.add_claims(svc.name, rp, "http_call", hr.claims)`:

```python
                http_srcs.update(c["src_id"] for c in hr.claims)
```

Последним в теле цикла, ВНЕ `if domain_active:` (сервис без единой идиомы — как раз тот случай, который надо показать):

```python
        # M13 T2: диагностика непокрытого -- вне domain_active намеренно: сервис, у
        # которого идиом нет совсем, и есть самый громкий пробел.
        staging.add_claims(
            svc.name, rp, "idiom_gap",
            find_idiom_gaps(ctx, node_ids, svc_idioms, consumer_srcs, http_srcs),
        )
```

В `_analyze_full`, сразу после присваивания `ej = _extract_join_and_stage(...)`:

```python
    # M13 T2: только full проходит по ВСЕМ файлам, поэтому только он вправе сказать
    # "пробелы проверены" (staging от старой версии + --incremental проверил бы часть).
    staging.set_meta(gaps_checked_key(svc.name), "1")
```

- [x] **Step 5: Тесты проходят**

Run: `uv run python -m pytest tests/unit/test_idiom_gaps.py tests/unit/test_pipeline_analyze.py tests/unit/test_kafka_extractor.py tests/unit/test_http_client_extractor.py -q`
Expected: PASS

Если тест расходится с реальным поведением фактов (например, `decorators` или `generic_arg_texts` имеют другую форму) — чинить код или сообщить, а не ослаблять проверку.

- [x] **Step 6: Весь быстрый прогон и линт**

Run: `uv run python -m pytest -q -m "not scip and not emb and not falkordb"` и `uv run ruff check src tests`
Expected: PASS, `All checks passed!`

- [x] **Step 7: Commit**

```bash
git add src/codegraph/extractors/idiom_gaps.py src/codegraph/pipeline/analyze.py tests/unit/test_idiom_gaps.py
git commit -m "feat(m13): detect consumer/HTTP-client classes no idiom covered"
```

---

### Task 2: Числа по сервисам, регрессия и вывод в отчёт

**Files:**
- Create: `src/codegraph/pipeline/coverage.py`
- Modify: `src/codegraph/stores/staging.py` (новый метод после `counts_for_service`), `src/codegraph/pipeline/report.py` (`build_report`, `print_report`), `src/codegraph/cli.py` (`index`)
- Modify: `docs/superpowers/pilot/WORK-MACHINE-FRESH-SETUP-BRIEF.md` (§3.1, §3.2), `docs/superpowers/plans/2026-12-17-m13-working-state.md` (чекбоксы Task 2)
- Test: `tests/unit/test_coverage.py`, `tests/unit/test_cli_index.py`

**Interfaces:**
- Consumes: claims `idiom_gap` (`kind`, `class_name`, `line`, `evidence`, `hint`, плюс `_service`, `_relpath` от `claims_for`) и `gaps_checked_key(service)` из `codegraph.extractors.idiom_gaps`.
- Produces: `Staging.link_counts() -> dict[str, dict[str, int]]`; `coverage.load_previous_report(path: Path) -> dict | None`; `coverage.build_coverage(staging: Staging, services: list[str], previous: dict | None) -> dict` с ключами `counts`, `regressions`, `gaps`, `unchecked`; `build_report(..., coverage: dict | None = None)` → `report["coverage"]`.

- [x] **Step 1: Падающие тесты**

Создать `tests/unit/test_coverage.py`:

```python
"""coverage: пробелы идиом + числа по сервисам + регрессия против прошлого report.json."""

from __future__ import annotations

import json

import pytest
from rich.console import Console

from codegraph.core.schema import EdgeRec, NodeRec
from codegraph.extractors.idiom_gaps import gaps_checked_key
from codegraph.pipeline.coverage import build_coverage, load_previous_report
from codegraph.pipeline.report import build_report, print_report
from codegraph.stores.staging import Staging

ZERO = {"http_call": 0, "consumes_kafka": 0, "consumes_signal": 0, "produces": 0}
GAP = {
    "kind": "consumer", "class_name": "DocConsumer", "line": 7,
    "evidence": "BaseConsumer[DocEvent]", "hint": "no base_class consumer idiom for BaseConsumer",
}


def _edge(src, dst, type_):
    return EdgeRec(
        src=src, dst=dst, type=type_, resolution="static", confidence=1.0, extractor="kafka",
    )


@pytest.fixture
def staging(tmp_path):
    st = Staging(tmp_path / "s.db")
    st.upsert_nodes([
        NodeRec(id=f"sym:{svc}:h{i}", kind="Function", service=svc, name="h", qualified_name="h")
        for svc in ("a", "b") for i in (1, 2)
    ])
    st.upsert_edges([
        _edge("sym:a:h1", "chan:event_type:X", "CONSUMES"),
        _edge("sym:a:h2", "chan:kafka_topic:t", "CONSUMES"),
        _edge("sym:a:h1", "chan:temporal_signal:s", "CONSUMES"),
        _edge("sym:a:h1", "chan:event_type:Y", "PRODUCES"),
        # отправка сигнала -- не Kafka/outbox-продюсер, в produces не входит
        _edge("sym:a:h1", "chan:temporal_signal:s", "PRODUCES"),
        _edge("sym:a:h1", "sym:a:h2", "CALLS"),
    ], origin_service="a")
    st.add_claims("b", "app/c.py", "http_call", [{"path": "/1"}, {"path": "/2"}])
    for svc in ("a", "b"):
        st.set_meta(gaps_checked_key(svc), "1")
    yield st
    st.close()


def test_link_counts_split_by_service_and_kind(staging):
    assert staging.link_counts() == {
        "a": {"consumes_kafka": 2, "consumes_signal": 1, "produces": 1},
        "b": {"http_call": 2},
    }


def test_coverage_counts_are_zero_filled_for_every_service(staging):
    cov = build_coverage(staging, ["a", "b", "c"], None)
    assert cov["counts"] == {
        "a": {**ZERO, "consumes_kafka": 2, "consumes_signal": 1, "produces": 1},
        "b": {**ZERO, "http_call": 2},
        "c": ZERO,
    }
    assert cov["regressions"] == []
    assert cov["unchecked"] == ["c"]


def test_regression_reports_only_drops(staging):
    previous = {"coverage": {"counts": {
        "a": {**ZERO, "consumes_kafka": 5, "consumes_signal": 1, "produces": 0},
        "b": {**ZERO, "http_call": 2},
        "removed-service": {**ZERO, "http_call": 9},
    }}}
    assert build_coverage(staging, ["a", "b"], previous)["regressions"] == [
        {"service": "a", "kind": "consumes_kafka", "before": 5, "after": 2},
    ]


def test_report_without_coverage_section_gives_no_regressions(staging):
    assert build_coverage(staging, ["a"], {"totals": {}})["regressions"] == []


def test_gaps_are_flattened_and_limited_to_workspace_services(staging):
    staging.add_claims("a", "app/b.py", "idiom_gap", [GAP])
    staging.add_claims("gone", "app/b.py", "idiom_gap", [GAP])
    assert build_coverage(staging, ["a", "b"], None)["gaps"] == [
        {"service": "a", "file": "app/b.py", **GAP},
    ]


@pytest.mark.parametrize("content", [None, "{broken", "[]"])
def test_load_previous_report_tolerates_missing_or_broken_file(tmp_path, content):
    path = tmp_path / "report.json"
    if content is not None:
        path.write_text(content)
    assert load_previous_report(path) is None


def test_load_previous_report_reads_dict(tmp_path):
    path = tmp_path / "report.json"
    path.write_text(json.dumps({"coverage": {}}))
    assert load_previous_report(path) == {"coverage": {}}


# -- отчёт --


def _printed(coverage: dict | None) -> str:
    console = Console(record=True, width=80)
    print_report(build_report([], {}, coverage=coverage), console)
    return console.export_text()


def _coverage(**over) -> dict:
    return {"counts": {}, "regressions": [], "gaps": [], "unchecked": [], **over}


def test_build_report_coverage_is_additive():
    assert "coverage" not in build_report([], {})
    assert build_report([], {}, coverage=_coverage())["coverage"] == _coverage()


def test_print_report_is_silent_when_coverage_is_clean():
    assert _printed(_coverage()) == _printed(None)


def test_print_report_names_gap_on_one_line_with_brackets_intact():
    out = _printed(_coverage(gaps=[{"service": "a", "file": "app/b.py", **GAP}]))
    assert "idiom gaps: 1" in out
    assert (
        "a app/b.py:7 DocConsumer -- BaseConsumer[DocEvent]: "
        "no base_class consumer idiom for BaseConsumer"
    ) in out


def test_print_report_names_regression():
    out = _printed(_coverage(regressions=[
        {"service": "a", "kind": "consumes_kafka", "before": 16, "after": 0},
    ]))
    assert "a consumes_kafka 16 -> 0" in out


def test_print_report_names_unchecked_services():
    out = _printed(_coverage(unchecked=["a", "b"]))
    assert "idiom gaps not checked for a, b" in out
    assert "without --incremental" in out
```

В конец `tests/unit/test_cli_index.py`:

```python
# -- M13 T2: coverage section (idiom gaps + per-service drop vs the previous report) --


def test_index_compares_counts_with_previous_report(tmp_path, monkeypatch):
    """Прошлый report.json читается ДО перезаписи: падение видно и в выводе, и в JSON."""
    root = _write_workspace(tmp_path)
    report_path = root / ".codegraph" / "report.json"
    report_path.parent.mkdir(parents=True)
    report_path.write_text(json.dumps({"coverage": {"counts": {"svc0": {"http_call": 9}}}}))
    _patch_common(monkeypatch, _old_shaped_analyze_fake(), _chunk_embed_spy([]))

    result = runner.invoke(app, ["index", str(root), "--no-embed"])

    assert result.exit_code == 0, result.output
    assert "svc0 http_call 9 -> 0" in result.output
    coverage = json.loads(report_path.read_text())["coverage"]
    assert coverage["regressions"] == [
        {"service": "svc0", "kind": "http_call", "before": 9, "after": 0},
    ]
    assert coverage["counts"]["svc0"]["http_call"] == 0
```

- [x] **Step 2: Убедиться, что падают**

Run: `uv run python -m pytest tests/unit/test_coverage.py tests/unit/test_cli_index.py -q`
Expected: `ModuleNotFoundError: No module named 'codegraph.pipeline.coverage'`; новый тест CLI — FAIL.

- [x] **Step 3: `Staging.link_counts`**

В `src/codegraph/stores/staging.py`, методом класса после `counts_for_service`:

```python
    def link_counts(self) -> dict[str, dict[str, int]]:
        """Кросс-сервисные находки по сервису-источнику (M13 T2): http_call (claims),
        consumes_kafka / consumes_signal, produces (без отправки temporal-сигналов).
        Сервис берётся из nodes по e.src, а не из origin_service: рёбра линковки (S7)
        пишутся с пустым origin_service. Нулевые виды в dict не попадают."""
        rows = self._db.execute(
            "SELECT service, 'http_call', COUNT(*) FROM claims "
            "WHERE kind='http_call' GROUP BY service "
            "UNION ALL "
            "SELECT n.service, CASE WHEN e.type='PRODUCES' THEN 'produces' "
            "WHEN e.dst LIKE 'chan:temporal_signal:%' THEN 'consumes_signal' "
            "ELSE 'consumes_kafka' END, COUNT(DISTINCT e.src || '|' || e.dst) "
            "FROM edges e JOIN nodes n ON n.id = e.src "
            "WHERE e.type='CONSUMES' "
            "OR (e.type='PRODUCES' AND e.dst NOT LIKE 'chan:temporal_signal:%') "
            "GROUP BY 1, 2"
        )
        out: dict[str, dict[str, int]] = {}
        for service, kind, n in rows:
            out.setdefault(service, {})[kind] = n
        return out
```

- [x] **Step 4: `pipeline/coverage.py`**

```python
"""Полнота графа относительно кода и прошлого прогона (M13 Task 2): пробелы идиом,
числа по сервисам, их падение. Только диагностика -- на граф и exit-код не влияет.

Регрессия сравнивается с прошлым report.json, поэтому о падении сообщает один раз:
следующий прогон сравнивает уже с новыми числами. Постоянный сигнал -- пробелы (gaps).
"""

from __future__ import annotations

import json
from pathlib import Path

from codegraph.extractors.idiom_gaps import gaps_checked_key
from codegraph.stores.staging import Staging

_KINDS = ("http_call", "consumes_kafka", "consumes_signal", "produces")


def load_previous_report(path: Path) -> dict | None:
    """report.json прошлого прогона; None, если файла нет или он нечитаем -- сравнивать
    не с чем, а индексация из-за диагностики падать не должна."""
    try:
        report = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return report if isinstance(report, dict) else None


def build_coverage(staging: Staging, services: list[str], previous: dict | None) -> dict:
    """counts -- по каждому сервису воркспейса; regressions -- что упало против previous;
    gaps -- claims idiom_gap; unchecked -- сервисы, чей staging собран до появления
    проверки пробелов (пустой gaps для них ничего не значит)."""
    staged = staging.link_counts()
    counts = {s: {k: staged.get(s, {}).get(k, 0) for k in _KINDS} for s in services}
    before = (previous or {}).get("coverage", {}).get("counts", {})
    regressions = [
        {"service": s, "kind": k, "before": before[s][k], "after": counts[s][k]}
        for s in services if s in before
        for k in _KINDS if before[s].get(k, 0) > counts[s][k]
    ]
    gaps = [
        {
            "service": c["_service"], "file": c["_relpath"], "kind": c["kind"],
            "class_name": c["class_name"], "line": c["line"],
            "evidence": c["evidence"], "hint": c["hint"],
        }
        for c in staging.claims_for("idiom_gap") if c["_service"] in counts
    ]
    gaps.sort(key=lambda g: (g["service"], g["file"], g["line"]))
    unchecked = [s for s in services if staging.get_meta(gaps_checked_key(s)) is None]
    return {
        "counts": counts, "regressions": regressions, "gaps": gaps, "unchecked": unchecked,
    }
```

- [x] **Step 5: Отчёт**

`build_report`: последним параметром `coverage: dict | None = None`; в докстринге одна фраза («coverage (M13 T2) — возврат coverage.build_coverage, ключ "coverage" только если передан»); перед `return report`:

```python
    if coverage is not None:
        report["coverage"] = dict(coverage)
```

`print_report`: сразу перед `degraded_services = health.get("degraded_services", [])` вызвать `_print_coverage(report.get("coverage", {}), console)`; функцию поставить над `print_report`:

```python
def _print_coverage(coverage: dict, console: Console) -> None:
    """M13 T2: каждое предупреждение называет место и что сверить. Имена классов и базы
    -- чужой текст с квадратными скобками, поэтому escape(); soft_wrap -- чтобы строку
    можно было скопировать целиком."""
    gaps = coverage.get("gaps", [])
    if gaps:
        console.print(
            f"[yellow]idiom gaps: {len(gaps)} class(es) look like consumers or HTTP "
            "clients, but no idiom produced anything for them[/]",
            soft_wrap=True,
        )
        for g in gaps:
            console.print(
                escape(
                    f"  {g['service']} {g['file']}:{g['line']} {g['class_name']} -- "
                    f"{g['evidence']}: {g['hint']}"
                ),
                soft_wrap=True, highlight=False,
            )
    regressions = coverage.get("regressions", [])
    if regressions:
        detail = ", ".join(
            f"{r['service']} {r['kind']} {r['before']} -> {r['after']}" for r in regressions
        )
        console.print(
            f"[yellow]dropped since previous report: {escape(detail)}[/]", soft_wrap=True,
        )
    unchecked = coverage.get("unchecked", [])
    if unchecked:
        console.print(
            f"[yellow]idiom gaps not checked for {escape(', '.join(unchecked))}: "
            "staging predates this check, run 'codegraph index' without --incremental[/]",
            soft_wrap=True,
        )
```

- [x] **Step 6: CLI**

В `cli.py` импорт `from codegraph.pipeline.coverage import build_coverage, load_previous_report`. В `index`, сразу после `codegraph_dir = ...`:

```python
    report_path = codegraph_dir / "report.json"
    previous_report = load_previous_report(report_path)  # до перезаписи ниже
```

Внутри `with Staging(...)`, после `link_report = link_workspace(cfg, staging)`:

```python
        coverage = build_coverage(staging, [s.name for s in cfg.services], previous_report)
```

И финал:

```python
    report = build_report(per_service, load_stats, link_report, chunk_report, coverage)
    write_report(report, report_path)
```

- [x] **Step 7: Тесты проходят**

Run: `uv run python -m pytest tests/unit/test_coverage.py tests/unit/test_cli_index.py tests/unit/test_cli_m1b.py tests/unit/test_cli_chunk_embed.py tests/unit/test_pipeline_report.py tests/unit/test_staging.py -q`
Expected: PASS

- [x] **Step 8: Документы**

В брифе `WORK-MACHINE-FRESH-SETUP-BRIEF.md`:
- §3.1, перед SQL: «Индексатор печатает это сам: `idiom gaps` — классы без идиомы, `dropped since previous report` — падение чисел. Числа лежат в `report.json` → `coverage.counts`. Первый прогон после обновления codegraph — без `--incremental`. SQL ниже — для ручной сверки.»
- §3.2, первой строкой: «Строка `idiom gaps` называет файл, класс и чего не хватает — начинать с неё.»

В `2026-12-17-m13-working-state.md` отметить три чекбокса Task 2 и дописать ссылку: «План: `2026-12-17-m13-task2-idiom-gaps.md`».

- [x] **Step 9: Весь быстрый прогон и линт**

Run: `uv run python -m pytest -q -m "not scip and not emb and not falkordb"` и `uv run ruff check src tests`
Expected: PASS, `All checks passed!`

- [x] **Step 10: Commit**

```bash
git add src/codegraph/pipeline/coverage.py src/codegraph/pipeline/report.py src/codegraph/stores/staging.py src/codegraph/cli.py tests/unit/test_coverage.py tests/unit/test_cli_index.py docs/superpowers/pilot/WORK-MACHINE-FRESH-SETUP-BRIEF.md docs/superpowers/plans/2026-12-17-m13-working-state.md
git commit -m "feat(m13): report idiom gaps and per-service drops after index"
```

---

### После задач

- [x] Финальное ревью ветки.
- [x] Проверка CLI на живом FalkorDB (skill `verify`): `index` на `fixtures/workspace.yaml` — тишина; на копии `fixtures/realstack` с вырезанной consumer-идиомой — названы класс и падение чисел. Нужен Docker.
- [x] Полный прогон тестов с контейнером (falkordb-тесты, гейты M1–M10).

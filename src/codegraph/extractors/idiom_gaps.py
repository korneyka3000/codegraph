"""idiom_gaps: классы, похожие на Kafka-консьюмер или HTTP-клиент, по которым идиомы не
дали ни одного CONSUMES / http_call (M13 Task 2).

Только диагностика: рёбер, узлов и ролей не создаёт. Результат -- пофайловые claims
"idiom_gap" (staging.add_claims), их читает pipeline/coverage.py. Claims стираются и
переписываются вместе с файлом, поэтому full и incremental ведут себя одинаково, а смена
идиом меняет config_fingerprint и сама форсирует full.

Зачем: потерянная в ws.yaml идиома раньше давала тихий ноль рёбер -- три такие идиомы
нашлись только сверкой со старыми отчётами.

Признаки намеренно узкие -- ложное предупреждение на каждом прогоне хуже пропуска:
  - консьюмер: база `<...Consumer...>[...]`. База без generic-аргумента сюда не входит
    (если идиома уже называет такую базу, её считает consumer_base_class_no_generic; без
    идиомы такой класс не виден нигде). TypeVar этого же файла в аргументе --
    промежуточная база, не консьюмер.
  - HTTP-клиент: класс `*Client` и путь, начинающийся с "/" и содержащий литеральный
    сегмент (не только переменные), -- в любом аргументе декоратора метода или в
    аргументе 0 (либо `url=`, `path=`) get/post/put/delete/patch.

Известные промахи:
  - `session.get(url)` с переменной и путь, целиком собранный из переменных
    (`get(f"{base}/{key}")`): неотличимы от `cache.get(key)`;
  - частично покрытый класс: один метод дал http_call, остальные нет;
  - промежуточная generic-база, в имени которой нет "Consumer";
  - маршрут из импортированной константы; `session.request("GET", ...)`;
  - клиенты, чьё имя не `*Client`.
Известные ложные срабатывания:
  - TypeVar, импортированный из другого модуля, не распознаётся: промежуточная generic-база
    с ним попадёт в отчёт; так же PEP 695 `class X[T](BaseConsumer[T])`;
  - handler-класс dispatch_dict, зарегистрированный из другого файла;
  - тестовые классы, если tests не исключены из индекса.
"""

from __future__ import annotations

import re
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
from codegraph.parsing.facts import ArgFact, DefFact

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


def _mentions(text: str, names: set[str]) -> bool:
    """Любое из имён -- целое слово в тексте generic-аргумента (`Envelope[T]` упоминает T)."""
    return any(re.search(rf"\b{re.escape(n)}\b", text) for n in names)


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
                and not any(_mentions(text, typevars) for text in t.generic_arg_texts)
            ),
            None,
        )
        if tok is None:
            continue
        evidence = f"{tok.name_text}[{', '.join(tok.generic_arg_texts)}]"
        gaps.append(_gap("consumer", cls, evidence, _consumer_hint(ctx, cls, tok, idioms)))
    return gaps


# -- HTTP-клиенты --


_LITERAL_SEGMENT = re.compile(r"/[^/{]")


def _first_path(args: list[ArgFact], consts: ConstTable) -> str | None:
    for arg in args:
        path, _ = _resolve_path(resolve_arg(arg, consts))
        if path is not None and path.startswith("/") and _LITERAL_SEGMENT.search(path):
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
            path = _first_path(call.args, consts) if call is not None else None
            if path is not None:
                return f"@{call.callee_name}({path!r})", True
    for call in ctx.facts.calls:
        if not _is_candidate_call(call):
            continue
        hit = _enclosing_method_and_class(defs_by_index, call)
        if hit is None or hit[1] is not cls:
            continue
        # не все аргументы: в `cache.get(key, "/tmp/cache")` путь -- значение по умолчанию
        url_args = [a for a in call.args if a.index == 0 or a.keyword in ("url", "path")]
        path = _first_path(url_args, consts)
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

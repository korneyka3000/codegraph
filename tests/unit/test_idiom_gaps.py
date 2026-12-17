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
from codegraph.pipeline.diff import service_delta
from codegraph.pipeline.scan import scan_service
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


@pytest.mark.parametrize("decorator", [
    '@endpoint("GET", "/docs/{id}")',  # идиома поддерживает это через route_from.arg
    '@path_template(template="/docs/{id}")',
])
def test_decorator_path_is_found_in_any_argument(tmp_path, decorator):
    svc = _service(
        tmp_path, f"class DocClient:\n    {decorator}\n    async def get(self, id):\n        pass\n"
    )
    [gap] = _gaps(tmp_path, svc, None)
    assert gap["class_name"] == "DocClient"
    assert "'/docs/{id}'" in gap["evidence"]


def test_typevar_name_inside_event_name_does_not_hide_the_consumer(tmp_path):
    svc = _service(tmp_path, (
        "from typing import TypeVar\nfrom lib import BaseConsumer\n\nEvent = TypeVar('Event')\n\n\n"
        "class A(BaseConsumer[DocEvent]):\n    pass\n"
    ))
    assert [g["class_name"] for g in _gaps(tmp_path, svc, None)] == ["A"]


# -- ложные срабатывания --


@pytest.mark.parametrize("source", [
    # *Client без HTTP
    "class CacheClient:\n    def read(self, key):\n        return self._cache.get(key)\n",
    "class CacheClient:\n    def read(self, p, k):\n        return self._cache.get(f'{p}:{k}')\n",
    "class ConfigClient:\n    timeout: int = 5\n",
    # путь не начинается с "/": литеральный сегмент есть только дальше
    "class CacheClient:\n    def read(self, p, k):\n"
    "        return self._cache.get(f'{p}:{k}/meta')\n",
    # путь только во втором позиционном аргументе: это default, а не маршрут
    "class CacheClient:\n    def read(self, k):\n        return self._cache.get(k, '/tmp/cache')\n",
    # TypeVar внутри вложенного generic-аргумента
    "from typing import TypeVar\nfrom lib import BaseConsumer\n\nT = TypeVar('T')\n\n\n"
    "class LocalConsumer(BaseConsumer[Envelope[T]]):\n    pass\n",
    # путь целиком из переменных: ни одного литерального сегмента
    "class CacheClient:\n    def read(self, key):\n"
    "        return self._redis.get(f\"{self._prefix}/{key}\")\n",
    # HTTP-подобный вызов вне *Client
    "class Loader:\n    def read(self):\n        return self._s.get('/documents')\n",
    # консьюмер без generic-аргумента: не наш признак (имя базы в идиоме -- тогда его
    # считает consumer_base_class_no_generic; без идиомы он нигде не виден)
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


def test_gaps_create_no_edges_or_nodes(tmp_path, monkeypatch):
    """Тот же сервис с отключённым детектором даёт те же узлы и рёбра."""
    source = "from lib import BaseConsumer\n\n\nclass A(BaseConsumer[int]):\n    pass\n"

    def run(name, with_detector):
        if not with_detector:
            monkeypatch.setattr("codegraph.pipeline.analyze.find_idiom_gaps", lambda *a: [])
        base = tmp_path / name
        base.mkdir()
        st = Staging(base / "s.db")
        analyze_service(
            _service(base, source), st, base / "cache", runner=_FailRunner(),
        )
        return st

    with_gaps = run("on", True)
    without = run("off", False)
    assert len(with_gaps.claims_for("idiom_gap", "svc")) == 1
    assert without.claims_for("idiom_gap", "svc") == []
    assert sorted(with_gaps.iter_nodes(), key=lambda n: n.id) == sorted(
        without.iter_nodes(), key=lambda n: n.id)
    assert sorted(with_gaps.iter_edges(), key=repr) == sorted(without.iter_edges(), key=repr)


def test_idiom_of_the_other_mode_does_not_count_as_covering(tmp_path):
    """route_from-идиома покрывает тот же файл и класс, но у verb-клиента путь в вызове."""
    svc = _service(tmp_path, _VERB_CLIENT)
    idioms = ServiceIdioms(http_clients=[HttpClientIdiom(
        name="deco", file_glob="**/clients/*.py", base_url={"env": "X_URL"},
        route_from={"decorator": "path_template", "arg": 0},
        call="driver.fetch", verb_from={"request_ctor": "Request", "enum": "Method"},
    )])
    [gap] = _gaps(tmp_path, svc, idioms)
    assert gap["hint"] == "no http_clients idiom without route_from covers this file and class"


def test_gap_claims_survive_a_skipped_run(tmp_path):
    svc = _service(
        tmp_path, "from lib import BaseConsumer\n\n\nclass A(BaseConsumer[int]):\n    pass\n"
    )
    st = Staging(tmp_path / "s.db")
    cache = tmp_path / "cache"
    analyze_service(svc, st, cache, runner=_EmptyIndexRunner())
    delta = service_delta(
        dict(st.files_for_service("svc")), scan_service(svc.path, svc.exclude)[0],
    )
    assert delta.empty
    report = analyze_service(
        svc, st, cache, runner=_EmptyIndexRunner(),
        incremental=True, prior_delta=delta, fingerprint_ok=True,
    )
    assert report["mode"] == "skipped"
    assert [g["class_name"] for g in st.claims_for("idiom_gap", "svc")] == ["A"]

"""scripts/compare_agents.py на подставном `claude`: честность сравнения и подсчёт."""

from __future__ import annotations

import importlib.util
import json
import re
import stat
import subprocess
import sys
import time
from pathlib import Path

import pytest
import redis.exceptions
import yaml

from codegraph.config.loader import load_workspace
from codegraph.mcp.server import START_HINT
from codegraph.stores.falkordb.connection import (
    LocalStartFailed,
    StoreUnavailable,
    store_error_text,
)

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("compare_agents", ROOT / "scripts/compare_agents.py")
ca = importlib.util.module_from_spec(_spec)
sys.modules["compare_agents"] = ca
_spec.loader.exec_module(ca)

# Пишет свои аргументы в calls.jsonl и отвечает как `claude -p --output-format stream-json`.
# Поведение на очередной вызов -- слово из plan.txt, по умолчанию ok.
FAKE_CLAUDE = """#!{python}
import json, os, pathlib, sys, time
here = pathlib.Path({here!r})
args = sys.argv[1:]
if args == ["--version"]:
    print((here / "version.txt").read_text())
    sys.exit(0)
with open(here / "calls.jsonl", "a") as f:
    f.write(json.dumps(args) + "\\n")
(here / "autoupdate.txt").write_text(os.environ.get("DISABLE_AUTOUPDATER", ""))
plan = (here / "plan.txt").read_text().split()
step = plan.pop(0) if plan else "ok"
(here / "plan.txt").write_text(" ".join(plan))
mcp = json.loads(pathlib.Path(args[args.index("--mcp-config") + 1]).read_text())["mcpServers"]
tools = args[args.index("--tools") + 1].split(",") + (["Bash"] if step == "extra_tool" else [])
tools += ["mcp__codegraph__trace_process"] if mcp else []
def emit(e): print(json.dumps(e, ensure_ascii=False), flush=True)
emit({{"type": "system", "subtype": "init", "model": "m-1-resolved", "tools": tools,
      "claude_code_version": ("10.0" if step == "updated"
                              else (here / "version.txt").read_text().split()[0]),
      "mcp_servers": [{{"name": n, "status": "failed" if step == "no_mcp" else "connected"}}
                      for n in mcp]}})
if step == "silent":
    time.sleep(30)
tool = "mcp__codegraph__trace_process" if mcp else "Grep"
if step != "early_error":
    emit({{"type": "assistant", "message": {{"content": [
        {{"type": "tool_use", "id": "t1", "name": tool, "input": {{}}}}]}}}})
    answer = {{"db_down": {down!r}, "db_down_slow": {down!r}, "db_slow": {slow!r}}}.get(
        step, "нет узла")
    emit({{"type": "user", "message": {{"content": [
        {{"type": "tool_result", "tool_use_id": "t1",
          "content": json.dumps({{"error": answer}}, ensure_ascii=False)}}]}}}})
if step in ("slow", "db_down_slow"):
    time.sleep(30)
result = {{"type": "result", "subtype": "success", "is_error": False,
          "result": "ответ " + ("сервера" if mcp else "без сервера") + "\\u2028 и ещё строка",
          "duration_ms": 2000, "total_cost_usd": 0.5, "permission_denials": [],
          "terminal_reason": "completed",
          "usage": {{"input_tokens": 10, "cache_creation_input_tokens": 20,
                    "cache_read_input_tokens": 30, "output_tokens": 40}}}}
if step == "api_error":
    result.update(is_error=True, terminal_reason="api_error", result="Failed to authenticate")
if step in ("model_error", "early_error"):
    result.update(is_error=True, subtype="error_max_turns", terminal_reason="max_turns",
                  result=None)
if step == "unknown_error":
    result.update(is_error=True, subtype="error_during_execution",
                  terminal_reason="model_error", result=None)
emit(result)
if step == "hang":
    time.sleep(30)
"""

GRAPH = {"узлов": 5, "рёбер": 7, "report.json": "abc"}
# настоящие тексты codegraph: базы нет / работающая база не успела ответить
DB_DOWN_TEXT = store_error_text(StoreUnavailable("Connection refused"), START_HINT)
DB_SLOW_TEXT = store_error_text(redis.exceptions.ResponseError("Query timed out"), START_HINT)


class Bench:
    def __init__(self, tmp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp = tmp
        self.graph = dict(GRAPH)
        monkeypatch.setattr(ca, "graph_state", lambda workspace, cfg: dict(self.graph))
        monkeypatch.setattr(ca, "GRACE_S", 0.3)
        monkeypatch.setenv("HOME", str(tmp / "home"))
        self.claude = tmp / "claude"
        self.claude.write_text(FAKE_CLAUDE.format(
            python=sys.executable, here=str(tmp), down=DB_DOWN_TEXT, slow=DB_SLOW_TEXT,
        ))
        self.claude.chmod(self.claude.stat().st_mode | stat.S_IXUSR)
        (tmp / "version.txt").write_text("9.9 (fake)")
        self.plan()
        self.code = tmp / "code"  # один репозиторий на оба сервиса, как у fixtures/
        for name in ("alpha", "beta"):
            (self.code / name).mkdir(parents=True)
            (self.code / name / "app.py").write_text("x = 1\n")
        self.git("init", "-q")
        self.git("add", ".")
        self.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
        self.workspace = tmp / "ws.yaml"
        self.workspace.write_text(yaml.safe_dump({
            "version": 1, "graph_name": "g",
            "services": [{"name": n, "path": f"./code/{n}"} for n in ("alpha", "beta")],
        }))
        self.questions = tmp / "questions.yaml"
        self.out = tmp / "out"
        self.write_questions()

    def git(self, *cmd: str) -> None:
        subprocess.run(["git", "-C", str(self.code), *cmd], check=True, capture_output=True)

    def plan(self, *steps: str) -> None:
        (self.tmp / "plan.txt").write_text(" ".join(steps))

    def write_questions(self, **override) -> None:
        data = {
            "criterion": "A находит больше",
            "questions": [
                {"id": "q1", "kind": "chain", "ask": "Что после X?", "expect": ["раз", "два"]},
                {"id": "q-2", "kind": "trap", "ask": "Кто читает Y?", "expect": ["никто"]},
            ],
        }
        self.questions.write_text(yaml.safe_dump({**data, **override}, allow_unicode=True))

    def run(self, *extra: str) -> int:
        return ca.main([
            "run", str(self.questions), "--workspace", str(self.workspace),
            "--out", str(self.out), "--model", "m-1", "--claude", str(self.claude), *extra,
        ])

    def report(self) -> int:
        return ca.main(["report", str(self.out)])

    def calls(self) -> list[list[str]]:
        path = self.tmp / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def private(self, name: str) -> Path:
        return self.out / "private" / name

    def key(self) -> dict[str, str]:
        return json.loads(self.private("key.json").read_text())

    def metrics(self) -> dict:
        return json.loads(self.private("metrics.json").read_text())

    def score(self, by_arm: dict[str, dict] | None = None) -> None:
        """Оценка одинакова для всех ответов одного агента на вопрос: {"q1-A": {...}}."""
        path = self.out / "blind" / "scores.yaml"
        scores = yaml.safe_load(path.read_text())
        for label, run in self.key().items():
            good = {"found": [1], "hedged": [], "extra": 0, "invented": 0}
            scores[label].update((by_arm or {}).get(run.rsplit("-", 1)[0], good))
        path.write_text(yaml.safe_dump(scores))


@pytest.fixture
def bench(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Bench:
    return Bench(tmp_path, monkeypatch)


# -- агенты равны во всём, кроме codegraph --


def test_agents_get_identical_calls_except_for_the_mcp_config(bench):
    assert bench.run("--runs", "1") == 0
    calls = [c for c in bench.calls() if "Что после X?" in c[c.index("-p") + 1]]
    assert len(calls) == 2
    configs = []
    for call in calls:
        i = call.index("--mcp-config") + 1
        configs.append(json.loads(Path(call[i]).read_text())["mcpServers"])
        call[i] = ""
    assert calls[0] == calls[1]
    assert sorted(len(c) for c in configs) == [0, 1]
    assert "--strict-mcp-config" in calls[0]
    assert "codegraph" not in calls[0][calls[0].index("-p") + 1]


def test_agents_can_only_read_and_only_inside_the_services(bench):
    """Правило разрешения для Read открыло бы агенту любой файл, включая эталоны."""
    assert bench.run("--runs", "1") == 0
    call = bench.calls()[0]
    assert call[call.index("--tools") + 1] == "Glob,Grep,Read"
    assert call[call.index("--allowedTools") + 1] == "mcp__codegraph"
    assert call[call.index("--permission-prompts") + 1] == "none"
    dirs = call[call.index("--add-dir") + 1:]
    assert dirs == [str(bench.code / "alpha"), str(bench.code / "beta")]


# -- условия записаны до прогона и не меняются --


@pytest.mark.parametrize("bad", [
    {"criterion": "  "},
    {"questions": []},
    {"questions": [{"id": "q1", "kind": "chain", "ask": "?", "expect": []}]},
    {"questions": [{"id": "q1", "kind": "chain", "ask": "?", "expect": "одной строкой"}]},
    {"questions": [{"id": "q1", "kind": "chain", "ask": ["?"], "expect": ["x"]}]},
    {"questions": [{"id": "q1", "kind": "other", "ask": "?", "expect": ["x"]}]},
    {"questions": [{"id": 1, "kind": "chain", "ask": "?", "expect": ["x"]}]},
    {"questions": [{"id": "q1", "kind": "chain", "ask": "?", "expect": ["x"]}] * 2},
    {"questions": [{"id": i, "kind": "chain", "ask": "?", "expect": ["x"]} for i in ("q1", "Q1")]},
    {"questions": [{"id": "alpha-flow", "kind": "chain", "ask": "?", "expect": ["x"]}]},
    {"criterion": "A лучше на вопросах про Beta"},
])
def test_nothing_runs_on_a_bad_questions_file(bench, bad):
    bench.write_questions(**bad)
    assert bench.run() == 1
    assert bench.calls() == []


def test_broken_yaml_is_an_ordinary_refusal(bench, capsys):
    bench.questions.write_text("criterion: [")
    assert bench.run() == 1
    assert "остановлено" in capsys.readouterr().out


def test_questions_inside_a_service_are_refused(bench):
    bench.questions = bench.code / "alpha" / "questions.yaml"
    bench.write_questions()
    assert bench.run() == 1
    assert bench.calls() == []


def test_user_memory_that_names_codegraph_is_refused(bench):
    memory = bench.tmp / "home" / ".claude" / "CLAUDE.md"
    memory.parent.mkdir(parents=True)
    memory.write_text("Всегда пользуйся Codegraph.")
    assert bench.run("--setting-sources", "user") == 1
    assert bench.run() == 0  # без пользовательских настроек файл не читается


def test_services_outside_git_are_refused(bench, tmp_path):
    (tmp_path / "plain").mkdir()
    ws = yaml.safe_load(bench.workspace.read_text())
    ws["services"][0]["path"] = "./plain"
    bench.workspace.write_text(yaml.safe_dump(ws))
    assert bench.run() == 1
    assert bench.calls() == []


def _edit_criterion(b: Bench) -> None:
    b.write_questions(criterion="B находит больше")


def _edit_code(b: Bench) -> None:
    (b.code / "alpha" / "app.py").write_text("x = 2\n")


def _edit_code_again(b: Bench) -> None:
    (b.code / "alpha" / "app.py").write_text("x = 3\n")


def _edit_workspace(b: Bench) -> None:
    b.workspace.write_text(b.workspace.read_text() + "# правка\n")


def _reload_graph(b: Bench) -> None:
    b.graph["узлов"] = 6


def _update_claude(b: Bench) -> None:
    (b.tmp / "version.txt").write_text("10.0 (fake)")


@pytest.mark.parametrize("change", [
    _edit_criterion, _edit_code, _edit_workspace, _reload_graph, _update_claude,
])
def test_conditions_cannot_change_after_the_first_run(bench, capsys, change):
    assert bench.run("--runs", "1") == 0
    change(bench)
    assert bench.run("--runs", "1") == 1
    assert "изменено" in capsys.readouterr().out


def _add_file(b: Bench) -> None:
    (b.code / "alpha" / "new.py").write_text("y = 1\n")


def _edit_added_file(b: Bench) -> None:
    (b.code / "alpha" / "new.py").write_text("y = 2\n")


@pytest.mark.parametrize(("first", "second"), [
    (_edit_code, _edit_code_again), (_add_file, _edit_added_file),
])
def test_another_edit_of_already_edited_code_is_noticed(bench, first, second):
    first(bench)
    assert bench.run("--runs", "1") == 0
    assert bench.run("--runs", "1") == 0
    second(bench)
    assert bench.run("--runs", "1") == 1


def test_refusal_names_the_changed_service_and_file(bench, capsys):
    """Иначе после 40 сессий не понять, какой `.DS_Store` остановил прогон."""
    assert bench.run("--runs", "1") == 0
    _add_file(bench)
    assert bench.run("--runs", "1") == 1
    out = capsys.readouterr().out
    assert "alpha: alpha/new.py" in out and "beta:" not in out  # путь от корня репозитория


def test_links_in_a_service_are_part_of_its_state(bench):
    """Ссылку на каталог и битую ссылку нельзя прочесть как файл: в счёт идёт цель ссылки."""
    (bench.code / "alpha" / "dir").symlink_to(bench.tmp)
    (bench.code / "alpha" / "gone").symlink_to(bench.tmp / "nowhere")
    assert bench.run("--runs", "1") == 0
    assert bench.run("--runs", "1") == 0
    (bench.code / "alpha" / "gone").unlink()
    (bench.code / "alpha" / "gone").symlink_to(bench.tmp / "elsewhere")
    assert bench.run("--runs", "1") == 1


def test_user_settings_are_frozen_when_they_are_used(bench):
    settings = bench.tmp / "home" / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text('{"effortLevel": "medium"}')
    assert bench.run("--runs", "1", "--setting-sources", "user") == 0
    settings.write_text('{"effortLevel": "high"}')
    assert bench.run("--runs", "1", "--setting-sources", "user") == 1


def test_claude_update_between_starts_needs_a_stated_reason(bench, capsys):
    assert bench.run("--runs", "1") == 0
    _update_claude(bench)
    assert bench.run("--runs", "1") == 1
    assert "--claude-updated" in capsys.readouterr().out
    assert bench.run("--runs", "1", "--claude-updated", "обновился сам") == 0
    assert bench.run("--runs", "1") == 0  # новая версия теперь и есть замороженная
    bench.score()
    assert bench.report() == 0
    summary = (bench.out / "summary.md").read_text()
    assert "claude обновлялся между запусками: 9.9 (fake) -> 10.0 (fake) (обновился сам)" in summary


def test_claude_update_in_the_middle_of_a_start_stops_the_run(bench, capsys):
    """Версию сверяет каждая сессия: `claude --version` смотрят только при старте."""
    bench.plan("ok", "updated")
    assert bench.run("--runs", "1") == 1
    assert "--claude-updated" in capsys.readouterr().out
    assert [f["why"] for f in json.loads(bench.private("invalid.json").read_text())] == [
        "claude 10.0 вместо 9.9 (fake)"
    ]
    _update_claude(bench)
    assert bench.run("--runs", "1", "--claude-updated", "обновился сам") == 0
    assert len(bench.calls()) == 5  # одна сессия не в зачёте, четыре ответа


def test_reason_for_the_update_cannot_name_a_service(bench, capsys):
    """Причина печатается в summary.md, а он выносится с машины."""
    assert bench.run("--runs", "1") == 0
    _update_claude(bench)
    assert bench.run("--runs", "1", "--claude-updated", "пока чинил alpha") == 1
    assert "имя сервиса (alpha)" in capsys.readouterr().out


def test_stated_reason_covers_only_the_claude_update(bench):
    assert bench.run("--runs", "1") == 0
    _update_claude(bench)
    _edit_code(bench)
    assert bench.run("--runs", "1", "--claude-updated", "обновился сам") == 1


def test_check_runs_no_sessions(bench, capsys):
    assert ca.main(["check", "--workspace", str(bench.workspace)]) == 0
    out = capsys.readouterr().out
    assert "граф g: 5 узлов, 7 рёбер" in out and "alpha:" in out and "beta:" in out
    assert bench.calls() == []


@pytest.mark.parametrize("option", [("--runs", "2"), ("--timeout", "5"), ("--model", "m-2"),
                                    ("--setting-sources", "user")])
def test_run_options_cannot_change_after_the_first_run(bench, option):
    assert bench.run("--runs", "1") == 0
    assert bench.run("--runs", "1", *option) == 1


def test_missing_or_wrong_graph_stops_before_any_session(bench, monkeypatch):
    def broken(workspace, cfg):
        raise ca.Stop("в базе нет графа")

    monkeypatch.setattr(ca, "graph_state", broken)
    assert bench.run() == 1
    assert bench.calls() == []


# -- что считается сбоем окружения, а что остаётся в зачёте --


def test_second_start_continues_instead_of_repeating(bench):
    bench.plan("ok", "api_error", "api_error")
    assert bench.run("--runs", "1") == 1  # два сбоя подряд -- остановка
    assert len(bench.calls()) == 3
    assert bench.run("--runs", "1") == 0
    assert len(bench.calls()) == 6  # из четырёх прогонов один уже был


@pytest.mark.parametrize("failure", [
    "api_error", "no_mcp", "silent", "extra_tool", "db_down", "db_down_slow", "unknown_error",
    "early_error",
])
def test_environment_failure_is_repeated_and_counted_for_its_agent(bench, failure):
    bench.plan(failure)  # первым всегда идёт A на первый вопрос
    assert bench.run("--runs", "1", "--timeout", "1") == 0
    metrics = bench.metrics()
    assert len(metrics["runs"]) == 4
    assert metrics["invalid"] == {"A": 1, "B": 0}
    assert all(r["status"] == "ok" for r in metrics["runs"].values())


def test_failure_of_the_agent_without_codegraph_is_counted_for_it(bench):
    bench.plan("ok", "api_error")  # второй вызов -- B; id второго вопроса с дефисом
    assert bench.run("--runs", "1") == 0
    assert bench.metrics()["invalid"] == {"A": 0, "B": 1}


@pytest.mark.parametrize(("step", "status"), [("slow", "timeout"), ("model_error", "failed")])
def test_failure_of_the_model_stays_in_the_results_as_no_answer(bench, step, status):
    bench.plan(step)
    assert bench.run("--runs", "1", "--timeout", "1") == 0
    metrics = bench.metrics()
    assert metrics["invalid"] == {"A": 0, "B": 0}
    assert [r["status"] for r in metrics["runs"].values()].count(status) == 1
    assert "(нет ответа" in (bench.out / "blind" / "blind.md").read_text()


def test_slow_query_of_a_working_database_stays_in_the_results(bench):
    """Граф не справился с запросом -- это недостаток графа, а не сбой окружения."""
    bench.plan("db_slow")
    assert bench.run("--runs", "1") == 0
    metrics = bench.metrics()
    assert metrics["invalid"] == {"A": 0, "B": 0}
    assert metrics["runs"]["q1-A-1"]["codegraph_errors"] == 1


def test_words_about_the_database_in_a_file_are_not_a_failure(bench):
    bench.plan("ok", "db_down")  # второй вызов -- B: те же слова пришли из Grep
    assert bench.run("--runs", "1") == 0
    assert bench.metrics()["invalid"] == {"A": 0, "B": 0}


def _session(tool_result: str) -> list[dict]:
    return [
        {"type": "system", "subtype": "init", "tools": [*ca.TOOLS, "mcp__codegraph__who_calls"],
         "mcp_servers": [{"name": "codegraph", "status": "connected"}]},
        {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": "t", "name": "mcp__codegraph__who_calls", "input": {}}]}},
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "t", "content": tool_result}]}},
        {"type": "result", "is_error": False, "terminal_reason": "completed", "result": "ответ"},
    ]


@pytest.mark.parametrize("error", [
    StoreUnavailable("Connection refused"),
    LocalStartFailed("FalkorDB from falkordblite exited with code 1, see redis.log"),
])
def test_every_way_codegraph_reports_a_missing_database_is_recognised(error):
    text = json.dumps({"error": store_error_text(error, START_HINT)})
    assert ca.environment_failure(_session(text), "A", False) == "codegraph не достучался до базы"


def test_interrupted_session_is_counted(bench):
    bench.plan("ok", "api_error", "api_error")
    assert bench.run("--runs", "1") == 1
    bench.private("raw/q1-B-1.part").write_text("оборвано на полуслове")  # как после Ctrl-C
    assert bench.run("--runs", "1") == 0
    assert bench.metrics()["invalid"] == {"A": 0, "B": 3}
    failures = json.loads(bench.private("invalid.json").read_text())
    assert [f["why"] for f in failures][2] == "сессия прервана"


def test_sessions_do_not_update_claude_under_the_run(bench, monkeypatch):
    monkeypatch.delenv("DISABLE_AUTOUPDATER", raising=False)
    assert bench.run("--runs", "1") == 0
    assert (bench.tmp / "autoupdate.txt").read_text() == "1"


def test_answer_is_kept_when_claude_does_not_exit_after_it(bench):
    bench.plan("hang")
    started = time.monotonic()
    assert bench.run("--runs", "1", "--timeout", "20") == 0
    assert time.monotonic() - started < 10  # не ждём полный таймаут
    assert all(r["status"] == "ok" for r in bench.metrics()["runs"].values())


def test_health_of_the_agent_with_codegraph_is_printed_after_the_run(bench, capsys):
    assert bench.run("--runs", "1") == 0
    out = capsys.readouterr().out
    assert (
        "codegraph вызван в 2 из 2 прогонов A (chain: 1 из 1, trap: 1 из 1): "
        "вызовов 2, из них с ошибкой 2"
    ) in out


# -- оценка вслепую --


def test_scorer_folder_does_not_say_whose_answer_it_is(bench):
    assert bench.run("--runs", "2") == 0
    key = bench.key()
    assert sorted(key) == sorted(f"{q}#{i}" for q in ("q1", "q-2") for i in (1, 2, 3, 4))
    assert sorted(p.name for p in (bench.out / "blind").iterdir()) == ["blind.md", "scores.yaml"]
    blind = (bench.out / "blind" / "blind.md").read_text()
    for label, run in key.items():
        assert label in blind
        assert run not in blind
    scores = yaml.safe_load((bench.out / "blind" / "scores.yaml").read_text())
    assert scores.keys() == key.keys()
    assert "и ещё строка" in blind  # U+2028 в ответе не обрывает разбор журнала


def test_labels_are_shuffled(bench):
    assert bench.run("--runs", "3") == 0
    names = list(bench.key().values())
    assert names != sorted(names)  # случайно совпасть: 1 к 720 * 720


def test_rebuilding_the_blind_file_keeps_labels_and_scores(bench):
    assert bench.run("--runs", "1") == 0
    key = bench.key()
    bench.score()
    scores = (bench.out / "blind" / "scores.yaml").read_text()
    assert bench.run("--runs", "1") == 0
    assert bench.key() == key
    assert (bench.out / "blind" / "scores.yaml").read_text() == scores


# -- после прогона результат нельзя поправить незаметно --


def _delete_an_answer(b: Bench) -> None:
    b.private("raw/q1-A-1.jsonl").unlink()


def _edit_an_answer(b: Bench) -> None:
    path = b.private("raw/q1-A-1.jsonl")
    path.write_text(path.read_text().replace("ответ сервера", "ответ получше"))


def _edit_frozen_questions(b: Bench) -> None:
    path = b.private("questions.yaml")
    path.write_text(path.read_text().replace("A находит больше", "B находит больше"))


def _delete_conditions(b: Bench) -> None:
    b.private("conditions.json").unlink()


def _delete_an_answer_and_its_record(b: Bench) -> None:
    _delete_an_answer(b)
    progress = json.loads(b.private("progress.json").read_text())
    del progress["q1-A-1"]
    b.private("progress.json").write_text(json.dumps(progress))


def _swap_labels(b: Bench) -> None:
    key = b.key()
    labels = [label for label in key if label.startswith("q1#")]
    key[labels[0]], key[labels[1]] = key[labels[1]], key[labels[0]]
    b.private("key.json").write_text(json.dumps(key))


@pytest.mark.parametrize("tamper", [
    _delete_an_answer, _edit_an_answer, _delete_an_answer_and_its_record,
    _edit_frozen_questions, _delete_conditions, _swap_labels,
])
def test_report_refuses_results_changed_after_the_run(bench, tamper):
    assert bench.run("--runs", "1") == 0
    bench.score()
    tamper(bench)
    assert bench.report() == 1
    assert not (bench.out / "summary.md").exists()


@pytest.mark.parametrize("tamper", [_delete_an_answer, _edit_an_answer, _delete_conditions])
def test_run_does_not_replay_a_removed_answer(bench, tamper):
    assert bench.run("--runs", "1") == 0
    calls = len(bench.calls())
    tamper(bench)
    assert bench.run("--runs", "1") == 1
    assert len(bench.calls()) == calls


def test_coordinated_edit_is_visible_in_the_fingerprint(bench, capsys):
    """Согласованную правку меток и оценок `report` принимает: все хэши лежат рядом. Её выдаёт
    отпечаток прогона, записанный до оценки."""
    assert bench.run("--runs", "1") == 0
    before = re.search(r"отпечаток прогона: (\w+)", capsys.readouterr().out).group(1)
    bench.score()
    assert bench.report() == 0
    assert f"Отпечаток прогона: {before}" in (bench.out / "summary.md").read_text()

    key = bench.key()
    first, second = (label for label in key if label.startswith("q1#"))
    key[first], key[second] = key[second], key[first]
    bench.private("key.json").write_text(json.dumps(key))
    path = bench.out / "blind" / "scores.yaml"
    scores = yaml.safe_load(path.read_text())
    scores[first]["answer"], scores[second]["answer"] = (
        scores[second]["answer"], scores[first]["answer"])
    path.write_text(yaml.safe_dump(scores))
    assert bench.report() == 0
    assert f"Отпечаток прогона: {before}" not in (bench.out / "summary.md").read_text()


def test_hiding_discarded_sessions_changes_the_fingerprint(bench, capsys):
    bench.plan("api_error")
    assert bench.run("--runs", "1") == 0
    before = re.search(r"отпечаток прогона: (\w+)", capsys.readouterr().out).group(1)
    bench.private("invalid.json").write_text("[]")
    bench.score()
    assert bench.report() == 0
    summary = (bench.out / "summary.md").read_text()
    assert "Отпечаток прогона:" in summary and before not in summary


def test_damaged_journal_is_an_ordinary_refusal(bench, capsys):
    assert bench.run("--runs", "1") == 0
    bench.private("progress.json").write_text("{")
    assert bench.run("--runs", "1") == 1
    assert "остановлено" in capsys.readouterr().out


def test_deleting_the_key_after_scoring_does_not_reshuffle(bench):
    assert bench.run("--runs", "1") == 0
    bench.score()
    bench.private("key.json").unlink()
    assert bench.run("--runs", "1") == 1
    assert not bench.private("key.json").exists()


def test_report_needs_every_planned_run(bench):
    bench.plan("ok", "ok", "api_error", "api_error")
    assert bench.run("--runs", "1") == 1
    assert bench.report() == 1


@pytest.mark.parametrize("bad", [
    {"found": None, "hedged": None, "extra": None, "invented": None},
    {"found": [3], "hedged": [], "extra": 0, "invented": 0},
    {"found": [1, 1], "hedged": [], "extra": 0, "invented": 0},
    {"found": [1], "hedged": [1], "extra": 0, "invented": 0},
    {"found": [1], "hedged": [], "extra": 0, "invented": -1},
    {"found": [1], "hedged": [], "extra": 0, "invented": 0, "answer": "00000000"},
])
def test_report_refuses_unfinished_or_impossible_scores(bench, bad):
    assert bench.run("--runs", "1") == 0
    bench.score({"q1-A": bad})
    assert bench.report() == 1
    assert not (bench.out / "summary.md").exists()


@pytest.mark.parametrize("broken", ["q1#1: [", "- просто список\n"])
def test_broken_score_sheet_is_an_ordinary_refusal(bench, capsys, broken):
    assert bench.run("--runs", "1") == 0
    (bench.out / "blind" / "scores.yaml").write_text(broken)
    assert bench.report() == 1
    assert "остановлено" in capsys.readouterr().out


def test_answer_mark_survives_losing_its_quotes(bench):
    """Оценщик может пересохранить YAML без кавычек: метка не должна стать числом."""
    assert bench.run("--runs", "1") == 0
    path = bench.out / "blind" / "scores.yaml"
    path.write_text(path.read_text().replace("'", ""))
    bench.score()
    assert bench.report() == 0


def test_report_refuses_when_an_answer_is_not_scored(bench):
    assert bench.run("--runs", "1") == 0
    bench.score()
    path = bench.out / "blind" / "scores.yaml"
    scores = yaml.safe_load(path.read_text())
    scores.pop("q-2#1")
    path.write_text(yaml.safe_dump(scores))
    assert bench.report() == 1


# -- итог --


def test_report_counts_each_agent(bench):
    bench.plan("ok", "ok", "ok", "slow")  # q-2-A-1 не уложился во время
    assert bench.run("--runs", "2", "--timeout", "1") == 0
    bench.score({
        "q1-A": {"found": [1, 2], "hedged": [], "extra": 1, "invented": 0},
        "q1-B": {"found": [2], "hedged": [1], "extra": 0, "invented": 3},
        "q-2-A": {"found": [], "hedged": [], "extra": 0, "invented": 1},
        "q-2-B": {"found": [1], "hedged": [], "extra": 0, "invented": 0},
    })
    assert bench.report() == 0
    summary = (bench.out / "summary.md").read_text()
    assert "| chain | 4/4 (100%) | 2/4 (50%) | 0 | 6 | 2 | 0 |" in summary
    assert "| trap | 0/2 (0%) | 2/2 (100%) | 2 | 0 | 0 | 0 |" in summary
    assert "только как предположение (в «нашёл» не входят): A 0, B 2" in summary
    assert "| q1 | chain | 2 | 2, 2 | 1, 1 | A |" in summary
    assert "| q-2 | trap | 1 | 0, 0 | 1, 1 | B |" in summary
    assert "| прогонов с ответом | 3 из 4 | 4 из 4 |" in summary
    assert "| время, с | 2 | 2 |" in summary
    assert "| токенов, включая кэш | 100 | 100 |" in summary
    assert "codegraph вызван в 4 из 4 прогонов A (chain: 2 из 2, trap: 2 из 2)" in summary
    assert "вызовов 4, из них с ошибкой 4" in summary
    assert "не уложились во время: A 1, B 0" in summary
    assert "модель m-1-resolved; claude 9.9 (fake); прогонов на вопрос: 2" in summary
    assert "граф 5 узлов и 7 рёбер" in summary
    assert "A находит больше" in summary  # критерий рядом с числами
    for private in ("Что после X?", "alpha", str(bench.tmp)):  # можно вынести с машины
        assert private not in summary


def _a_runs(calls_by_question: dict[str, list[int]]) -> dict[str, dict]:
    return {
        f"{question}-A-{i}": {
            "question": question, "arm": "A", "codegraph_calls": calls, "codegraph_errors": 0,
            "status": "ok", "denied": 0, "answer": "по графу видно",
        }
        for question, each in calls_by_question.items() for i, calls in enumerate(each)
    }


def test_report_warns_when_the_agent_did_not_use_codegraph_on_chain_questions():
    runs = _a_runs({"c": [0, 0, 3], "s": [1]})
    lines = "\n".join(ca._health(runs, {"A": 0, "B": 0}, {"c": "chain", "s": "search"}))
    assert "codegraph вызван в 2 из 4 прогонов A (chain: 1 из 3, search: 1 из 1)" in lines
    assert "ВНИМАНИЕ" in lines
    assert "выдающими агента (инструменты codegraph, «граф», confidence): A 4, B 0" in lines


def test_graph_that_only_fails_is_not_counted_as_the_agents_choice():
    """Агент граф вызывал, граф не ответил: это не «агент не пользуется графом»."""
    runs = _a_runs({"c": [2, 1]})
    for run in runs.values():
        run["codegraph_errors"] = run["codegraph_calls"]
    lines = "\n".join(ca._health(runs, {"A": 0, "B": 0}, {"c": "chain"}))
    assert "в 2 из 2 прогонов A (chain: 2 из 2): вызовов 3, из них с ошибкой 3" in lines
    assert "в 2 прогонах A граф вызывали, но он отвечал только ошибкой" in lines


def test_grep_on_simple_questions_is_not_a_warning():
    """Обычный поиск агент вправе делать без графа: исход определяют вопросы chain."""
    runs = _a_runs({"c": [2, 1], "s": [0, 0], "t": [0, 0]})
    kinds = {"c": "chain", "s": "search", "t": "trap"}
    lines = "\n".join(ca._health(runs, {"A": 0, "B": 0}, kinds))
    assert "в 2 из 6 прогонов A (chain: 2 из 2, search: 0 из 2, trap: 0 из 2)" in lines
    assert "ВНИМАНИЕ" not in lines


@pytest.mark.parametrize("answer", [
    "вызвал find_paths", "через expand_neighbors", "chan:kafka_topic:x", "confidence 0.8",
    "NEXT_SEGMENT", "по графу", "MCP-сервер", "в графе нет",
    "ребро PRODUCES", "CALLS_HTTP от клиента", "узел sym:billing:app.pay", "proc:refund",
    "INVOKES_ACTIVITY к активности", "связь DEPENDS_ON",
])
def test_words_that_reveal_the_agent_are_counted(answer):
    assert ca.REVEALING.search(answer)


@pytest.mark.parametrize("answer", [
    "см. параграф 3 и график платежей", "поле face_match_confidence в модели", "tmcp_client.py",
    "the worker consumes it and handles the reply", "класс Produces", "asym: x",
    "it depends_on the queue", "invokes_activity()",
])
def test_ordinary_words_do_not_count_as_revealing(answer):
    assert not ca.REVEALING.search(answer)


# -- граф в базе тот же, что построил index --


class _Store:
    exists, nodes, edges, down = True, {"Function": 3, "Module": 2}, {"CALLS": 7}, False
    limit = 1000

    def __init__(self, cfg, graph_name, timeout) -> None:
        if self.down:
            raise StoreUnavailable("refused")

    def graph_exists(self) -> bool:
        return self.exists

    def stats(self) -> dict:
        return {"nodes": self.nodes, "edges": self.edges}

    def read_timeout_ms(self) -> int:
        return self.limit


def _store(**fields) -> type:
    return type("Store", (_Store,), fields)


@pytest.fixture
def indexed(bench) -> tuple[Path, object]:
    report = bench.tmp / ".codegraph" / "report.json"
    report.parent.mkdir()
    report.write_text(json.dumps({"load": {"nodes_written": 5, "edges_written": 7}}))
    return bench.workspace, load_workspace(bench.workspace)


def test_graph_that_matches_the_last_index_is_accepted(indexed):
    state = _spec_graph_state(*indexed, _Store)
    assert (state["узлов"], state["рёбер"], state["лимит запроса, мс"]) == (5, 7, 1000)


@pytest.mark.parametrize(("store", "message"), [
    (_store(exists=False), "нет графа"),
    (_store(nodes={"Function": 1}), "не тот"),
    (_store(edges={}), "не тот"),
    (_store(down=True), "недоступна"),
    # без своего лимита базы медленный запрос неотличим от упавшей базы: сессию бы переиграли
    (_store(limit=0), "не обрывает"),
    (_store(limit=10_000), "не обрывает"),
])
def test_empty_stale_or_unreachable_graph_is_refused(indexed, store, message):
    with pytest.raises(ca.Stop, match=message):
        _spec_graph_state(*indexed, store)


def test_graph_check_needs_the_index_report(bench):
    with pytest.raises(ca.Stop, match="codegraph index"):
        _spec_graph_state(bench.workspace, load_workspace(bench.workspace), _Store)


# bench подменяет ca.graph_state, а здесь проверяется настоящая
_spec_graph_state = ca.graph_state


def test_example_questions_file_is_valid():
    path = ROOT / "docs/superpowers/pilot/agent-comparison-questions.example.yaml"
    assert [q["kind"] for q in ca.load_questions(path)["questions"]] == ["chain", "trap"]

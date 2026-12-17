"""scripts/compare_agents.py на подставном `claude`: честность сравнения и подсчёт."""

from __future__ import annotations

import importlib.util
import json
import stat
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("compare_agents", ROOT / "scripts/compare_agents.py")
ca = importlib.util.module_from_spec(_spec)
sys.modules["compare_agents"] = ca
_spec.loader.exec_module(ca)

# Пишет свои аргументы в calls.jsonl и отвечает как `claude -p --output-format stream-json`.
# Поведение на очередной вызов -- строка из plan.txt: ok | sleep | api_error | no_mcp.
FAKE_CLAUDE = """#!{python}
import json, pathlib, sys, time
here = pathlib.Path({here!r})
args = sys.argv[1:]
with open(here / "calls.jsonl", "a") as f:
    f.write(json.dumps(args) + "\\n")
plan = (here / "plan.txt").read_text().split()
step = plan.pop(0) if plan else "ok"
(here / "plan.txt").write_text(" ".join(plan))
mcp = json.loads(pathlib.Path(args[args.index("--mcp-config") + 1]).read_text())["mcpServers"]
status = "failed" if step == "no_mcp" else "connected"
def emit(e): print(json.dumps(e), flush=True)
emit({{"type": "system", "subtype": "init", "model": "m-1", "claude_code_version": "9.9",
      "mcp_servers": [{{"name": n, "status": status}} for n in mcp]}})
if step == "sleep":
    time.sleep(30)
tool = "mcp__codegraph__trace_process" if mcp else "Grep"
emit({{"type": "assistant", "message": {{"content": [
    {{"type": "tool_use", "id": "t1", "name": tool, "input": {{}}}}]}}}})
emit({{"type": "user", "message": {{"content": [
    {{"type": "tool_result", "tool_use_id": "t1", "content": "{{\\"error\\": \\"x\\"}}"}}]}}}})
emit({{"type": "result", "subtype": "success", "is_error": step == "api_error",
      "result": "ответ " + ("сервера" if mcp else "без сервера"), "duration_ms": 2000,
      "total_cost_usd": 0.5, "permission_denials": [],
      "usage": {{"input_tokens": 10, "cache_creation_input_tokens": 20,
                "cache_read_input_tokens": 30, "output_tokens": 40}}}})
"""


class Bench:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.claude = tmp / "claude"
        self.claude.write_text(FAKE_CLAUDE.format(python=sys.executable, here=str(tmp)))
        self.claude.chmod(self.claude.stat().st_mode | stat.S_IXUSR)
        self.plan()
        for name in ("alpha", "beta"):
            (tmp / name).mkdir()
        self.workspace = tmp / "ws.yaml"
        self.workspace.write_text(yaml.safe_dump({
            "version": 1, "graph_name": "g",
            "services": [{"name": n, "path": f"./{n}"} for n in ("alpha", "beta")],
        }))
        self.questions = tmp / "questions.yaml"
        self.out = tmp / "out"
        self.write_questions()

    def plan(self, *steps: str) -> None:
        (self.tmp / "plan.txt").write_text(" ".join(steps))

    def write_questions(self, **override) -> None:
        data = {
            "criterion": "A находит больше",
            "questions": [
                {"id": "q1", "kind": "chain", "ask": "Что после X?", "expect": ["раз", "два"]},
                {"id": "q2", "kind": "trap", "ask": "Кто читает Y?", "expect": ["никто"]},
            ],
        }
        self.questions.write_text(yaml.safe_dump({**data, **override}, allow_unicode=True))

    def run(self, *extra: str) -> int:
        return ca.main([
            "run", str(self.questions), "--workspace", str(self.workspace),
            "--out", str(self.out), "--model", "m-1", "--claude", str(self.claude), *extra,
        ])

    def calls(self) -> list[list[str]]:
        path = self.tmp / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def key(self) -> dict[str, str]:
        return json.loads((self.out / "key.json").read_text())

    def score(self, by_arm: dict[str, dict]) -> None:
        """Оценка одинакова для всех ответов одного агента на вопрос: {"q1-A": {...}}."""
        scores = {
            label: by_arm[f"{label.split('#')[0]}-{run.split('-')[-2]}"]
            for label, run in self.key().items()
        }
        (self.out / "scores.yaml").write_text(yaml.safe_dump(scores))


@pytest.fixture
def bench(tmp_path: Path) -> Bench:
    return Bench(tmp_path)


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


@pytest.mark.parametrize("bad", [
    {"criterion": "  "},
    {"questions": []},
    {"questions": [{"id": "q1", "kind": "chain", "ask": "?", "expect": []}]},
    {"questions": [{"id": "q1", "kind": "other", "ask": "?", "expect": ["x"]}]},
    {"questions": [{"id": "q1", "kind": "chain", "ask": "?", "expect": ["x"]}] * 2},
])
def test_nothing_runs_until_criterion_and_references_are_written(bench, bad):
    bench.write_questions(**bad)
    assert bench.run() == 1
    assert bench.calls() == []


def test_questions_inside_a_checkout_are_refused(bench):
    bench.questions = bench.tmp / "alpha" / "questions.yaml"
    bench.write_questions()
    assert bench.run() == 1
    assert bench.calls() == []


def test_questions_cannot_change_after_the_first_run(bench, capsys):
    assert bench.run("--runs", "1") == 0
    bench.write_questions(criterion="B находит больше")
    assert bench.run("--runs", "1") == 1
    assert "изменён" in capsys.readouterr().out


def test_second_start_continues_instead_of_repeating(bench):
    bench.plan("ok", "api_error", "api_error")
    assert bench.run("--runs", "1") == 1  # два сбоя подряд -- остановка
    assert len(bench.calls()) == 3
    assert bench.run("--runs", "1") == 0
    assert len(bench.calls()) == 6  # из четырёх прогонов один уже был


@pytest.mark.parametrize("failure", ["api_error", "no_mcp"])
def test_environment_failure_is_repeated_and_counted(bench, failure):
    bench.plan(failure)  # первым всегда идёт A на первый вопрос
    assert bench.run("--runs", "1") == 0
    metrics = json.loads((bench.out / "metrics.json").read_text())
    assert len(metrics["runs"]) == 4
    assert metrics["invalid"] == {"A": 1, "B": 0}


def test_timeout_stays_in_the_results_as_no_answer(bench):
    bench.plan("sleep")
    assert bench.run("--runs", "1", "--timeout", "1") == 0
    runs = json.loads((bench.out / "metrics.json").read_text())["runs"]
    assert sum(r["timeout"] for r in runs.values()) == 1
    assert "нет ответа" in (bench.out / "blind.md").read_text()


def test_blind_file_does_not_say_whose_answer_it_is(bench):
    assert bench.run("--runs", "2") == 0
    key = bench.key()
    assert sorted(key) == [f"{q}#{i}" for q in ("q1", "q2") for i in (1, 2, 3, 4)]
    blind = (bench.out / "blind.md").read_text()
    for label, run in key.items():
        assert label in blind
        assert run not in blind
    assert yaml.safe_load((bench.out / "scores.yaml").read_text()).keys() == key.keys()


def test_labels_are_shuffled(bench):
    assert bench.run("--runs", "3") == 0
    names = list(bench.key().values())
    assert names != sorted(names)  # случайно совпасть: 1 к 720 * 720


def test_rebuilding_the_blind_file_keeps_labels_and_scores(bench):
    assert bench.run("--runs", "1") == 0
    key = bench.key()
    bench.score({q: {"found": [1], "extra": 0, "invented": 0}
                 for q in ("q1-A", "q1-B", "q2-A", "q2-B")})
    scores = (bench.out / "scores.yaml").read_text()
    assert bench.run("--runs", "1") == 0
    assert bench.key() == key
    assert (bench.out / "scores.yaml").read_text() == scores


@pytest.mark.parametrize("bad", [
    {"found": None, "extra": None, "invented": None},
    {"found": [3], "extra": 0, "invented": 0},
    {"found": [1, 1], "extra": 0, "invented": 0},
    {"found": [1], "extra": 0, "invented": -1},
])
def test_report_refuses_unfinished_or_impossible_scores(bench, bad):
    assert bench.run("--runs", "1") == 0
    good = {"found": [1], "extra": 0, "invented": 0}
    bench.score({"q1-A": bad, "q1-B": good, "q2-A": good, "q2-B": good})
    assert ca.main(["report", str(bench.out)]) == 1
    assert not (bench.out / "summary.md").exists()


def test_report_refuses_when_an_answer_is_not_scored(bench):
    assert bench.run("--runs", "1") == 0
    good = {"found": [1], "extra": 0, "invented": 0}
    bench.score({q: good for q in ("q1-A", "q1-B", "q2-A", "q2-B")})
    path = bench.out / "scores.yaml"
    scores = yaml.safe_load(path.read_text())
    scores.pop("q2#1")
    path.write_text(yaml.safe_dump(scores))
    assert ca.main(["report", str(bench.out)]) == 1


def test_report_counts_each_agent(bench):
    assert bench.run("--runs", "2") == 0
    bench.score({
        "q1-A": {"found": [1, 2], "extra": 1, "invented": 0},
        "q1-B": {"found": [2], "extra": 0, "invented": 3},
        "q2-A": {"found": [], "extra": 0, "invented": 1},
        "q2-B": {"found": [1], "extra": 0, "invented": 0},
    })
    assert ca.main(["report", str(bench.out)]) == 0
    summary = (bench.out / "summary.md").read_text()
    assert "| chain | 4/4 (100%) | 2/4 (50%) | 0 | 6 | 2 | 0 |" in summary
    assert "| trap | 0/2 (0%) | 2/2 (100%) | 2 | 0 | 0 | 0 |" in summary
    assert "| q1 | chain | 2 | 2, 2 | 1, 1 | A |" in summary
    assert "| q2 | trap | 1 | 0, 0 | 1, 1 | B |" in summary
    assert "A находит больше" in summary  # критерий рядом с числами
    assert "Что после X?" not in summary and "alpha" not in summary  # можно вынести с машины
    assert "codegraph вызван в 4 из 4" in summary
    assert "ошибок codegraph: 4" in summary


def test_example_questions_file_is_valid():
    path = ROOT / "docs/superpowers/pilot/agent-comparison-questions.example.yaml"
    assert [q["kind"] for q in ca.load_questions(path)["questions"]] == ["chain", "trap"]

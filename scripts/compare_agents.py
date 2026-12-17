"""Сравнение двух одинаковых агентов: A -- с MCP-сервером codegraph, B -- без него.

    uv run python scripts/compare_agents.py run вопросы.yaml --workspace ws.yaml --out DIR --model M
    # оценить ответы из DIR/blind.md в DIR/scores.yaml, не открывая key.json и raw/
    uv run python scripts/compare_agents.py report DIR

Порядок и правила -- docs/superpowers/pilot/WORK-MACHINE-AGENT-COMPARISON-BRIEF.md.
Скрипт не решает, кто выиграл: печатает числа рядом с критерием, записанным до прогона."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import random
import re
import signal
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from statistics import median

import yaml

from codegraph.config.loader import ConfigError, load_workspace

KINDS = {"chain": 6, "search": 2, "trap": 2}  # вид вопроса -> сколько нужно по плану M13
TOOLS = "Bash,Read,Grep,Glob"
ATTEMPTS = 2  # сбой окружения повторяем один раз
NO_ANSWER = "(нет ответа: вышло время)"
# по этим словам оценщик догадается, чей ответ
REVEALING = re.compile(r"codegraph|mcp__|trace_process|who_calls|search_code|find_entrypoint", re.I)
PROMPT = """Ответь на вопрос о коде сервисов. Исходники:
{checkouts}

Вопрос: {ask}

В конце перечисли найденное списком: один факт на строку, с файлом и строкой.
Если чего-то не нашёл или не уверен, скажи об этом прямо.
Не упоминай, какими инструментами пользовался."""


class Stop(Exception):
    pass


# -- вопросы и условия прогона --


def load_questions(path: Path) -> dict:
    data = yaml.safe_load(path.read_text())
    if not isinstance(data, dict) or not str(data.get("criterion") or "").strip():
        raise Stop("в файле вопросов пуст `criterion`: критерий записывают до прогона")
    questions = data.get("questions") or []
    if not questions:
        raise Stop("в файле нет вопросов")
    for q in questions:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", str(q.get("id"))):
            raise Stop(f"id вопроса: латиница, цифры, - и _, а здесь {q.get('id')!r}")
        if q.get("kind") not in KINDS:
            raise Stop(f"{q['id']}: kind -- один из {', '.join(KINDS)}")
        if not q.get("ask") or not q.get("expect") or not all(q["expect"]):
            raise Stop(f"{q['id']}: нужны `ask` и непустой эталон `expect`")
    repeated = [i for i, n in Counter(q["id"] for q in questions).items() if n > 1]
    if repeated:
        raise Stop(f"id повторяются: {', '.join(repeated)}")
    return data


def conditions(args: argparse.Namespace, checkouts: dict[str, Path]) -> dict:
    """Всё, что обязано остаться прежним, пока идут прогоны."""
    return {
        "файл вопросов": _sha(args.questions),
        "модель": args.model,
        "число прогонов": args.runs,
        "таймаут": args.timeout,
        "граф": _sha(args.workspace.parent / ".codegraph" / "report.json"),
        "код сервисов": {name: _revision(path) for name, path in checkouts.items()},
    }


def _sha(path: Path) -> str | None:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None


def _revision(path: Path) -> str:
    def git(*cmd: str) -> str:
        done = subprocess.run(["git", "-C", str(path), *cmd], capture_output=True, text=True)
        return done.stdout.strip()

    changes = git("status", "--porcelain", "--", ".")
    return git("rev-parse", "HEAD") + (" + правки" if changes else "")


# -- прогон --


def run(args: argparse.Namespace) -> None:
    data = load_questions(args.questions)
    checkouts = {s.name: s.path.resolve() for s in load_workspace(args.workspace).services}
    for private in (args.questions, args.out):
        if any(private.is_relative_to(path) for path in checkouts.values()):
            raise Stop(f"{private} лежит внутри сервиса: агент прочитает эталоны")
    counts = Counter(q["kind"] for q in data["questions"])
    for kind, need in KINDS.items():
        if counts[kind] < need:
            print(f"внимание: вопросов вида {kind} {counts[kind]}, по плану не меньше {need}")

    raw = args.out / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    frozen = args.out / "conditions.json"
    now = conditions(args, checkouts)
    if not frozen.exists():
        frozen.write_text(json.dumps(now, ensure_ascii=False, indent=1))
        (args.out / "questions.yaml").write_bytes(args.questions.read_bytes())
    changed = [k for k, v in json.loads(frozen.read_text()).items() if v != now[k]]
    if changed:
        raise Stop(f"после начала прогонов изменён: {', '.join(changed)}. Нужен новый --out")

    server = {
        "command": str(Path(sys.executable).with_name("codegraph")),
        "args": ["serve", str(args.workspace)],
    }
    for arm, servers in (("A", {"codegraph": server}), ("B", {})):
        (args.out / f"mcp-{arm}.json").write_text(json.dumps({"mcpServers": servers}))

    for n in range(1, args.runs + 1):
        for i, q in enumerate(data["questions"]):
            for arm in ("AB", "BA")[(i + n + 1) % 2]:  # по очереди: кто первый, может выиграть
                name = f"{q['id']}-{arm}-{n}"
                if not (raw / f"{name}.jsonl").exists():
                    print(name, flush=True)
                    _run_one(args, raw, name, arm, q["ask"], checkouts)

    runs = collect(args.out)
    invalid = {arm: len(list(raw.glob(f"*-{arm}-*.invalid*"))) for arm in "AB"}
    (args.out / "metrics.json").write_text(json.dumps(
        {"invalid": invalid, "runs": runs}, ensure_ascii=False, indent=1))
    _write_blind(args.out, data["questions"], runs)
    print(f"готово: оцените ответы из {args.out / 'blind.md'} в {args.out / 'scores.yaml'}")


def _run_one(
    args: argparse.Namespace, raw: Path, name: str, arm: str, ask: str, checkouts: dict[str, Path]
) -> None:
    prompt = PROMPT.format(
        checkouts="\n".join(f"- {n}: {p}" for n, p in checkouts.items()), ask=ask
    )
    command = [
        args.claude, "-p", prompt, "--model", args.model,
        "--output-format", "stream-json", "--verbose", "--no-session-persistence",
        "--mcp-config", str(args.out / f"mcp-{arm}.json"), "--strict-mcp-config",
        "--setting-sources", args.setting_sources, "--disable-slash-commands",
        "--tools", TOOLS, "--allowedTools", "Read,Grep,Glob,mcp__codegraph",
        "--permission-mode", "default", "--permission-prompts", "none",
        "--add-dir", *map(str, checkouts.values()),
    ]
    part = raw / f"{name}.part"
    for _ in range(ATTEMPTS):
        # пустой каталог: ни прошлых ответов, ни памяти проекта
        with tempfile.TemporaryDirectory(prefix="compare-") as cwd, part.open("w") as out:
            timed_out = _execute(command, cwd, out, args.timeout)
            if timed_out:
                out.write("\n" + json.dumps({"type": "runner_timeout", "seconds": args.timeout}))
        problem = None if timed_out else _environment_failure(_events(part), arm)
        if problem is None:
            part.rename(raw / f"{name}.jsonl")
            return
        print(f"  сбой окружения: {problem}")
        part.rename(raw / f"{name}.invalid{len(list(raw.glob(f'{name}.invalid*'))) + 1}")
    raise Stop(f"{name}: {ATTEMPTS} сбоя подряд. Устраните причину и запустите ту же команду снова")


def _execute(command: list[str], cwd: str, out, timeout: float) -> bool:
    process = subprocess.Popen(
        command, cwd=cwd, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
        start_new_session=True,  # чтобы вместе с агентом завершить и его MCP-сервер
    )
    try:
        process.wait(timeout)
        return False
    except subprocess.TimeoutExpired:
        return True
    finally:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def _events(path: Path) -> list[dict]:
    events = []
    for line in path.read_text().splitlines():
        with contextlib.suppress(json.JSONDecodeError):
            event = json.loads(line)
            if isinstance(event, dict):
                events.append(event)
    return events


def _environment_failure(events: list[dict], arm: str) -> str | None:
    init = next((e for e in events if e.get("subtype") == "init"), {})
    connected = [s["name"] for s in init.get("mcp_servers", []) if s["status"] == "connected"]
    result = next((e for e in events if e.get("type") == "result"), None)
    if result is None:
        return "claude завершился без ответа, журнал рядом"
    if result.get("is_error"):
        return str(result.get("result") or result.get("subtype"))
    if connected != (["codegraph"] if arm == "A" else []):
        return f"подключены MCP-серверы {connected}"
    return None


# -- журналы -> метрики --


def collect(out: Path) -> dict[str, dict]:
    runs = {}
    for path in sorted((out / "raw").glob("*.jsonl")):
        events = _events(path)
        blocks = [
            b for e in events if e.get("type") in ("assistant", "user")
            for b in e["message"]["content"] if isinstance(b, dict)
        ]
        tools = {b["id"]: b["name"] for b in blocks if b.get("type") == "tool_use"}
        errors = sum(
            bool(b.get("is_error")) or _text(b.get("content")).lstrip().startswith('{"error"')
            for b in blocks
            if b.get("type") == "tool_result"
            and tools.get(b["tool_use_id"], "").startswith("mcp__codegraph")
        )
        result = next((e for e in events if e.get("type") == "result"), {})
        timeout = next((e for e in events if e.get("type") == "runner_timeout"), None)
        usage = result.get("usage") or {}
        question, arm, _ = path.stem.rsplit("-", 2)
        runs[path.stem] = {
            "question": question, "arm": arm, "timeout": timeout is not None,
            "seconds": timeout["seconds"] if timeout else result["duration_ms"] / 1000,
            "tokens": sum(usage.get(k) or 0 for k in (
                "input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens",
                "output_tokens")) if usage else None,
            "cost": result.get("total_cost_usd"),
            "tools": dict(Counter(tools.values())),
            "codegraph_errors": errors,
            "denied": len(result.get("permission_denials") or []),
            "answer": NO_ANSWER if timeout else result["result"],
        }
    return runs


def _text(content) -> str:
    if isinstance(content, str):
        return content
    return "".join(b.get("text", "") for b in content or [] if isinstance(b, dict))


# -- оценка вслепую --


def _write_blind(out: Path, questions: list[dict], runs: dict[str, dict]) -> None:
    key_path, scores_path = out / "key.json", out / "scores.yaml"
    if not key_path.exists():
        key = {}
        for q in questions:
            names = [n for n, r in runs.items() if r["question"] == q["id"]]
            random.SystemRandom().shuffle(names)
            key.update({f"{q['id']}#{i}": n for i, n in enumerate(names, 1)})
        key_path.write_text(json.dumps(key, indent=1))
    key = json.loads(key_path.read_text())
    if not scores_path.exists():
        empty = {"found": None, "extra": None, "invented": None}
        scores_path.write_text(
            "# found -- номера найденных звеньев эталона, например [1, 3]; ничего -- []\n"
            "# extra -- сколько верных связей вне эталона (проверены по коду)\n"
            "# invented -- сколько утверждений о связях, которых в коде нет\n"
            + yaml.safe_dump({label: dict(empty) for label in key}, sort_keys=False))
    lines = ["# Ответы для оценки вслепую", "",
             "Чей ответ, неизвестно: не открывайте key.json и raw/."]
    for q in questions:
        lines += ["", f"## {q['id']} ({q['kind']}): {q['ask']}", "", "Эталон:", ""]
        lines += [f"{i}. {fact}" for i, fact in enumerate(q["expect"], 1)]
        for label, name in key.items():
            if runs[name]["question"] == q["id"]:
                lines += ["", f"### {label}", ""]
                lines += [f"> {line}" for line in runs[name]["answer"].splitlines()]
    (out / "blind.md").write_text("\n".join(lines) + "\n")


def _load_scores(out: Path, key: dict[str, str], expect: dict[str, int]) -> dict[str, dict]:
    scores = yaml.safe_load((out / "scores.yaml").read_text()) or {}
    if scores.keys() != key.keys():
        raise Stop(f"в scores.yaml не те метки: {sorted(scores.keys() ^ key.keys())}")
    for label, s in scores.items():
        found, total = s.get("found"), expect[label.split("#")[0]]
        if not isinstance(found, list) or len(set(found)) != len(found) or not all(
            type(i) is int and 1 <= i <= total for i in found
        ):
            raise Stop(f"{label}: found -- список разных номеров от 1 до {total}, а здесь {found}")
        for field in ("extra", "invented"):
            if type(s.get(field)) is not int or s[field] < 0:
                raise Stop(f"{label}: {field} -- целое число от 0, а здесь {s.get(field)}")
    return {key[label]: s for label, s in scores.items()}


# -- итог --


def report(args: argparse.Namespace) -> None:
    out = args.out
    data = load_questions(out / "questions.yaml")
    key = json.loads((out / "key.json").read_text())
    expect = {q["id"]: len(q["expect"]) for q in data["questions"]}
    scores = _load_scores(out, key, expect)
    runs = collect(out)
    invalid = json.loads((out / "metrics.json").read_text())["invalid"]

    def pick(arm: str, questions: list[str]) -> list[str]:
        return [n for n, r in runs.items() if r["arm"] == arm and r["question"] in questions]

    lines = [
        "# Сравнение: A -- с codegraph, B -- без него", "",
        "Критерий, записанный до прогона:", "",
        *(f"> {line}" for line in data["criterion"].strip().splitlines()), "",
        "| Вид | A нашёл | B нашёл | A выдумал | B выдумал | A вне эталона | B вне эталона |",
        "|---|---|---|---|---|---|---|",
    ]
    for kind in KINDS:
        ids = [q["id"] for q in data["questions"] if q["kind"] == kind]
        if ids:
            cells = []
            for arm in "AB":
                names = pick(arm, ids)
                got = sum(len(scores[n]["found"]) for n in names)
                total = sum(expect[runs[n]["question"]] for n in names)
                cells.append(f"{got}/{total} ({got / total:.0%})")
            cells += [str(sum(scores[n][field] for n in pick(arm, ids)))
                      for field in ("invented", "extra") for arm in "AB"]
            lines.append(f"| {kind} | " + " | ".join(cells) + " |")

    lines += ["", "Найдено звеньев в каждом прогоне (разброс внутри агента виден здесь):", "",
              "| Вопрос | Вид | В эталоне | A | B | Больше нашёл |", "|---|---|---|---|---|---|"]
    for q in data["questions"]:
        a, b = ([len(scores[n]["found"]) for n in pick(arm, [q["id"]])] for arm in "AB")
        winner = "A" if sum(a) > sum(b) else "B" if sum(b) > sum(a) else "поровну"
        lines.append(f"| {q['id']} | {q['kind']} | {expect[q['id']]} | {', '.join(map(str, a))} "
                     f"| {', '.join(map(str, b))} | {winner} |")

    lines += ["", "| Медиана на вопрос | A | B |", "|---|---|---|"]
    by_arm = {arm: pick(arm, list(expect)) for arm in "AB"}
    for title, value in (
        ("время, с", lambda r: r["seconds"]),
        ("вызовов инструментов", lambda r: sum(r["tools"].values())),
        ("токенов, включая кэш", lambda r: r["tokens"]),
        ("стоимость, $", lambda r: r["cost"]),
    ):
        cells = []
        for arm in "AB":
            values = [v for n in by_arm[arm] if (v := value(runs[n])) is not None]
            cells.append(f"{median(values):.4g}" if values else "нет данных")
        lines.append(f"| {title} | " + " | ".join(cells) + " |")

    used = [n for n in by_arm["A"] if any(t.startswith("mcp__codegraph") for t in runs[n]["tools"])]
    lines += [
        "", f"- codegraph вызван в {len(used)} из {len(by_arm['A'])} прогонов A, "
            f"ошибок codegraph: {sum(runs[n]['codegraph_errors'] for n in by_arm['A'])}",
        *(f"- {title}: A {a}, B {b}" for title, a, b in (
            ("вышло время", *(sum(runs[n]["timeout"] for n in by_arm[arm]) for arm in "AB")),
            ("запрещённых вызовов", *(sum(runs[n]["denied"] for n in by_arm[arm]) for arm in "AB")),
            ("повторено из-за сбоя окружения", invalid["A"], invalid["B"]),
            ("ответов, по которым виден агент",
             *(sum(bool(REVEALING.search(runs[n]["answer"])) for n in by_arm[arm])
               for arm in "AB")),
        )),
    ]
    text = "\n".join(lines) + "\n"
    (out / "summary.md").write_text(text)
    print(text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    r = commands.add_parser("run", help="прогнать вопросы; повторный запуск продолжает")
    r.add_argument("questions", type=Path)
    r.add_argument("--workspace", type=Path, required=True)
    r.add_argument("--out", type=Path, required=True)
    r.add_argument("--model", required=True)
    r.add_argument("--runs", type=int, default=2, help="прогонов на вопрос у каждого агента")
    r.add_argument("--timeout", type=float, default=900, help="секунд на один ответ")
    r.add_argument("--claude", default="claude")
    r.add_argument("--setting-sources", default="",
                   help="`user`, если вход в Claude настроен через ~/.claude/settings.json")
    s = commands.add_parser("report", help="посчитать итог по заполненному scores.yaml")
    s.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    for name in ("questions", "workspace", "out"):
        if hasattr(args, name):
            setattr(args, name, getattr(args, name).expanduser().resolve())
    try:
        {"run": run, "report": report}[args.command](args)
    except (Stop, ConfigError, OSError) as e:
        print(f"остановлено: {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

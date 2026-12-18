"""Сравнение двух одинаковых агентов: A -- с MCP-сервером codegraph, B -- без него.

    uv run python scripts/compare_agents.py run вопросы.yaml --workspace ws.yaml --out DIR --model M
    # оценить ответы из DIR/blind/blind.md в DIR/blind/scores.yaml, не заглядывая в DIR/private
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
import threading
import time
from collections import Counter
from pathlib import Path
from statistics import median

import yaml

from codegraph.config.loader import ConfigError, load_workspace
from codegraph.config.models import WorkspaceConfig
from codegraph.mcp.server import STORE_TIMEOUT_S
from codegraph.stores.falkordb.connection import StoreError, StoreUnavailable
from codegraph.stores.falkordb.store import FalkorStore

KINDS = {"chain": 6, "search": 2, "trap": 2}  # вид вопроса -> сколько нужно по плану M13
TOOLS = ("Glob", "Grep", "Read")  # только чтение, и только внутри каталогов сервисов
ATTEMPTS = 2  # сбой окружения повторяем один раз
GRACE_S = 10.0  # сколько ждать выхода claude после готового ответа
NO_ANSWER = "(нет ответа: {why})"
# по этим словам оценщик может догадаться, чей ответ
REVEALING = re.compile(
    r"codegraph|\bmcp\b|trace_process|who_calls|search_code|find_entrypoint|find_paths"
    r"|expand_neighbors|list_processes|graph_stats|get_source|chan:|\bconfidence\b"
    r"|NEXT_SEGMENT|PART_OF_PROCESS|\bграф(?:а|у|е|ом|ы)?\b"
    r"|\bsym:|\bproc:"
    r"|(?-i:\b(?:PRODUCES|CONSUMES|HANDLES|CALLS_HTTP|INVOKES_ACTIVITY|DEPENDS_ON)\b)",
    re.I,
)
_RESULT_LINE = re.compile(rb'"type":\s*"result"')
# Так заканчивается сессия по вине модели: такой прогон остаётся в зачёте. Любая другая
# ошибка (сеть, вход, лимит подписки, перегрузка API) -- сбой окружения, прогон повторяется.
MODEL_CAUSED = {
    "max_turns", "prompt_too_long", "blocking_limit", "rapid_refill_breaker",
    "malformed_tool_use_exhausted",
}
_MODEL_CAUSED_TEXT = re.compile(r"prompt is too long|context (window|length)", re.I)
# Так codegraph сообщает, что базы нет. Ошибка запроса к работающей базе (таймаут, Cypher)
# этих слов не содержит: это недостаток графа, и прогон остаётся в зачёте. Верно, пока база
# сама обрывает долгий запрос раньше, чем codegraph перестаёт ждать ответа (STORE_TIMEOUT_S):
# иначе медленный запрос неотличим от упавшей базы. graph_state проверяет это до сессий.
DB_DOWN = ("-- start it", "from falkordblite")
PROMPT = """Ответь на вопрос о коде сервисов. Исходники:
{checkouts}
Читать и искать можно только внутри этих каталогов, в каждом отдельно: каталог над ними закрыт.

Вопрос: {ask}

В конце перечисли найденное списком: один факт на строку, с файлом и строкой.
Если чего-то не нашёл или не уверен, скажи об этом прямо.
Не пиши, как искал и чем пользовался: в ответе только факты о коде со ссылкой на файл и строку.
Слова «граф», «трассировка», «инструмент» в ответе не нужны."""


UPDATES = "обновления claude"


class Stop(Exception):
    pass


# -- вопросы и условия прогона --


def load_questions(path: Path) -> dict:
    try:
        data = yaml.safe_load(path.read_text())
    except yaml.YAMLError as e:
        raise Stop(f"{path.name}: это не YAML: {e}") from e
    criterion = data.get("criterion") if isinstance(data, dict) else None
    if not isinstance(criterion, str) or not criterion.strip():
        raise Stop("в файле вопросов пуст `criterion`: критерий записывают до прогона")
    questions = data.get("questions")
    if not isinstance(questions, list) or not questions:
        raise Stop("в файле нет вопросов")
    for q in questions:
        qid = q.get("id") if isinstance(q, dict) else None
        if not isinstance(qid, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", qid):
            raise Stop(
                f"id вопроса -- строка из латиницы, цифр, - и _ (число берите в кавычки), "
                f"а здесь {qid!r}"
            )
        if not isinstance(q.get("kind"), str) or q["kind"] not in KINDS:
            raise Stop(f"{qid}: kind -- один из {', '.join(KINDS)}")
        ask, expect = q.get("ask"), q.get("expect")
        if not isinstance(ask, str) or not ask.strip():
            raise Stop(f"{qid}: нужен текст вопроса `ask`")
        if (
            not isinstance(expect, list)
            or not expect
            or not all(isinstance(fact, str) and fact.strip() for fact in expect)
        ):
            raise Stop(f"{qid}: эталон `expect` -- список строк, по одному звену на строку")
    # без учёта регистра: на macOS файлы q1 и Q1 -- один файл
    repeated = [i for i, n in Counter(q["id"].lower() for q in questions).items() if n > 1]
    if repeated:
        raise Stop(f"id повторяются: {', '.join(repeated)}")
    return data


def graph_state(workspace: Path, cfg: WorkspaceConfig, store_cls=FalkorStore) -> dict:
    """Граф в базе -- тот самый, который построил последний `index`. Иначе агент A работает
    с пустым или старым графом, а в итоге это выглядит как «codegraph не помог»."""
    report = workspace.parent / ".codegraph" / "report.json"
    if not report.exists():
        raise Stop(f"нет {report}: сначала `codegraph index`")
    load = json.loads(report.read_text()).get("load") or {}
    want = {"узлов": load.get("nodes_written"), "рёбер": load.get("edges_written")}
    try:
        store = store_cls(cfg.storage.falkordb, cfg.graph_name, timeout=10.0)
        if not store.graph_exists():
            raise Stop(f"в базе нет графа {cfg.graph_name}: выполните `codegraph load`")
        stats = store.stats()
        limit = store.read_timeout_ms()
    except (StoreError, StoreUnavailable) as e:
        raise Stop(f"база codegraph недоступна: {e}") from e
    got = {"узлов": sum(stats["nodes"].values()), "рёбер": sum(stats["edges"].values())}
    if got != want:
        raise Stop(
            f"граф в базе ({got}) не тот, что построил последний index ({want}): выполните "
            "`codegraph index`. Расходится и после него -- ошибается сама проверка, "
            "пришлите оба числа"
        )
    if not 0 < limit < STORE_TIMEOUT_S * 1000:
        raise Stop(
            f"база не обрывает долгий запрос сама (её лимит {limit} мс, а codegraph ждёт ответа "
            f"{STORE_TIMEOUT_S:.0f} с): медленный запрос агента A выглядел бы как упавшая база, "
            "и сессию бы переиграли. Задайте базе TIMEOUT 1000 -- так в образе falkordb/falkordb "
            "и в своей базе codegraph"
        )
    return {**got, "report.json": _sha(report), "лимит запроса, мс": limit}


def conditions(args: argparse.Namespace, cfg: WorkspaceConfig, checkouts: dict[str, Path]) -> dict:
    """Всё, что обязано остаться прежним, пока идут прогоны."""
    version = subprocess.run([args.claude, "--version"], capture_output=True, text=True)
    settings = Path.home() / ".claude" / "settings.json"
    return {
        "файл вопросов": _sha(args.questions),
        "ws.yaml": _sha(args.workspace),
        "модель": args.model,
        "число прогонов": args.runs,
        "таймаут": args.timeout,
        "настройки claude": args.setting_sources,
        "настройки пользователя": (
            _sha(settings) if "user" in args.setting_sources and settings.exists() else None
        ),
        "версия claude": version.stdout.strip(),
        "версия codegraph": _revision(
            Path(__file__).resolve().parents[1], "src", "scripts", "pyproject.toml", "uv.lock"
        ),
        "граф": graph_state(args.workspace, cfg),
        "код сервисов": {name: _revision(path) for name, path in checkouts.items()},
    }


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _revision(path: Path, *only: str) -> str:
    """Коммит и отпечаток незакоммиченных правок: новая правка меняет результат."""
    scope = only or (".",)

    def git(*cmd: str) -> bytes:
        done = subprocess.run(["git", "-C", str(path), *cmd], capture_output=True)
        if done.returncode:
            raise Stop(f"{path}: не git-репозиторий, состояние кода нельзя зафиксировать")
        return done.stdout

    head = git("rev-parse", "HEAD").decode().strip()
    edits = git("status", "--porcelain", "--", *scope) + git("diff", "HEAD", "--", *scope)
    # новый файл не виден в diff: без его содержимого повторная правка прошла бы незаметно
    for new in git("ls-files", "--others", "--exclude-standard", "-z", "--", *scope).split(b"\0"):
        file = path / new.decode()
        if new and file.is_symlink():  # ссылка -- это её цель: каталог и битую ссылку не прочесть
            edits += os.readlink(file).encode()
        elif new and file.is_file():
            edits += hashlib.sha256(file.read_bytes()).digest()
    return head + (f" + правки {hashlib.sha256(edits).hexdigest()[:12]}" if edits.strip() else "")


def _changed_services(was: dict, now: dict, checkouts: dict[str, Path]) -> str:
    """Какой сервис изменился и что в нём сейчас не закоммичено. Только на экран: пути файлов
    в conditions.json и в итог не попадают."""
    lines = []
    for name, path in checkouts.items():
        if (was.get("код сервисов") or {}).get(name) == now["код сервисов"][name]:
            continue
        status = subprocess.run(
            ["git", "-C", str(path), "status", "--porcelain", "--", "."],
            capture_output=True, text=True,
        ).stdout.splitlines()
        dirty = ", ".join(line[3:] for line in status[:5]) + (" ..." if len(status) > 5 else "")
        lines.append(f"\n  {name}: {dirty or 'другой коммит'}")
    return "".join(lines)


def _check_nothing_leaks(
    args: argparse.Namespace, data: dict, checkouts: dict[str, Path]
) -> None:
    for private in (args.questions, args.out):
        if any(private.is_relative_to(path) for path in checkouts.values()):
            raise Stop(f"{private} лежит внутри сервиса: агент прочитает эталоны")
    names = {n.lower() for n in checkouts} | {p.name.lower() for p in checkouts.values()}
    public = [
        data["criterion"].lower(), (args.claude_updated or "").lower(),
        *(q["id"].lower() for q in data["questions"]),
    ]
    named = sorted(n for n in names if any(n in text for text in public))
    if named:
        raise Stop(
            f"в критерии, id вопроса или причине --claude-updated есть имя сервиса "
            f"({', '.join(named)}): они попадают в summary.md, который выносится с машины"
        )
    memory = Path.home() / ".claude" / "CLAUDE.md"
    if "user" in args.setting_sources and memory.exists():
        if "codegraph" in memory.read_text(errors="replace").lower():
            raise Stop(f"{memory} упоминает codegraph и попадёт обоим агентам: уберите на время")


def check(args: argparse.Namespace) -> None:
    """То же, что `run` проверяет перед первой сессией, но без вопросов и без сессий."""
    cfg = load_workspace(args.workspace)
    graph = graph_state(args.workspace, cfg)
    print(
        f"граф {cfg.graph_name}: {graph['узлов']} узлов, {graph['рёбер']} рёбер, "
        "как в отчёте index"
    )
    for service in cfg.services:
        print(f"{service.name}: {_revision(service.path.resolve())}")


# -- прогон --


def run(args: argparse.Namespace) -> None:
    data = load_questions(args.questions)
    if args.workspace.is_dir():
        raise Stop("--workspace -- путь к файлу ws.yaml, а не к каталогу")
    cfg = load_workspace(args.workspace)
    checkouts = {s.name: s.path.resolve() for s in cfg.services}
    _check_nothing_leaks(args, data, checkouts)
    counts = Counter(q["kind"] for q in data["questions"])
    for kind, need in KINDS.items():
        if counts[kind] < need:
            print(f"внимание: вопросов вида {kind} {counts[kind]}, по плану не меньше {need}")

    private = args.out / "private"
    raw, frozen = private / "raw", private / "conditions.json"
    if not frozen.exists() and raw.exists() and any(raw.iterdir()):
        raise Stop("ответы есть, а conditions.json нет: условия неизвестны. Нужен новый --out")
    now = conditions(args, cfg, checkouts)
    raw.mkdir(parents=True, exist_ok=True)
    if not frozen.exists():
        _write_json(frozen, now)
        (private / "questions.yaml").write_bytes(args.questions.read_bytes())
    was = json.loads(frozen.read_text())
    changed = [k for k in now if was.get(k) != now[k]]
    if changed == ["версия claude"] and args.claude_updated:
        # обновление claude между запусками не должно стоить всего прогона, но скрывать его нельзя
        was.setdefault(UPDATES, []).append(
            {"было": was["версия claude"], "стало": now["версия claude"],
             "причина": args.claude_updated}
        )
        was["версия claude"] = now["версия claude"]
        _write_json(frozen, was)
        changed = []
    if changed:
        hint = (
            " Если claude обновился сам, повторите с --claude-updated \"причина\"."
            if changed == ["версия claude"] else ""
        )
        raise Stop(
            f"после начала прогонов изменено: {', '.join(changed)}. Нужен новый --out.{hint}"
            + (_changed_services(was, now, checkouts) if "код сервисов" in changed else "")
        )
    progress = _verified_progress(private)

    server = {
        "command": str(Path(sys.executable).with_name("codegraph")),
        "args": ["serve", str(args.workspace)],
    }
    for arm, servers in (("A", {"codegraph": server}), ("B", {})):
        (private / f"mcp-{arm}.json").write_text(json.dumps({"mcpServers": servers}))

    for n in range(1, args.runs + 1):
        for i, q in enumerate(data["questions"]):
            for arm in ("AB", "BA")[(i + n + 1) % 2]:  # по очереди: кто первый, может выиграть
                name = f"{q['id']}-{arm}-{n}"
                if name not in progress:
                    print(name, flush=True)
                    part = _run_one(args, private, name, arm, q["ask"], checkouts)
                    progress[name] = _sha(part)
                    _write_json(private / "progress.json", progress)
                    part.rename(raw / f"{name}.jsonl")

    runs = collect(args.out)
    invalid = _invalid(private)
    _write_json(private / "metrics.json", {"invalid": invalid, "runs": runs})
    _write_blind(args.out, data["questions"], runs)
    print("\n".join(_health(runs, invalid, {q["id"]: q["kind"] for q in data["questions"]})))
    blind = args.out / "blind"
    print(
        f"отпечаток прогона: {_fingerprint(private)} -- запишите его сейчас, до оценки: "
        "тот же отпечаток должен стоять в summary.md"
    )
    print(f"готово: оцените ответы из {blind / 'blind.md'} в {blind / 'scores.yaml'}")


def _write_json(path: Path, data) -> None:
    """Целиком или никак: обрыв посреди записи не должен портить журнал."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1))
    os.replace(tmp, path)


def _fingerprint(private: Path) -> str:
    """Условия, ответы и метки одним числом. Эти файлы лежат рядом с оценками, и согласованную
    правку в них `report` не отличит от честного прогона. Отпечаток, записанный до оценки,
    отличит."""
    parts = "".join(_sha(private / f) for f in ("conditions.json", "progress.json", "key.json"))
    discarded = private / "invalid.json"  # его нет, пока все сессии в зачёте
    parts += _sha(discarded) if discarded.exists() else "-"
    return hashlib.sha256(parts.encode()).hexdigest()[:12]


def _verified_progress(private: Path) -> dict[str, str]:
    """Журнал готовых прогонов. Ответ нельзя убрать или подменить незаметно: иначе неудачный
    прогон можно «переиграть»."""
    raw, path = private / "raw", private / "progress.json"
    progress = json.loads(path.read_text()) if path.exists() else {}
    for name, sha in progress.items():  # прервали между записью в журнал и переименованием
        part, done = raw / f"{name}.part", raw / f"{name}.jsonl"
        if not done.exists() and part.exists() and _sha(part) == sha:
            part.rename(done)
    on_disk = {p.stem: _sha(p) for p in raw.glob("*.jsonl")}
    if on_disk != progress:
        raise Stop(
            "ответы в private/raw не совпадают с журналом прогонов: что-то удалено, добавлено "
            "или изменено. Нужен новый --out"
        )
    return progress


def _run_one(
    args: argparse.Namespace, private: Path, name: str, arm: str, ask: str,
    checkouts: dict[str, Path],
) -> Path:
    prompt = PROMPT.format(
        checkouts="\n".join(f"- {n}: {p}" for n, p in checkouts.items()), ask=ask
    )
    command = [
        args.claude, "-p", prompt, "--model", args.model,
        "--output-format", "stream-json", "--verbose", "--no-session-persistence",
        "--mcp-config", str(private / f"mcp-{arm}.json"), "--strict-mcp-config",
        "--setting-sources", args.setting_sources, "--disable-slash-commands",
        # Без правил для Read/Grep/Glob: тогда они работают только в каталогах сервисов,
        # а эталоны и чужие ответы агенту недоступны (проверено вживую).
        "--tools", ",".join(TOOLS), "--allowedTools", "mcp__codegraph",
        "--permission-mode", "default", "--permission-prompts", "none",
        "--add-dir", *map(str, checkouts.values()),
    ]
    raw = private / "raw"
    part = raw / f"{name}.part"
    if part.exists():  # прошлый запуск прервали посреди этой сессии
        _discard(private, part, name, arm, "сессия прервана")
    for _ in range(ATTEMPTS):
        # пустой каталог: ни прошлых ответов, ни памяти проекта
        with tempfile.TemporaryDirectory(prefix="compare-") as cwd:
            timed_out = _execute(command, cwd, part, args.timeout)
        if timed_out:
            with part.open("a") as out:
                out.write("\n" + json.dumps({"type": "runner_timeout", "seconds": args.timeout}))
        events = _events(part)
        problem = environment_failure(events, arm, timed_out)
        frozen = json.loads((private / "conditions.json").read_text())["версия claude"]
        used = next(
            (e.get("claude_code_version") for e in events if e.get("subtype") == "init"), None
        )
        # обновился не между запусками, а посреди этого
        if used and not re.search(rf"(?<![\w.]){re.escape(used)}(?![\w.])", frozen):
            _discard(private, part, name, arm, f"claude {used} вместо {frozen}")
            raise Stop(
                f"{name}: claude обновился во время прогона ({frozen} -> {used}). Запустите ту же "
                'команду с --claude-updated "причина"'
            )
        if problem is None:
            return part
        print(f"  сбой окружения: {problem}")
        _discard(private, part, name, arm, problem)
    raise Stop(f"{name}: {ATTEMPTS} сбоя подряд. Устраните причину и запустите ту же команду снова")


def _discard(private: Path, part: Path, name: str, arm: str, why: str) -> None:
    """Сессия не в зачёт, но в учёте: сколько их было у каждого агента, видно в итоге."""
    failures = _read_invalid(private)
    failures.append({"run": name, "arm": arm, "why": why})
    _write_json(private / "invalid.json", failures)
    part.rename(part.with_suffix(f".invalid{len(failures)}"))


def _execute(command: list[str], cwd: str, log: Path, timeout: float) -> bool:
    """Пишет вывод claude в log. True -- время вышло, а ответа нет."""
    answered = threading.Event()
    process = subprocess.Popen(
        command, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,  # чтобы вместе с агентом завершить и его MCP-сервер
        env={**os.environ, "DISABLE_AUTOUPDATER": "1"},  # версия claude заморожена
    )

    def copy() -> None:
        with log.open("wb") as out:
            for line in process.stdout:
                out.write(line)
                out.flush()
                if _RESULT_LINE.search(line):
                    answered.set()

    reader = threading.Thread(target=copy, daemon=True)
    reader.start()
    deadline = time.monotonic() + timeout
    try:
        while process.poll() is None and time.monotonic() < deadline:
            if answered.wait(0.1):
                # ответ готов; claude может не выйти сам, если его держит MCP-сервер
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(GRACE_S)
                break
        return process.poll() is None and not answered.is_set()
    finally:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        reader.join(5)


def _events(path: Path) -> list[dict]:
    events = []
    # только \n: в ответе бывают U+2028 и обрезанный таймаутом символ
    for line in path.read_text(errors="replace").split("\n"):
        with contextlib.suppress(json.JSONDecodeError):
            event = json.loads(line)
            if isinstance(event, dict):
                events.append(event)
    return events


def _blocks(events: list[dict], kind: str) -> list[dict]:
    return [
        b for e in events if e.get("type") in ("assistant", "user")
        for b in (e.get("message") or {}).get("content") or []
        if isinstance(b, dict) and b.get("type") == kind
    ]


def _text(content) -> str:
    if isinstance(content, str):
        return content
    return "".join(b.get("text", "") for b in content or [] if isinstance(b, dict))


def _result(events: list[dict]) -> dict | None:
    return next((e for e in events if e.get("type") == "result"), None)


def environment_failure(events: list[dict], arm: str, timed_out: bool) -> str | None:
    """Причина, по которой прогон не о модели, а об окружении; None -- прогон в зачёт.
    Всё, что зависит от модели (не уложилась во время, упёрлась в лимит шагов), остаётся."""
    init = next((e for e in events if e.get("subtype") == "init"), None)
    if init is None:
        return "claude не запустился, журнал рядом"
    servers = {s.get("name"): s.get("status") for s in init.get("mcp_servers") or []}
    if servers != ({"codegraph": "connected"} if arm == "A" else {}):
        return f"MCP-серверы при старте: {servers or 'нет'}"
    tools = init.get("tools") or []
    graph_tools = [t for t in tools if t.startswith("mcp__codegraph__")]
    others = sorted(t for t in tools if not t.startswith("mcp__codegraph__"))
    if others != sorted(TOOLS) or bool(graph_tools) != (arm == "A"):
        return f"набор инструментов не тот: {sorted(tools)}"
    names = {b["id"]: b["name"] for b in _blocks(events, "tool_use")}
    for block in _blocks(events, "tool_result"):  # до проверки времени: без базы A и не успеет
        if names.get(block.get("tool_use_id"), "").startswith("mcp__codegraph"):
            text = _text(block.get("content"))
            if "falkordb unreachable" in text and any(mark in text for mark in DB_DOWN):
                return "codegraph не достучался до базы"
    if not any(e.get("type") == "assistant" for e in events):
        return "модель не ответила ни разу: сеть, вход или лимит"
    result = _result(events)
    if result is None:
        return None if timed_out else "claude завершился без ответа, журнал рядом"
    if result.get("is_error"):
        reason, subtype = result.get("terminal_reason"), result.get("subtype")
        text = str(result.get("result") or subtype)
        by_model = (
            reason in MODEL_CAUSED or subtype == "error_max_turns"
            or _MODEL_CAUSED_TEXT.search(text)
        )
        if not by_model:
            return f"{reason or subtype}: {text}"
    return None


def _read_invalid(private: Path) -> list[dict]:
    path = private / "invalid.json"
    return json.loads(path.read_text()) if path.exists() else []


def _invalid(private: Path) -> dict[str, int]:
    by_arm = Counter(f["arm"] for f in _read_invalid(private))
    return {arm: by_arm[arm] for arm in "AB"}


# -- журналы -> метрики --


def collect(out: Path) -> dict[str, dict]:
    runs = {}
    for path in sorted((out / "private" / "raw").glob("*.jsonl")):
        events = _events(path)
        init = next((e for e in events if e.get("subtype") == "init"), {})
        tools = {b["id"]: b["name"] for b in _blocks(events, "tool_use")}
        graph_results = [
            b for b in _blocks(events, "tool_result")
            if tools.get(b.get("tool_use_id"), "").startswith("mcp__codegraph")
        ]
        errors = sum(
            bool(b.get("is_error")) or _text(b.get("content")).lstrip().startswith('{"error"')
            for b in graph_results
        )
        result = _result(events) or {}
        timeout = next((e for e in events if e.get("type") == "runner_timeout"), None)
        usage = result.get("usage") or {}
        if not result:
            status, answer = "timeout", NO_ANSWER.format(why="вышло время")
        elif result.get("is_error"):
            status, answer = "failed", NO_ANSWER.format(why=result.get("subtype") or "ошибка")
        else:
            status, answer = "ok", str(result.get("result") or "").strip() or "(пустой ответ)"
        question, arm, _ = path.stem.rsplit("-", 2)
        runs[path.stem] = {
            "question": question, "arm": arm, "status": status,
            "model": init.get("model"),
            "seconds": result["duration_ms"] / 1000 if result else timeout["seconds"],
            "tokens": sum(usage.get(k) or 0 for k in (
                "input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens",
                "output_tokens")) if usage else None,
            "cost": result.get("total_cost_usd"),
            "tools": dict(Counter(tools.values())),
            "codegraph_calls": len(graph_results),
            "codegraph_errors": errors,
            "denied": len(result.get("permission_denials") or []),
            "answer": answer,
        }
    return runs


def _health(runs: dict[str, dict], invalid: dict[str, int], kinds: dict[str, str]) -> list[str]:
    """Что нужно знать о прогонах до чтения результата: сломанный A -- это не «B выиграл»."""
    by_arm = {arm: [r for r in runs.values() if r["arm"] == arm] for arm in "AB"}
    a = by_arm["A"]
    used = {
        kind: [r["codegraph_calls"] > 0 for r in a if kinds[r["question"]] == kind]
        for kind in KINDS
    }
    by_kind = ", ".join(f"{kind}: {sum(u)} из {len(u)}" for kind, u in used.items() if u)
    only_errors = [r for r in a if 0 < r["codegraph_calls"] == r["codegraph_errors"]]
    lines = [
        f"- codegraph вызван в {sum(map(sum, used.values()))} из {len(a)} прогонов A ({by_kind}): "
        f"вызовов {sum(r['codegraph_calls'] for r in a)}, "
        f"из них с ошибкой {sum(r['codegraph_errors'] for r in a)}",
    ]
    if only_errors:
        lines.append(
            f"- ВНИМАНИЕ: в {len(only_errors)} прогонах A граф вызывали, но он отвечал только "
            "ошибкой. Это отказ графа, а не выбор агента: разберите ошибки до вывода"
        )
    if sum(used["chain"]) * 2 < len(used["chain"]):
        lines.append(
            "- ВНИМАНИЕ: на вопросах chain агент A брал codegraph меньше чем в половине прогонов. "
            "Сравнение показывает не пользу графа, а то, что агент его не выбирает"
        )
    for title, count in (
        ("не уложились во время", lambda rs: sum(r["status"] == "timeout" for r in rs)),
        ("закончились ошибкой модели", lambda rs: sum(r["status"] == "failed" for r in rs)),
        ("отказов в доступе к файлам", lambda rs: sum(r["denied"] for r in rs)),
        ("ответов со словами, выдающими агента (инструменты codegraph, «граф», confidence)",
         lambda rs: sum(bool(REVEALING.search(r["answer"])) for r in rs)),
    ):
        lines.append(f"- {title}: A {count(by_arm['A'])}, B {count(by_arm['B'])}")
    lines.append(
        f"- сессий не в зачёт (сбой окружения или прерывание), повторены: "
        f"A {invalid['A']}, B {invalid['B']}"
    )
    return lines


# -- оценка вслепую --


def _answer_id(answer: str) -> str:
    # с буквой впереди: YAML не прочтёт это как число, если оценщик уберёт кавычки
    return "r" + hashlib.sha256(answer.encode()).hexdigest()[:8]


def _write_blind(out: Path, questions: list[dict], runs: dict[str, dict]) -> None:
    """Оценщик работает в blind/: там нет ничего, что говорит, чей ответ."""
    blind = out / "blind"
    blind.mkdir(exist_ok=True)
    key_path, scores_path = out / "private" / "key.json", blind / "scores.yaml"
    if not key_path.exists():
        if scores_path.exists():
            raise Stop("key.json удалён после начала оценки: метки уже не восстановить")
        key = {}
        for q in questions:
            names = [n for n, r in runs.items() if r["question"] == q["id"]]
            if not names:
                raise Stop(f"{q['id']}: ни одного ответа")
            random.SystemRandom().shuffle(names)
            key.update({f"{q['id']}#{i}": n for i, n in enumerate(names, 1)})
        _write_json(key_path, key)
    key = json.loads(key_path.read_text())
    if set(key.values()) != set(runs):
        raise Stop("key.json не соответствует ответам. Нужен новый --out")
    if not scores_path.exists():
        lines = [
            "# answer   -- не менять: по нему итог проверяет, что оценён именно этот ответ",
            "# found    -- номера звеньев эталона, названных верно и утвердительно: [1, 3] или []",
            "# hedged   -- номера звеньев, названных только как предположение: [2] или []",
            "# extra    -- сколько верных связей вне эталона (проверены по коду)",
            "# invented -- сколько утверждений о связях, которых в коде нет",
        ]
        for label, name in key.items():
            lines += [f"{label}:", f"  answer: '{_answer_id(runs[name]['answer'])}'",
                      "  found:", "  hedged:", "  extra:", "  invented:"]
        scores_path.write_text("\n".join(lines) + "\n")
    lines = ["# Ответы для оценки вслепую", "",
             "Чей ответ, неизвестно. Каталог ../private не открывать."]
    for q in questions:
        lines += ["", f"## {q['id']} ({q['kind']}): {q['ask']}", "", "Эталон:", ""]
        lines += [f"{i}. {fact}" for i, fact in enumerate(q["expect"], 1)]
        for label, name in key.items():
            if runs[name]["question"] == q["id"]:
                lines += ["", f"### {label}", ""]
                lines += [f"> {line}" for line in runs[name]["answer"].split("\n")]
    (blind / "blind.md").write_text("\n".join(lines) + "\n")


def _load_scores(
    out: Path, key: dict[str, str], runs: dict[str, dict], expect: dict[str, int]
) -> dict[str, dict]:
    try:
        scores = yaml.safe_load((out / "blind" / "scores.yaml").read_text()) or {}
    except yaml.YAMLError as e:
        raise Stop(f"scores.yaml: это не YAML: {e}") from e
    if not isinstance(scores, dict) or scores.keys() != key.keys():
        raise Stop("в scores.yaml не те метки: должны быть ровно те, что в blind.md")
    for label, s in scores.items():
        run = runs[key[label]]
        total = expect[run["question"]]
        if not isinstance(s, dict) or str(s.get("answer")) != _answer_id(run["answer"]):
            raise Stop(f"{label}: оценка относится к другому ответу (поле answer не сходится)")
        for field in ("found", "hedged"):
            numbers = s.get(field)
            if (
                not isinstance(numbers, list)
                or len(set(numbers)) != len(numbers)
                or not all(type(i) is int and 1 <= i <= total for i in numbers)
            ):
                raise Stop(
                    f"{label}: {field} -- список разных номеров от 1 до {total}, а здесь {numbers}"
                )
        if set(s["found"]) & set(s["hedged"]):
            raise Stop(f"{label}: одно звено и в found, и в hedged")
        for field in ("extra", "invented"):
            if type(s.get(field)) is not int or s[field] < 0:
                raise Stop(f"{label}: {field} -- целое число от 0, а здесь {s.get(field)}")
    return {key[label]: s for label, s in scores.items()}


# -- итог --


def report(args: argparse.Namespace) -> None:
    out, private = args.out, args.out / "private"
    frozen = json.loads((private / "conditions.json").read_text())
    if _sha(private / "questions.yaml") != frozen["файл вопросов"]:
        raise Stop("private/questions.yaml изменён после начала прогонов")
    data = load_questions(private / "questions.yaml")
    _verified_progress(private)
    runs = collect(out)
    per_cell = Counter((r["question"], r["arm"]) for r in runs.values())
    want = {(q["id"], arm): frozen["число прогонов"] for q in data["questions"] for arm in "AB"}
    if per_cell != want:
        raise Stop("прогоны не закончены: запустите `run` с теми же аргументами")
    key = json.loads((private / "key.json").read_text())
    expect = {q["id"]: len(q["expect"]) for q in data["questions"]}
    scores = _load_scores(out, key, runs, expect)
    invalid = _invalid(private)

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
    everything = list(expect)
    hedged = [sum(len(scores[n]["hedged"]) for n in pick(arm, everything)) for arm in "AB"]
    lines += ["", f"Звеньев, названных только как предположение (в «нашёл» не входят): "
                  f"A {hedged[0]}, B {hedged[1]}"]

    lines += ["", "Найдено звеньев в каждом прогоне (разброс внутри агента виден здесь):", "",
              "| Вопрос | Вид | В эталоне | A | B | Больше нашёл |", "|---|---|---|---|---|---|"]
    for q in data["questions"]:
        a, b = ([len(scores[n]["found"]) for n in pick(arm, [q["id"]])] for arm in "AB")
        winner = "A" if sum(a) > sum(b) else "B" if sum(b) > sum(a) else "поровну"
        lines.append(f"| {q['id']} | {q['kind']} | {expect[q['id']]} | {', '.join(map(str, a))} "
                     f"| {', '.join(map(str, b))} | {winner} |")

    lines += ["", "| Медиана по прогонам с ответом | A | B |", "|---|---|---|"]
    answered = {arm: [runs[n] for n in pick(arm, everything) if runs[n]["status"] == "ok"]
                for arm in "AB"}
    lines.append("| прогонов с ответом | " + " | ".join(
        f"{len(answered[arm])} из {len(pick(arm, everything))}" for arm in "AB") + " |")
    for title, value, fmt in (
        ("время, с", lambda r: r["seconds"], "{:.0f}"),
        ("вызовов инструментов", lambda r: sum(r["tools"].values()), "{:g}"),
        ("токенов, включая кэш", lambda r: r["tokens"], "{:.0f}"),
        ("стоимость, $", lambda r: r["cost"], "{:.3f}"),
    ):
        cells = []
        for arm in "AB":
            values = [v for r in answered[arm] if (v := value(r)) is not None]
            cells.append(fmt.format(median(values)) if values else "нет данных")
        lines.append(f"| {title} | " + " | ".join(cells) + " |")

    models = sorted({str(r["model"]) for r in runs.values()})
    lines += [
        "", *_health(runs, invalid, {q["id"]: q["kind"] for q in data["questions"]}), "",
        f"Условия: модель {', '.join(models)}; claude {frozen['версия claude']}; "
        f"прогонов на вопрос: {frozen['число прогонов']}; {frozen['таймаут']:g} с на ответ; "
        f"граф {frozen['граф']['узлов']} узлов и {frozen['граф']['рёбер']} рёбер.",
        *(f"claude обновлялся между запусками: {u['было']} -> {u['стало']} ({u['причина']})."
          for u in frozen.get(UPDATES, [])),
        f"Отпечаток прогона: {_fingerprint(private)} (сверить с записанным после `run`). "
        f"Оценки: sha256 {_sha(out / 'blind' / 'scores.yaml')[:12]}.",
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
    r.add_argument("--claude-updated", metavar="ПРИЧИНА",
                   help="продолжить, хотя claude обновился между запусками; попадёт в summary.md")
    c = commands.add_parser("check", help="проверить граф и чекауты, сессий не запускать")
    c.add_argument("--workspace", type=Path, required=True)
    s = commands.add_parser("report", help="посчитать итог по заполненному scores.yaml")
    s.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    for name in ("questions", "workspace", "out"):
        if hasattr(args, name):
            setattr(args, name, getattr(args, name).expanduser().resolve())

    def stop(signum, _frame) -> None:  # закрыли терминал: агент не должен остаться работать
        sys.exit(128 + signum)

    previous = {s: signal.signal(s, stop) for s in (signal.SIGTERM, signal.SIGHUP)}
    try:
        {"run": run, "report": report, "check": check}[args.command](args)
    except (Stop, ConfigError, OSError, json.JSONDecodeError) as e:
        print(f"остановлено: {e}")
        return 1
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    sys.exit(main())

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
    """report.json прошлого прогона. None -- только если файла нет (первый прогон).
    Нечитаемый, битый или не-dict файл даёт {}: отчёт был, но сравнивать не с чем, и
    build_coverage скажет об этом (baseline_missing); падать индексация не должна."""
    if not path.exists():
        return None
    try:
        report = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return report if isinstance(report, dict) else {}


def _previous_counts(previous: dict | None) -> dict[str, dict[str, int]]:
    """counts прошлого отчёта в виде {сервис: {вид: int}}. Спускаемся только в dict,
    сравниваем только int: любая другая форма значит "сравнивать не с чем" -- битый файл
    не должен валить index (и не должен переживать перезапись отчёта)."""
    coverage = (previous or {}).get("coverage")
    counts = coverage.get("counts") if isinstance(coverage, dict) else None
    if not isinstance(counts, dict):
        return {}
    return {
        service: {
            k: v for k, v in kinds.items()
            if isinstance(v, int) and not isinstance(v, bool)
        }
        for service, kinds in counts.items() if isinstance(kinds, dict)
    }


def build_coverage(staging: Staging, services: list[str], previous: dict | None) -> dict:
    """counts -- по каждому сервису воркспейса; regressions -- что упало против previous;
    gaps -- claims idiom_gap; unchecked -- сервисы, чей staging собран до появления
    проверки пробелов (пустой gaps для них ничего не значит); baseline_missing -- прошлый
    отчёт есть, но чисел в нём нет (падение в этот раз не проверялось)."""
    staged = staging.link_counts()
    counts = {s: {k: staged.get(s, {}).get(k, 0) for k in _KINDS} for s in services}
    before = _previous_counts(previous)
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
        "baseline_missing": previous is not None and not before,
    }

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
    # тот же CONSUMES-ребро под другим origin_service (S7 пишет с пустым): считается один раз
    st.upsert_edges([_edge("sym:a:h1", "chan:event_type:X", "CONSUMES")], origin_service="x")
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


@pytest.mark.parametrize("previous, missing", [
    (None, False),  # первый прогон: сравнивать не с чем, и это нормально
    ({}, True),
    ({"totals": {}}, True),
    ({"coverage": {"counts": None}}, True),
    ({"coverage": {"counts": {"a": {"http_call": 1}}}}, False),
])
def test_baseline_missing_only_when_a_report_exists_without_counts(staging, previous, missing):
    assert build_coverage(staging, ["a"], previous)["baseline_missing"] is missing


def test_gaps_are_sorted_by_service_file_and_line_number(staging):
    for line in (10, 2):
        staging.add_claims("a", "app/b.py", "idiom_gap", [{**GAP, "line": line}])
    staging.add_claims("a", "app/a.py", "idiom_gap", [{**GAP, "line": 5}])
    gaps = build_coverage(staging, ["a", "b"], None)["gaps"]
    assert [(g["file"], g["line"]) for g in gaps] == [
        ("app/a.py", 5), ("app/b.py", 2), ("app/b.py", 10),
    ]


def test_gaps_are_flattened_and_limited_to_workspace_services(staging):
    staging.add_claims("a", "app/b.py", "idiom_gap", [GAP])
    staging.add_claims("gone", "app/b.py", "idiom_gap", [GAP])
    assert build_coverage(staging, ["a", "b"], None)["gaps"] == [
        {"service": "a", "file": "app/b.py", **GAP},
    ]


def test_load_previous_report_is_none_only_when_file_is_missing(tmp_path):
    assert load_previous_report(tmp_path / "report.json") is None


@pytest.mark.parametrize("content", ["{broken", "[]"])
def test_load_previous_report_gives_empty_dict_for_unusable_file(tmp_path, content):
    path = tmp_path / "report.json"
    path.write_text(content)
    assert load_previous_report(path) == {}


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
    return {
        "counts": {}, "regressions": [], "gaps": [], "unchecked": [],
        "baseline_missing": False, **over,
    }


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
    assert (
        "dropped since previous report: a consumes_kafka 16 -> 0; "
        "shown once, check the idioms of these services"
    ) in out


def test_print_report_names_unchecked_services():
    out = _printed(_coverage(unchecked=["a", "b"]))
    assert "idiom gaps not checked for a, b" in out
    assert "without --incremental" in out


@pytest.mark.parametrize("previous", [
    {"coverage": None},
    {"coverage": []},
    {"coverage": {"counts": None}},
    {"coverage": {"counts": ["a"]}},
    {"coverage": {"counts": {"a": 5}}},
    {"coverage": {"counts": {"a": {"http_call": "9"}}}},
    {"coverage": {"counts": {"a": {"http_call": None}}}},
])
def test_malformed_previous_report_gives_no_regressions(staging, previous):
    assert build_coverage(staging, ["a", "b"], previous)["regressions"] == []


def test_print_report_says_when_there_was_no_baseline_to_compare_with():
    out = _printed(_coverage(baseline_missing=True))
    assert "previous report has no per-service counts: drops were not checked this run" in out

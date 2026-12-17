"""M4 T7: `codegraph index --incremental` CLI orchestration -- per-service scan+diff
BEFORE analyze, the config-fingerprint read/compare/write-back, and the `changed_files`
dict threaded into `run_chunk_embed`. Same monkeypatch-the-module-level-name technique
as test_cli_m1b.py/test_cli_chunk_embed.py (analyze_service/run_chunk_embed), extended
with fakes that understand the new incremental/prior_delta/fingerprint_ok kwargs.

Real `scan_service`/`service_delta`/`config_fingerprint` run against real tmp_path
service directories (cheap, pure filesystem+hashing, no need to fake) -- only
analyze_service/run_chunk_embed/link_workspace/load_graph/FalkorStore are faked, same
boundary as every other cli-wiring test file. `Staging` is real too (SQLite-backed):
scenarios that need a specific delta/fingerprint outcome pre-seed staging.db directly
via the SAME production functions (`config_fingerprint`, `scan_service`) the CLI itself
will use, so seeding can never silently drift from what the code under test computes.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from codegraph.cli import app
from codegraph.config.loader import effective_idioms, load_workspace
from codegraph.pipeline.analyze import analyze_service
from codegraph.pipeline.diff import config_fingerprint
from codegraph.pipeline.scan import scan_service
from codegraph.resolvers.scip import scip_pb2
from codegraph.resolvers.scip.runner import ScipRunResult
from codegraph.stores.staging import ChunkRow, Staging

runner = CliRunner()


def _write_workspace(tmp_path: Path, graph_name: str = "wsgraph") -> Path:
    """One real service (`svc0`) with two real .py files -- `scan_service` needs an
    actual filesystem tree to walk (unlike `analyze_service` itself, which this
    module always fakes)."""
    root = tmp_path / "ws"
    svc_dir = root / "svc0"
    (svc_dir / "app").mkdir(parents=True)
    (svc_dir / "app" / "__init__.py").write_text("")
    (svc_dir / "app" / "main.py").write_text("def f():\n    pass\n")
    (svc_dir / "app" / "other.py").write_text("def g():\n    pass\n")
    root.mkdir(exist_ok=True)
    (root / "codegraph.yaml").write_text(
        f"version: 1\ngraph_name: {graph_name}\nservices:\n"
        "  - name: svc0\n    path: ./svc0\n"
    )
    return root


def _seed_baseline(
    root: Path, *, mutate_main: bool = False, fingerprint: str | None = "__use_real__"
):
    """Pre-populates staging.db with a snapshot matching (or deliberately NOT
    matching) the CURRENT on-disk tree, using the exact production functions
    (`load_workspace`/`effective_idioms`/`config_fingerprint`/`scan_service`) the CLI
    itself will use -- so a test can never accidentally seed a baseline that silently
    drifts from what `_analyze_services` actually computes.

    `mutate_main=True` edits app/main.py's content AFTER the scan-and-seed step, so a
    LATER real scan (inside the CLI invocation) sees a changed sha256 for it --
    produces a non-empty `service_delta` (mode="incremental" territory) while
    fingerprint stays valid.

    `fingerprint`: "__use_real__" (default) seeds the CORRECT config_fingerprint
    (fingerprint_ok=True downstream); any other str seeds a deliberately WRONG one
    (fingerprint_ok=False -- "fingerprint mismatch"); None skips seeding the
    svc_fingerprint meta key entirely (fingerprint_ok=False via "never run before" --
    "first run").
    """
    cfg = load_workspace(root)
    svc = next(s for s in cfg.services if s.name == "svc0")
    active_idioms = frozenset(cfg.builtin_idioms)
    idioms = effective_idioms(cfg, svc)
    scanned, _ = scan_service(svc.path, svc.exclude)

    staging = Staging(root / ".codegraph" / "staging.db")
    staging.add_files(svc.name, scanned)
    if fingerprint is not None:
        fp = (
            config_fingerprint(svc, idioms, active_idioms)
            if fingerprint == "__use_real__" else fingerprint
        )
        staging.set_meta(f"svc_fingerprint:{svc.name}", fp)
    staging.close()

    if mutate_main:
        (svc.path / "app" / "main.py").write_text("def f():\n    return 1\n")


# -- fakes --


def _analyze_spy(reports: dict[str, dict], recorded: list[dict]):
    def fn(
        svc, staging, cache_dir, runner=None, active_idioms=frozenset(), idioms=None,
        incremental=False, prior_delta=None, fingerprint_ok=True,
    ):
        recorded.append({
            "svc": svc.name, "incremental": incremental, "prior_delta": prior_delta,
            "fingerprint_ok": fingerprint_ok,
        })
        return dict(reports[svc.name])
    return fn


def _old_shaped_analyze_fake(recorded: list[dict] | None = None):
    """The pre-M4 fake signature (no incremental/prior_delta/fingerprint_ok params
    at all) -- a TypeError from a caller passing any of those unconditionally would
    mean the CLI broke the "byte-identical without --incremental" contract."""
    def fn(svc, staging, cache_dir, runner=None, active_idioms=frozenset(), idioms=None):
        if recorded is not None:
            recorded.append({"svc": svc.name})
        return dict(_FULL_REPORT)
    return fn


def _degraded_full_analyze_fake(recorded: list[dict] | None = None):
    """Like `_old_shaped_analyze_fake`, but ALSO does the one real staging side effect
    `_analyze_spy`/`_old_shaped_analyze_fake` never bother with: `staging.add_files`
    for this service's actual on-disk scan. Needed specifically for
    `test_index_after_degraded_run_does_not_pin_skip_eligibility` below -- that test's
    SECOND call (`--incremental`) needs `staging.files_for_service` to already reflect
    the real tree so its own fresh `service_delta` comes back genuinely empty
    (unchanged tree), keeping the test sensitive to the fingerprint-sentinel bug
    ALONE. Without this, `staging.files_for_service` would stay empty after call 1
    (the plain fakes never write it), every file would show up "added" in call 2's
    delta regardless of the fingerprint, and the skip branch would correctly never
    fire even on the UNFIXED code -- a false-negative test that can't fail. Reports
    `degraded=True` (mode="full") -- the scip-unavailable-this-run scenario M4 final
    review IMPORTANT-1 is about."""
    def fn(svc, staging, cache_dir, runner=None, active_idioms=frozenset(), idioms=None):
        if recorded is not None:
            recorded.append({"svc": svc.name})
        scanned, _ = scan_service(svc.path, svc.exclude)
        staging.add_files(svc.name, scanned)
        return dict(_DEGRADED_FULL_REPORT)
    return fn


def _chunk_embed_spy(recorded: list):
    def fn(cfg, staging, embedder, changed_files=None):
        recorded.append(changed_files)
        return {
            "chunks_total": 0, "embedded": 0, "embedded_fresh": 0,
            "embedded_from_cache": 0, "reused": 0, "skipped_no_embedder": 0,
        }
    return fn


def _fake_link_workspace(cfg, staging):
    return {
        "calls_http": 0, "calls_http_unresolved": 0,
        "next_segments": 0, "processes": 0, "marks": 0,
    }


def _fake_load_graph(staging, store_factory, graph_name):
    store_factory(f"{graph_name}__build")
    return {
        "nodes_written": 0, "nodes_written_by_label": {},
        "edges_written": 0, "edges_written_by_type": {},
        "edges_dropped_missing_endpoint": 0, "edges_dropped_by_type": {},
    }


class _FakeFalkorStore:
    def __init__(self, cfg, name):
        self.cfg = cfg
        self.name = name


def _patch_common(monkeypatch, analyze_fn, chunk_embed_fn):
    monkeypatch.setattr("codegraph.cli.analyze_service", analyze_fn)
    monkeypatch.setattr("codegraph.cli.link_workspace", _fake_link_workspace)
    monkeypatch.setattr("codegraph.cli.run_chunk_embed", chunk_embed_fn)
    monkeypatch.setattr("codegraph.cli.load_graph", _fake_load_graph)
    monkeypatch.setattr("codegraph.cli.FalkorStore", _FakeFalkorStore)


_FULL_REPORT = {
    "service": "svc0", "files": 2, "defs": 0, "refs": 0, "malformed_ranges": 0,
    "nodes": 1, "edges": 0, "imports_external": 0,
    "calls_joined": 0, "calls_unresolved": 0, "calls_external": 0,
    "degraded": False, "reason": None, "from_cache": False, "mode": "full",
}
_SKIPPED_REPORT = {**_FULL_REPORT, "mode": "skipped"}
_INCREMENTAL_REPORT = {
    **_FULL_REPORT, "mode": "incremental", "stale_files": 1,
    "stale_relpaths": ("app/main.py",),
}
_DEGRADED_FULL_REPORT = {
    **_FULL_REPORT, "degraded": True, "reason": "scip-python unavailable (npx ENOENT)",
}


# -- --incremental absent: byte-identical to pre-M4 (no new kwargs leak through) --


def test_incremental_flag_off_analyze_service_call_shape_is_byte_identical(tmp_path, monkeypatch):
    """The OLD narrow fake signature (no incremental/prior_delta/fingerprint_ok
    params at all) must still work -- a TypeError here would mean the CLI started
    passing new kwargs unconditionally, breaking every pre-M4 cli test/caller."""
    root = _write_workspace(tmp_path)
    calls: list[dict] = []

    chunk_calls: list = []
    _patch_common(monkeypatch, _old_shaped_analyze_fake(calls), _chunk_embed_spy(chunk_calls))

    result = runner.invoke(app, ["index", str(root)])
    assert result.exit_code == 0, result.output
    assert [c["svc"] for c in calls] == ["svc0"]
    # run_chunk_embed called with exactly 3 positional args -> spy's changed_files
    # default (None) is what got recorded, never an (even empty) dict.
    assert chunk_calls == [None]


def test_incremental_flag_off_still_writes_fingerprint_for_a_later_incremental_run(
    tmp_path, monkeypatch
):
    """Global Constraint (M4 plan): a PLAIN `index` run (no --incremental) must ALSO
    write the fresh config fingerprint, so a LATER --incremental run has a real
    baseline instead of unconditionally treating it as "first run"."""
    root = _write_workspace(tmp_path)

    _patch_common(monkeypatch, _old_shaped_analyze_fake(), _chunk_embed_spy([]))
    result = runner.invoke(app, ["index", str(root)])
    assert result.exit_code == 0, result.output

    cfg = load_workspace(root)
    svc = next(s for s in cfg.services if s.name == "svc0")
    expected_fp = config_fingerprint(
        svc, effective_idioms(cfg, svc), frozenset(cfg.builtin_idioms)
    )
    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == expected_fp
    staging.close()


# -- --incremental, first run (no staging.db / no stored fingerprint) --


def test_incremental_first_run_analyzes_full_with_computed_fingerprint_ok_false(
    tmp_path, monkeypatch
):
    root = _write_workspace(tmp_path)  # no seeding at all -- brand new staging.db
    recorded: list[dict] = []
    analyze_fn = _analyze_spy({"svc0": _FULL_REPORT}, recorded)
    chunk_calls: list = []
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy(chunk_calls))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert len(recorded) == 1
    assert recorded[0]["incremental"] is False  # bypasses analyze_service's own branch
    assert recorded[0]["fingerprint_ok"] is False  # computed, never the permissive default

    report = json.loads((root / ".codegraph" / "report.json").read_text())
    assert report["services"][0]["mode"] == "full"
    assert report["services"][0]["reason"] == "first run"


def test_incremental_first_run_full_mode_changed_files_is_every_scanned_relpath(
    tmp_path, monkeypatch
):
    root = _write_workspace(tmp_path)
    chunk_calls: list = []
    analyze_fn = _analyze_spy({"svc0": _FULL_REPORT}, [])
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy(chunk_calls))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert len(chunk_calls) == 1
    # full mode -> begin_service wiped this service's ENTIRE chunks table -> every
    # currently-scanned file needs re-chunking, not just whatever happened to change.
    assert chunk_calls[0] == {"svc0": {"app/__init__.py", "app/main.py", "app/other.py"}}


# -- --incremental, config fingerprint mismatch (stale prior config) --


def test_incremental_fingerprint_mismatch_forces_full_with_mismatch_reason(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root, fingerprint="deliberately-wrong-fingerprint")
    recorded: list[dict] = []
    analyze_fn = _analyze_spy({"svc0": _FULL_REPORT}, recorded)
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy([]))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert recorded[0]["incremental"] is False
    assert recorded[0]["fingerprint_ok"] is False

    report = json.loads((root / ".codegraph" / "report.json").read_text())
    assert report["services"][0]["reason"] == "fingerprint mismatch"


# -- --incremental, matching fingerprint + no on-disk changes -> skip --


def test_incremental_skip_service_absent_from_changed_files(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root)  # real fingerprint, real matching file snapshot -> delta.empty
    recorded: list[dict] = []
    analyze_fn = _analyze_spy({"svc0": _SKIPPED_REPORT}, recorded)
    chunk_calls: list = []
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy(chunk_calls))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert recorded[0]["incremental"] is True
    assert recorded[0]["prior_delta"].empty is True
    assert recorded[0]["fingerprint_ok"] is True

    assert len(chunk_calls) == 1
    assert chunk_calls[0] == {}  # svc0 absent -- NOT {"svc0": set()}
    assert "svc0" not in chunk_calls[0]

    report = json.loads((root / ".codegraph" / "report.json").read_text())
    assert report["services"][0]["mode"] == "skipped"


def test_incremental_skip_does_not_change_stored_fingerprint(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root)
    analyze_fn = _analyze_spy({"svc0": _SKIPPED_REPORT}, [])
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy([]))

    staging = Staging(root / ".codegraph" / "staging.db")
    fp_before = staging.get_meta("svc_fingerprint:svc0")
    staging.close()

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == fp_before
    staging.close()


# -- --incremental, matching fingerprint + a real on-disk change -> incremental --


def test_incremental_changed_service_uses_stale_relpaths_for_changed_files(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root, mutate_main=True)  # real fingerprint, app/main.py edited after
    recorded: list[dict] = []
    analyze_fn = _analyze_spy({"svc0": _INCREMENTAL_REPORT}, recorded)
    chunk_calls: list = []
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy(chunk_calls))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert recorded[0]["incremental"] is True
    assert recorded[0]["fingerprint_ok"] is True
    assert recorded[0]["prior_delta"].empty is False
    assert recorded[0]["prior_delta"].changed == ("app/main.py",)

    assert chunk_calls[0] == {"svc0": {"app/main.py"}}  # exactly stale_relpaths, not "all files"

    report = json.loads((root / ".codegraph" / "report.json").read_text())
    assert report["services"][0]["mode"] == "incremental"
    assert report["services"][0]["stale_files"] == 1


def test_incremental_non_skip_writes_fresh_fingerprint(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root, mutate_main=True)
    analyze_fn = _analyze_spy({"svc0": _INCREMENTAL_REPORT}, [])
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy([]))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    cfg = load_workspace(root)
    svc = next(s for s in cfg.services if s.name == "svc0")
    expected_fp = config_fingerprint(
        svc, effective_idioms(cfg, svc), frozenset(cfg.builtin_idioms)
    )
    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == expected_fp
    staging.close()


# -- degraded run must not pin skip-eligibility (M4 final review, IMPORTANT-1) --


def test_index_after_degraded_run_does_not_pin_skip_eligibility(tmp_path, monkeypatch):
    """A plain `index` run whose analyze report comes back `degraded=True` (scip
    unavailable this run -> heuristic fallback, resolution="heuristic"/confidence=0.6)
    must NOT store the real config fingerprint -- doing so would let the very NEXT
    `--incremental` run see fingerprint_ok=True plus an empty on-disk delta and take
    the "skipped" branch, pinning those heuristic results forever even after
    scip-python is repaired. Two real CLI invocations against the SAME staging.db and
    an UNCHANGED tree: first a plain `index` (degraded fake analyze), then `index
    --incremental` (a clean fake analyze, asserting on what it RECEIVED) -- the second
    call must bypass the skip-eligible branch entirely, exactly like a genuine
    fingerprint mismatch (see test_incremental_fingerprint_mismatch_forces_full_with_
    mismatch_reason above, same assertion shape)."""
    root = _write_workspace(tmp_path)

    # 1. plain `index`, no --incremental -- fake analyze reports degraded=True (and
    # stages the real file snapshot, see _degraded_full_analyze_fake's own docstring
    # for why that matters here).
    _patch_common(monkeypatch, _degraded_full_analyze_fake(), _chunk_embed_spy([]))
    result = runner.invoke(app, ["index", str(root)])
    assert result.exit_code == 0, result.output

    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == ""  # sentinel, NOT the real fp
    staging.close()

    # 2. `index --incremental`, same staging.db, tree still unchanged -- if the
    # degraded run's real fingerprint had been (wrongly) persisted instead, this would
    # see fingerprint_ok=True + an empty delta and skip.
    recorded: list[dict] = []
    analyze_fn = _analyze_spy({"svc0": _FULL_REPORT}, recorded)
    _patch_common(monkeypatch, analyze_fn, _chunk_embed_spy([]))

    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output

    assert recorded[0]["incremental"] is False  # bypasses the skip-eligible branch
    assert recorded[0]["fingerprint_ok"] is False

    report = json.loads((root / ".codegraph" / "report.json").read_text())
    assert report["services"][0]["mode"] == "full"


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


def test_index_without_any_previous_report_is_silent_about_baseline(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _patch_common(monkeypatch, _old_shaped_analyze_fake(), _chunk_embed_spy([]))
    result = runner.invoke(app, ["index", str(root), "--no-embed"])
    assert result.exit_code == 0, result.output
    assert "no per-service counts" not in result.output


@pytest.mark.parametrize("content", ["{broken", "{}"])
def test_index_names_an_unusable_previous_report(tmp_path, monkeypatch, content):
    root = _write_workspace(tmp_path)
    report_path = root / ".codegraph" / "report.json"
    report_path.parent.mkdir(parents=True)
    report_path.write_text(content)
    _patch_common(monkeypatch, _old_shaped_analyze_fake(), _chunk_embed_spy([]))
    result = runner.invoke(app, ["index", str(root), "--no-embed"])
    assert result.exit_code == 0, result.output
    assert "previous report has no per-service counts" in result.output
    assert "counts" in json.loads(report_path.read_text())["coverage"]


# -- M13 fix wave 2: an aborted run must not leave a skip-eligible fingerprint behind --


# click превращает KeyboardInterrupt в Abort: прерванный прогон = ненулевой exit_code.


def _aborting_analyze_fake():
    """Like the real analyze_service on a full path: begin_service wipes and add_files
    stages the NEW tree (committed immediately), then the run is interrupted."""
    def fn(
        svc, staging, cache_dir, runner=None, active_idioms=frozenset(), idioms=None,
        incremental=False, prior_delta=None, fingerprint_ok=True,
    ):
        scanned, _ = scan_service(svc.path, svc.exclude)
        staging.add_files(svc.name, scanned)
        raise KeyboardInterrupt
    return fn


def _next_incremental_run_is_full(root, monkeypatch):
    recorded: list[dict] = []
    _patch_common(
        monkeypatch, _analyze_spy({"svc0": _FULL_REPORT}, recorded), _chunk_embed_spy([]),
    )
    result = runner.invoke(app, ["index", str(root), "--incremental"])
    assert result.exit_code == 0, result.output
    assert recorded[0]["incremental"] is False
    assert recorded[0]["fingerprint_ok"] is False


def test_aborted_plain_run_after_a_good_run_forces_full_next_time(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root)  # хороший прогон: файлы и настоящий fingerprint
    _patch_common(monkeypatch, _aborting_analyze_fake(), _chunk_embed_spy([]))
    assert runner.invoke(app, ["index", str(root)]).exit_code != 0
    _next_incremental_run_is_full(root, monkeypatch)


def test_aborted_incremental_run_on_changed_file_forces_full_next_time(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root, mutate_main=True)
    _patch_common(monkeypatch, _aborting_analyze_fake(), _chunk_embed_spy([]))
    assert runner.invoke(app, ["index", str(root), "--incremental"]).exit_code != 0
    _next_incremental_run_is_full(root, monkeypatch)


def test_aborted_run_after_config_change_drops_the_old_fingerprint(tmp_path, monkeypatch):
    """Файлы те же, сменился только конфиг: вернув его назад, нельзя попасть в skip."""
    root = _write_workspace(tmp_path)
    _seed_baseline(root, fingerprint="previous-config")
    _patch_common(monkeypatch, _aborting_analyze_fake(), _chunk_embed_spy([]))
    assert runner.invoke(app, ["index", str(root), "--incremental"]).exit_code != 0

    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == ""
    staging.close()


def test_skip_eligible_service_keeps_its_fingerprint_when_analyze_raises(tmp_path, monkeypatch):
    root = _write_workspace(tmp_path)
    _seed_baseline(root)
    staging = Staging(root / ".codegraph" / "staging.db")
    before = staging.get_meta("svc_fingerprint:svc0")
    staging.close()

    def raising(svc, staging, cache_dir, **kwargs):
        raise KeyboardInterrupt

    _patch_common(monkeypatch, raising, _chunk_embed_spy([]))
    assert runner.invoke(app, ["index", str(root), "--incremental"]).exit_code != 0

    staging = Staging(root / ".codegraph" / "staging.db")
    assert staging.get_meta("svc_fingerprint:svc0") == before
    staging.close()


# -- M13: обрыв между анализом и S8 не должен оставлять сервис без чанков --


class _EmptyIndexScipRunner:
    """Валидный пустой SCIP-индекс: анализ идёт НЕ-деградированной веткой. С деградацией
    дефект не виден -- там вместо fingerprint и так пишется пустая строка."""

    def run(self, service_name, service_path, venv, cache_dir, tree_hash):
        cache_dir.mkdir(parents=True, exist_ok=True)
        out = cache_dir / f"{service_name}-{tree_hash}.scip"
        out.write_bytes(scip_pb2.Index().SerializeToString())
        return ScipRunResult(scip_path=out, from_cache=False)


def _write_two_services(root: Path) -> Path:
    for name in ("svc0", "svc1"):
        app_dir = root / name / "app"
        app_dir.mkdir(parents=True)
        (app_dir / "__init__.py").write_text("")
        (app_dir / "main.py").write_text("def f():\n    return 1\n")
        (app_dir / "other.py").write_text("def g():\n    return 2\n")
        (app_dir / "gone.py").write_text("def h():\n    return 3\n")
    (root / "codegraph.yaml").write_text(
        "version: 1\ngraph_name: wsgraph\nservices:\n"
        "  - name: svc0\n    path: ./svc0\n"
        "  - name: svc1\n    path: ./svc1\n"
    )
    return root


def _edit_svc0(root: Path) -> None:
    app_dir = root / "svc0" / "app"
    (app_dir / "main.py").write_text("def f():\n    return 10\n\n\ndef f2():\n    return 11\n")
    (app_dir / "added.py").write_text("def k():\n    return 4\n")
    (app_dir / "gone.py").unlink()


def _patch_only_externals(monkeypatch):
    """Анализ, S7 и S8 настоящие; подменены только scip-python и FalkorDB (эмбеддер
    подменяет conftest.py)."""
    monkeypatch.setattr("codegraph.pipeline.analyze.ScipRunner", _EmptyIndexScipRunner)
    monkeypatch.setattr("codegraph.cli.load_graph", _fake_load_graph)
    monkeypatch.setattr("codegraph.cli.FalkorStore", _FakeFalkorStore)


def _index(root: Path, *flags: str) -> dict:
    result = runner.invoke(app, ["index", str(root), *flags])
    assert result.exit_code == 0, result.output
    return json.loads((root / ".codegraph" / "report.json").read_text())


def _interrupt(*args, **kwargs):
    raise KeyboardInterrupt


def _interrupted_index(root: Path, stage: str, *flags: str) -> None:
    """Прогон, прерванный ПОСЛЕ анализа svc0 и ДО S8."""
    with pytest.MonkeyPatch.context() as mp:
        if stage == "analyze_next_service":
            def analyze(svc, *args, **kwargs):
                if svc.name == "svc1":
                    raise KeyboardInterrupt
                return analyze_service(svc, *args, **kwargs)

            mp.setattr("codegraph.cli.analyze_service", analyze)
        else:
            mp.setattr("codegraph.cli.make_embedder", _interrupt)
        assert runner.invoke(app, ["index", str(root), *flags]).exit_code != 0


def _chunks(root: Path) -> list[ChunkRow]:
    with Staging(root / ".codegraph" / "staging.db") as staging:
        return list(staging.iter_chunks())


def _fingerprints(root: Path) -> dict[str, str | None]:
    with Staging(root / ".codegraph" / "staging.db") as staging:
        return {n: staging.get_meta(f"svc_fingerprint:{n}") for n in ("svc0", "svc1")}


_INTERRUPTED_STAGES = pytest.mark.parametrize("stage", ["analyze_next_service", "load_embedder"])


@_INTERRUPTED_STAGES
def test_chunks_recover_after_full_run_interrupted_before_s8(tmp_path, monkeypatch, stage):
    _patch_only_externals(monkeypatch)
    clean = _write_two_services(tmp_path / "clean")
    _index(clean)

    root = _write_two_services(tmp_path / "ws")
    _index(root)
    _interrupted_index(root, stage)
    _index(root, "--incremental")

    assert {c.relpath for c in _chunks(clean) if c.service == "svc0"} >= {
        "app/main.py", "app/other.py", "app/gone.py",
    }
    assert _chunks(root) == _chunks(clean)


@_INTERRUPTED_STAGES
def test_chunks_recover_after_incremental_run_interrupted_before_s8(tmp_path, monkeypatch, stage):
    """Правка, новый и удалённый файл: после восстановления чанки есть у всех затронутых."""
    _patch_only_externals(monkeypatch)
    clean = _write_two_services(tmp_path / "clean")
    _edit_svc0(clean)
    _index(clean)

    root = _write_two_services(tmp_path / "ws")
    _index(root)
    _edit_svc0(root)
    _interrupted_index(root, stage, "--incremental")
    _index(root, "--incremental")

    assert _chunks(root) == _chunks(clean)


def test_run_interrupted_inside_s8_is_not_skipped_next_time(tmp_path, monkeypatch):
    _patch_only_externals(monkeypatch)
    root = _write_two_services(tmp_path / "ws")
    _index(root)
    expected = _chunks(root)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("codegraph.cli.run_chunk_embed", _interrupt)
        assert runner.invoke(app, ["index", str(root)]).exit_code != 0

    assert _fingerprints(root) == {"svc0": "", "svc1": ""}
    report = _index(root, "--incremental")
    assert [s["mode"] for s in report["services"]] == ["full", "full"]
    assert _chunks(root) == expected


@pytest.mark.parametrize("flags", [(), ("--incremental",)])
def test_failed_load_does_not_force_reindex(tmp_path, monkeypatch, flags):
    """К S9 staging уже полон: недоступная FalkorDB не повод анализировать всё заново."""
    _patch_only_externals(monkeypatch)
    root = _write_two_services(tmp_path / "ws")
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("codegraph.cli.load_graph", _interrupt)
        assert runner.invoke(app, ["index", str(root), *flags]).exit_code != 0
    staged = _chunks(root)
    assert staged

    report = _index(root, "--incremental")
    assert [s["mode"] for s in report["services"]] == ["skipped", "skipped"]
    assert _chunks(root) == staged


def test_skipped_service_fingerprint_is_never_written(tmp_path, monkeypatch):
    """Рядом с переанализированным svc0 пропущенный svc1 не пишет fingerprint ни до, ни
    после S8."""
    _patch_only_externals(monkeypatch)
    root = _write_two_services(tmp_path / "ws")
    _index(root)
    before = _fingerprints(root)
    _edit_svc0(root)

    written: list[str] = []
    real_set_meta = Staging.set_meta

    def spy(self, key, value):
        written.append(key)
        real_set_meta(self, key, value)

    monkeypatch.setattr(Staging, "set_meta", spy)
    report = _index(root, "--incremental")

    assert [s["mode"] for s in report["services"]] == ["incremental", "skipped"]
    assert "svc_fingerprint:svc0" in written
    assert "svc_fingerprint:svc1" not in written
    assert _fingerprints(root) == before

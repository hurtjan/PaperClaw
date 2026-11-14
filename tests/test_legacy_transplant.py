from __future__ import annotations

import shutil
from pathlib import Path

import duckdb

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.transplant import apply_transplant, plan_transplant

from test_finalize_links import _finalize, _paper, _rows
from test_target_finalize import LEGACY, _seed_legacy

PIPE = "pub_rev_p"


def _db0(tmp_path: Path) -> Path:
    d0 = tmp_path / "d0"
    d0.mkdir()
    store = CorpusStore(d0 / "corpus.duckdb")
    _seed_legacy(store)
    _paper(d0, "rev_p", title="Pipeline Paper")
    _finalize(d0, "rev_p")
    # another pub whose reference WAITS for the re-run revision of the legacy pub
    _paper(d0, "rev_w", refs={"r_w": {}}, title="Waiting Paper",
           decisions=[("self", "self", "none", None), ("forward", "r_w", "match", "rev:rev_n")])
    _finalize(d0, "rev_w")
    return d0


def _clone(d0: Path, tmp_path: Path, name: str) -> Path:
    d = tmp_path / name
    shutil.copytree(d0, d)
    return d


def _rerun_in(d: Path, with_pipe: bool = False) -> None:
    _paper(d, "rev_n", title="New Title", decisions=[("self", "self", "match", LEGACY)])
    (d / "artifacts" / "rev_n" / "normalized.txt").write_text("[L1] new one\n[L2] new two\n", encoding="utf-8")
    _finalize(d, "rev_n", target_publication_id=LEGACY)
    if with_pipe:
        _paper(d, "rev_q", title="Pipeline Paper", decisions=[("self", "self", "match", PIPE)])
        _finalize(d, "rev_q", target_publication_id=PIPE)


def _all_tables(path: Path) -> dict[str, list]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        out = {}
        for (t,) in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main' AND table_type='BASE TABLE' ORDER BY 1").fetchall():
            out[t] = sorted(str(r) for r in con.execute(f"SELECT * FROM {t}").fetchall())
        return out
    finally:
        con.close()


def _apply_rows(d: Path, table: str) -> list:
    return _rows(d, f"SELECT * FROM {table}")


def _apply(live: Path, copy: Path, fn=apply_transplant, ids=None):
    if fn is plan_transplant:
        return fn(live, copy, ids)
    con = duckdb.connect(str(live))
    try:
        return fn(con, copy, ids)
    finally:
        con.close()


def test_transplant_equals_copy_and_is_idempotent(tmp_path: Path) -> None:
    d0 = _db0(tmp_path)
    a, b = _clone(d0, tmp_path, "a"), _clone(d0, tmp_path, "b")
    _rerun_in(a)
    dry = _apply(b / "corpus.duckdb", a / "corpus.duckdb", plan_transplant)
    assert dry["pubs"][LEGACY]["status"] == "would transplant"
    assert _all_tables(b / "corpus.duckdb") == _all_tables(d0 / "corpus.duckdb")  # dry run wrote nothing
    report = _apply(b / "corpus.duckdb", a / "corpus.duckdb")
    assert report["pubs"][LEGACY]["status"] == "transplanted" and not report["skipped"] and not report["dropped_links"]
    assert report["rows"]["sections"] == 1 and report["rows"]["link_batches"] == 1
    assert _apply_rows(b, "reference_links") and _apply_rows(b, "reference_keys")
    ta, tb = _all_tables(a / "corpus.duckdb"), _all_tables(b / "corpus.duckdb")
    assert ta.keys() == tb.keys()
    for table in ta:  # full-row equality; timestamps are copied from the copy, so no exceptions
        assert ta[table] == tb[table], table
    again = _apply(b / "corpus.duckdb", a / "corpus.duckdb")
    assert again["pubs"][LEGACY]["status"] == "already transplanted"
    assert _all_tables(b / "corpus.duckdb") == tb


def test_transplant_divergence_and_undo_fallback(tmp_path: Path) -> None:
    d0 = _db0(tmp_path)
    a, b = _clone(d0, tmp_path, "a"), _clone(d0, tmp_path, "b")
    _rerun_in(a, with_pipe=True)
    _paper(b, "rev_z", title="Later Paper")  # ingested on live after the copy
    _finalize(b, "rev_z")
    con = duckdb.connect(str(b / "corpus.duckdb"))
    con.execute("UPDATE publications SET representative_revision_id = 'moved' WHERE publication_id = ?", [PIPE])
    con.close()
    report = _apply(b / "corpus.duckdb", a / "corpus.duckdb")
    assert report["pubs"][LEGACY]["status"] == "transplanted"
    assert report["skipped"] == {PIPE: "live changed"}
    assert report["live_pubs_absent_from_copy"] == 1
    assert _rows(b, "SELECT representative_revision_id FROM publications WHERE publication_id = 'pub_rev_z'") == [("rev_z",)]
    assert _rows(b, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [PIPE]) == [("moved",)]
    assert _rows(b, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [LEGACY]) == [("rev_n",)]
    # undo on live through the corpus-only fallback (the run DB never saw rev_n)
    from paperclaw_mcp.config import Settings
    from paperclaw_mcp.service import IngestService

    (b / "data").mkdir()
    shutil.copy(b / "corpus.duckdb", b / "data" / "corpus.duckdb")
    service = IngestService(Settings(b))
    result = service.legacy_rerun_undo([LEGACY])["results"][LEGACY]
    assert result["ok"] is True and result["run_db"] == "not tracked", result
    undone = duckdb.connect(str(b / "data" / "corpus.duckdb"), read_only=True)
    assert undone.execute("SELECT representative_revision_id FROM publications WHERE publication_id = ?", [LEGACY]).fetchall() == [("legacy:x",)]
    assert undone.execute("SELECT status FROM publication_revisions WHERE revision_id = 'rev_n'").fetchall() == [("retired",)]


def test_transplant_waiting_link_conflict_and_skips(tmp_path: Path) -> None:
    from paperclaw_mcp.corpus import add_reference_link, check_link_invariants

    d0 = _db0(tmp_path)
    a, b, c = (_clone(d0, tmp_path, n) for n in "abc")
    _rerun_in(a, with_pipe=True)
    assert _rows(a, "SELECT publication_id FROM reference_links WHERE reference_id = 'r_w'") == [(LEGACY,)]
    # (b) live linked the waiting reference elsewhere first: that link is dropped and listed
    _paper(b, "rev_z", title="Later Paper")
    _finalize(b, "rev_z")
    con = duckdb.connect(str(b / "corpus.duckdb"))
    add_reference_link(con, reference_id="r_w", publication_id="pub_rev_z", method="doi", origin="auto", batch_id=None)
    con.close()
    CorpusStore(b / "corpus.duckdb").remove_publication(PIPE, "gone on live", dry_run=False, backup=False)  # (d) missing pub
    report = _apply(b / "corpus.duckdb", a / "corpus.duckdb")
    assert report["pubs"][LEGACY]["status"] == "transplanted"
    assert report["skipped"] == {PIPE: "publication missing on live"}
    assert [d["reference_id"] for d in report["dropped_links"][LEGACY]] == ["r_w"]
    assert _rows(b, "SELECT publication_id FROM reference_links WHERE reference_id = 'r_w'") == [("pub_rev_z",)]
    counts = _rows(b, "SELECT CAST(counts AS VARCHAR) FROM link_batches WHERE revision_id = 'rev_n'")[0][0]
    assert '"transplant_dropped": 1' in counts and '"created": 0' in counts
    con = duckdb.connect(str(b / "corpus.duckdb"), read_only=True)
    assert check_link_invariants(con) == {}
    con.close()
    assert _rows(b, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [LEGACY]) == [("rev_n",)]
    # (c) the revision is already on live without being representative
    con = duckdb.connect(str(c / "corpus.duckdb"))
    con.execute("INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at) "
                "VALUES (?, 'rev_n', 'x', NULL, '', CAST('{}' AS JSON), current_timestamp)", [LEGACY])
    con.close()
    report = _apply(c / "corpus.duckdb", a / "corpus.duckdb", ids=[LEGACY])
    assert report["skipped"] == {LEGACY: "revision present on live but not representative"}


def test_transplant_cross_batch_link_and_exact_dry_run(tmp_path: Path) -> None:
    """A link in the CITED revision's batch for a reference of the CITING revision (citing pub sorts first)."""
    d0 = _db0(tmp_path)
    a, b = _clone(d0, tmp_path, "a"), _clone(d0, tmp_path, "b")
    assert LEGACY < PIPE
    _paper(a, "rev_n", refs={"r_n": {}}, title="New Title",
           decisions=[("self", "self", "match", LEGACY), ("forward", "r_n", "match", "rev:rev_q")])
    (a / "artifacts" / "rev_n" / "normalized.txt").write_text("[L1] new one\n[L2] new two\n", encoding="utf-8")
    _finalize(a, "rev_n", target_publication_id=LEGACY)  # r_n waits for rev_q
    _paper(a, "rev_q", title="Pipeline Paper", decisions=[("self", "self", "match", PIPE)])
    _finalize(a, "rev_q", target_publication_id=PIPE)
    q = "SELECT l.publication_id, b.revision_id FROM reference_links l JOIN link_batches b USING(batch_id) WHERE l.reference_id = 'r_n'"
    assert _rows(a, q) == [(PIPE, "rev_q")]
    dry = _apply(b / "corpus.duckdb", a / "corpus.duckdb", plan_transplant)
    assert _all_tables(b / "corpus.duckdb") == _all_tables(d0 / "corpus.duckdb")
    report = _apply(b / "corpus.duckdb", a / "corpus.duckdb")
    assert not report["skipped"] and not report["dropped_links"], report
    assert {p["status"] for p in report["pubs"].values()} == {"transplanted"} and len(report["pubs"]) == 2
    assert _rows(b, q) == [(PIPE, "rev_q")]
    assert _rows(b, "SELECT COUNT(*) FROM reference_links WHERE reference_id = 'r_n'") == [(1,)]
    for table in ("link_batches", "reference_links"):
        assert sorted(map(str, _rows(a, f"SELECT * FROM {table}"))) == sorted(map(str, _rows(b, f"SELECT * FROM {table}"))), table
    assert dry["mode"] == "dry_run"
    strip = lambda r: {k: ({p: {**v, "status": "x"} for p, v in val.items()} if k == "pubs" else val) for k, val in r.items() if k != "mode"}
    assert strip(dry) == strip(report)


def test_transplant_rerun_recovers_links_after_failed_final_pass(tmp_path: Path) -> None:
    d0 = _db0(tmp_path)
    a, b = _clone(d0, tmp_path, "a"), _clone(d0, tmp_path, "b")
    _paper(a, "rev_n", refs={"r_n": {}}, title="New Title",
           decisions=[("self", "self", "match", LEGACY), ("forward", "r_n", "match", "rev:rev_q")])
    (a / "artifacts" / "rev_n" / "normalized.txt").write_text("[L1] new one\n[L2] new two\n", encoding="utf-8")
    _finalize(a, "rev_n", target_publication_id=LEGACY)
    _paper(a, "rev_q", title="Pipeline Paper", decisions=[("self", "self", "match", PIPE)])
    _finalize(a, "rev_q", target_publication_id=PIPE)
    live, copy = b / "corpus.duckdb", a / "corpus.duckdb"
    assert not _apply(live, copy)["skipped"]
    # simulate a failed final pass: the per-pub transactions committed, the deferred link is missing
    con = duckdb.connect(str(live))
    con.execute("DELETE FROM reference_links WHERE reference_id = 'r_n'")
    con.close()
    first = _rows(b, "SELECT COUNT(*) FROM reference_links WHERE reference_id = 'r_n'")[0][0]
    assert first == 0
    again = _apply(live, copy)
    assert {p["status"] for p in again["pubs"].values()} == {"already transplanted"} and not again["skipped"]
    assert _rows(b, "SELECT COUNT(*) FROM reference_links WHERE reference_id = 'r_n'") == [(1,)], first
    for table in ("link_batches", "reference_links"):
        assert sorted(map(str, _rows(a, f"SELECT * FROM {table}"))) == sorted(map(str, _rows(b, f"SELECT * FROM {table}"))), table
    n = _rows(b, "SELECT COUNT(*) FROM reference_links")
    assert _apply(live, copy)["rows"].get("reference_links", 0) == 0 and _rows(b, "SELECT COUNT(*) FROM reference_links") == n

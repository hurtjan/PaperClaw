"""Step 5b shared end-to-end read test: a legacy pub re-run in target mode, then undone.

Uses db-checker's real target finalize (``finalize_revision(target_publication_id=...)``) and
``undo_target_revision``; the LLM stages are replaced by fixture artifacts (as in test_target_finalize).
"""

from __future__ import annotations

from pathlib import Path

import duckdb

from paperclaw_mcp import engine, search_index
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.query import QueryService

from test_corpus_finalization import _write
from test_finalize_links import _finalize, _paper
from test_target_finalize import LEGACY, _seed_legacy

OLD = "legacy:x"
NEW = "rev_n"


def _incoming(path: Path) -> None:
    """pub_b (pipeline) cites the legacy pub; that incoming edge must never change."""
    con = duckdb.connect(str(path))
    try:
        con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('pub_b', 'rev_b', 'Beta', '[\"Bee\"]', 2020, 'finalized', '{}')")
        con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, status, provenance, revision_id) "
                    "VALUES ('ref_b', 'pub_b', 'h1', 'printed b', '{}', 'ok', '{}', 'rev_b')")
        con.execute("INSERT INTO reference_links(link_id, reference_id, accepted_reference_id, publication_id, method, origin, confidence, status) "
                    "VALUES ('link_b', 'ref_b', 'ref_b', ?, 'doi', 'auto', 'exact', 'accepted')", [LEGACY])
    finally:
        con.close()


def _reads(path: Path, tmp_path: Path, **rev) -> dict:
    svc = QueryService(path)
    store = svc.store
    flag = f" --revision {rev['revision']}" if rev else ""
    out = {
        "refs": store.references_for(LEGACY, **rev), "cits": store.citations_for(LEGACY, **rev),
        "sums": store.summaries_for(LEGACY, **rev), "cited_by": store.cited_by(LEGACY, include_contexts=True),
        "outline": engine.run_script(f"outline {LEGACY}{flag}", "k", svc),
        "cli_refs": engine.run_script(f"refs {LEGACY}{flag}", "k", svc),
        "cli_sums": engine.run_script(f"summaries {LEGACY}{flag}", "k", svc),
        "cli_cits": engine.run_script(f"citations {LEGACY}{flag}", "k", svc),
    }
    if rev:
        return out
    for v in ("lines", "refs", "summaries_all"):
        out["view_" + v] = svc.sql(f"SELECT * FROM {v} ORDER BY ALL")["rows"]
    out["passages"] = engine.run_script("passages one", "k", svc)
    out["text"] = svc.text(LEGACY)
    out["read"] = engine.run_script(f"read {LEGACY}", "k", svc)
    idx = tmp_path / f"idx{len(list(tmp_path.glob('idx*')))}.duckdb"
    search_index.build_index(path, idx)
    con = duckdb.connect(str(idx), read_only=True)
    out["index"] = con.execute("SELECT publication_id, revision_id, line_no, text, heading FROM lines ORDER BY ALL").fetchall()
    con.close()
    return out


def _only(out: dict, keep: str, drop: str, keys) -> None:
    for key in keys:
        text = str(out[key])
        assert keep in text and drop not in text, (key, text[:400])


def _text_lines(path: Path) -> set:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return set(con.execute("SELECT revision_id, count(*) FROM text_lines WHERE publication_id = ? GROUP BY 1", [LEGACY]).fetchall())
    finally:
        con.close()


def test_legacy_rerun_reads_follow_representative_through_undo(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.delenv("PAPERCLAW_SEARCH_DATABASE", raising=False)
    path = tmp_path / "corpus.duckdb"
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(path))
    store = CorpusStore(path)
    _seed_legacy(store)                      # legacy:x: section 'Old', ref h_missing, 'old summary', lines 'old one/two'
    _incoming(path)
    before = _reads(path, tmp_path)
    _only(before, "old", "new", ("view_lines", "view_summaries_all", "index", "passages", "text", "read", "cli_sums"))
    assert before["cited_by"]["total"] == 1

    # re-run output (fixture artifacts in place of the LLM stages), then the real target finalize
    _paper(tmp_path, NEW, title="New Title", decisions=[("self", "self", "match", LEGACY)])
    art = tmp_path / "artifacts" / NEW
    _write(art, "citations.json", {"occurrences": [{"occurrence_id": "occ_rev_n_1", "visible_text": "(A)", "source_units": ["L1"], "start": 0, "end": 3, "section_id": "sec_rev_n", "status": "unresolved", "handles": ["h_missing"]}]})
    _write(art, "citation_contexts.json", {"document": {"revision_id": NEW, "stage": "citation_contexts", "status": "complete"}, "contexts": [{"occurrence_id": "occ_rev_n_1", "context": {"before": None, "current": {"text": "(A) new ctx", "source_units": ["L1"]}, "after": None}}]})
    _write(art, "summaries.json", {"document": {"revision_id": NEW, "stage": "summaries", "status": "complete"}, "paper": {"summary": "new summary", "evidence": []}, "sections": []})
    (art / "normalized.txt").write_text("[L1] new one\n[L2] new two\n", encoding="utf-8")
    assert _finalize(tmp_path, NEW, target_publication_id=LEGACY)["state"] == "finalized"
    assert {r for r, _ in _text_lines(path)} == {OLD, NEW}            # the view keeps both revisions

    now = _reads(path, tmp_path)
    assert len(now["refs"]) == 2 and "bib_ref_rev_n" in str(now["refs"])        # new bib + new unresolved h_missing
    assert [c["occurrence_id"] for c in now["cits"]] == ["occ_rev_n_1"]
    assert now["sums"]["paper"]["summary"] == "new summary"
    assert now["cited_by"] == before["cited_by"]                         # incoming unchanged
    assert {r[1] for r in now["view_lines"] if r[0] == LEGACY} == {NEW}
    assert {r[1] for r in now["index"] if r[0] == LEGACY} == {NEW}
    _only(now, "new", "old", ("view_lines", "view_summaries_all", "index", "passages", "text", "read", "cli_sums", "cli_cits"))
    assert before["refs"][0]["reference_id"] not in str(now["view_refs"]) and sum(1 for r in now["view_refs"] if LEGACY in str(r)) == 3
    assert "Old" not in str(now["outline"]) and "Old" not in str([r[4] for r in now["index"]])

    old = _reads(path, tmp_path, revision=OLD)                          # audit override
    assert old["sums"]["paper"]["summary"] == "old summary" and old["cits"] == []
    assert len(old["refs"]) == 1 and old["refs"][0]["reference_id"] != now["refs"][0]["reference_id"]
    assert "Old" in old["outline"] and "new" not in old["cli_sums"]
    # no reader takes --revision for lines (views, read/text): old lines stay only in text_lines (asserted above)

    # undo (db-checker's real path): every read is back on the legacy revision, nothing deleted
    with store._connection() as con:
        assert store.undo_target_revision(con, LEGACY, NEW)["undone"] is True
    assert {r for r, _ in _text_lines(path)} == {OLD, NEW}
    after = _reads(path, tmp_path)
    for key in ("cits", "sums", "cited_by", "view_lines", "view_refs", "view_summaries_all", "index",
                "passages", "text", "read", "outline", "cli_refs", "cli_sums", "cli_cits"):
        assert after[key] == before[key], key
    assert [r["reference_id"] for r in after["refs"]] == [r["reference_id"] for r in before["refs"]]

from __future__ import annotations

import json
from pathlib import Path

from paperclaw_mcp.corpus import CorpusStore, _ensure_text_lines_view, _id, schema_version

from test_corpus_finalization import _write
from test_finalize_links import _finalize, _paper, _rows

LEGACY = "legacy_pub_x"


def _seed_legacy(store: CorpusStore) -> None:
    with store._connection() as con:
        assert schema_version(con) >= 10
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, 'legacy:x', 'Old Title', CAST('[\"Old A\"]' AS JSON), 1999, 'legacy_paper', CAST('{\"m\": 1}' AS JSON), current_timestamp, current_timestamp)", [LEGACY])
        con.execute("INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at) VALUES (?, 'legacy:x', 'legacy_imported', NULL, 'x', CAST('{}' AS JSON), current_timestamp)", [LEGACY])
        con.execute("INSERT INTO publication_authors(publication_id, position, name) VALUES (?, 1, 'Old A')", [LEGACY]) if _has(con, "publication_authors", "name") else None
        con.execute("CREATE TABLE legacy_papers (paper_id VARCHAR, raw_text VARCHAR)")
        con.execute("INSERT INTO legacy_papers VALUES ('x', 'old one\nold two\n')")
        _ensure_text_lines_view(con)
        con.execute("INSERT INTO sections(section_id, publication_id, ordinal, heading, role, source_units, provenance, revision_id) VALUES ('legacy_sec_x', ?, 1, 'Old', NULL, NULL, CAST('{}' AS JSON), 'legacy:x')", [LEGACY])
        old_unresolved = _id("unresolved_reference", LEGACY, "h_missing")
        con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES (?, ?, 'h_missing', NULL, CAST('{}' AS JSON), NULL, 'unresolved', CAST('{}' AS JSON), 'legacy:x')", [old_unresolved, LEGACY])
        con.execute("INSERT INTO document_summaries(publication_id, summary, evidence, status, provenance, revision_id) VALUES (?, 'old summary', CAST('[]' AS JSON), 'ok', CAST('{}' AS JSON), 'legacy:x')", [LEGACY])


def _has(con, table: str, column: str) -> bool:
    return con.execute("SELECT COUNT(*) FROM information_schema.columns WHERE table_name = ? AND column_name = ?", [table, column]).fetchone()[0] > 0


def _counts(tmp_path: Path) -> list:
    return [_rows(tmp_path, f"SELECT COUNT(*) FROM {t}")[0][0] for t in (
        "sections", "bibliography_references", "citation_occurrences", "document_summaries", "section_summaries", "publication_revisions")]


def test_target_finalize_then_undo(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "corpus.duckdb")
    _seed_legacy(store)
    _paper(tmp_path, "rev_n", title="New Title", decisions=[("self", "self", "match", LEGACY)])
    artifacts = tmp_path / "artifacts"
    _write(artifacts / "rev_n", "citations.json", {"occurrences": [{"occurrence_id": "occ_rev_n_1", "visible_text": "(A)", "source_units": ["L1"], "start": 0, "end": 3, "section_id": "sec_rev_n", "status": "unresolved", "handles": ["h_missing"]}]})
    _write(artifacts / "rev_n", "citation_contexts.json", {"document": {"revision_id": "rev_n", "stage": "citation_contexts", "status": "complete"}, "contexts": [{"occurrence_id": "occ_rev_n_1", "context": {"before": None, "current": {"text": "(A)", "source_units": ["L1"]}, "after": None}}]})
    _write(artifacts / "rev_n", "summaries.json", {"document": {"revision_id": "rev_n", "stage": "summaries", "status": "complete"}, "paper": {"summary": "New", "evidence": []}, "sections": []})
    def lines() -> set:
        return set(_rows(tmp_path, "SELECT revision_id, count(*) FROM text_lines WHERE publication_id = ? GROUP BY 1", [LEGACY]))

    assert lines() == {("legacy:x", 2)}
    (artifacts / "rev_n" / "normalized.txt").write_text("[L1] new one\n[L2] new two\n", encoding="utf-8")
    authors_before = _rows(tmp_path, "SELECT * FROM publication_authors ORDER BY 1, 2")
    pub_before = _rows(tmp_path, "SELECT title, authors, year, CAST(manifest AS VARCHAR) FROM publications")
    before = _counts(tmp_path)

    result = _finalize(tmp_path, "rev_n", target_publication_id=LEGACY)
    assert result["publication_id"] == LEGACY and result["state"] == "finalized"
    assert _rows(tmp_path, "SELECT representative_revision_id, state FROM publications") == [("rev_n", "finalized")]
    assert _rows(tmp_path, "SELECT revision_id, status FROM publication_revisions ORDER BY revision_id") == [("legacy:x", "active"), ("rev_n", "active")]
    assert _rows(tmp_path, "SELECT title, authors, year FROM publications")[0][0] == "Old Title" == pub_before[0][0]
    assert _rows(tmp_path, "SELECT * FROM publication_authors ORDER BY 1, 2") == authors_before
    assert _rows(tmp_path, "SELECT count(*) FROM publications WHERE publication_id LIKE 'pub_%'") == [(0,)]
    assert _rows(tmp_path, "SELECT count(*) FROM sections WHERE revision_id = 'legacy:x'") == [(1,)]
    assert _rows(tmp_path, "SELECT count(*) FROM sections WHERE revision_id = 'rev_n'") == [(1,)]
    assert _rows(tmp_path, "SELECT count(*) FROM document_summaries WHERE publication_id = ?", [LEGACY]) == [(2,)]
    ids = _rows(tmp_path, "SELECT revision_id, reference_id FROM bibliography_references WHERE handle = 'h_missing' ORDER BY revision_id")
    assert [r[0] for r in ids] == ["legacy:x", "rev_n"] and ids[0][1] != ids[1][1]
    assert {r for r, _ in lines()} == {"legacy:x", "rev_n"}
    # idempotent by revision id
    assert _finalize(tmp_path, "rev_n", target_publication_id=LEGACY)["state"] == "already_finalized"
    after = _counts(tmp_path)

    store2 = CorpusStore(tmp_path / "corpus.duckdb")
    with store2._connection() as con:
        undone = store2.undo_target_revision(con, LEGACY, "rev_n")
    assert undone["undone"] is True
    assert _rows(tmp_path, "SELECT representative_revision_id, state, CAST(manifest AS VARCHAR) FROM publications") == [("legacy:x", "legacy_paper", json.dumps({"m": 1}, sort_keys=True))]
    assert _rows(tmp_path, "SELECT status FROM publication_revisions WHERE revision_id = 'rev_n'") == [("retired",)]
    assert _counts(tmp_path) == after and after != before
    with store2._connection() as con:
        again = store2.undo_target_revision(con, LEGACY, "rev_n")
    assert {r for r, _ in lines()} == {"legacy:x", "rev_n"}
    assert again["undone"] is False and "reason" in again
    assert _rows(tmp_path, "SELECT representative_revision_id FROM publications") == [("legacy:x",)]


def test_target_mode_rejects_unknown_target_and_other_duplicates(tmp_path: Path) -> None:
    import pytest

    store = CorpusStore(tmp_path / "corpus.duckdb")
    _seed_legacy(store)
    with store._connection() as con:
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES ('other', 'legacy:o', 'O', CAST('[]' AS JSON), 2000, 'legacy_paper', CAST('{}' AS JSON), current_timestamp, current_timestamp)")
    _paper(tmp_path, "rev_n", decisions=[("self", "self", "match", "other")])
    with pytest.raises(ValueError, match="unknown target"):
        _finalize(tmp_path, "rev_n", target_publication_id="nope")
    with pytest.raises(ValueError, match="not the target"):
        _finalize(tmp_path, "rev_n", target_publication_id=LEGACY, on_duplicate="separate")
    assert _rows(tmp_path, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [LEGACY]) == [("legacy:x",)]

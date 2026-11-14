"""A forward match on ``rev:<A>`` links to A's re-run target publication, whichever of the two finalizes first."""
from __future__ import annotations

from pathlib import Path

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.database import connect

from test_finalize_links import _finalize, _paper, _rows
from test_target_finalize import LEGACY, _seed_legacy

LEGACY_B = "legacy_pub_y"


def _setup(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "corpus.duckdb")
    _seed_legacy(store)
    with store._connection() as con:
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, 'legacy:y', 'Old B', CAST('[]' AS JSON), 1999, 'legacy_paper', CAST('{}' AS JSON), current_timestamp, current_timestamp)", [LEGACY_B])
        con.execute("INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at) VALUES (?, 'legacy:y', 'legacy_imported', NULL, 'y', CAST('{}' AS JSON), current_timestamp)", [LEGACY_B])
    _paper(tmp_path, "rev_a", decisions=[("self", "self", "match", LEGACY, "auto", "exact")])
    _paper(tmp_path, "rev_b", refs={"r1": {}}, decisions=[
        ("self", "self", "match", LEGACY_B, "auto", "exact"),
        ("forward", "r1", "match", "rev:rev_a", "worker", "probable", ("title_high",))])
    db = connect(tmp_path / "workflow.duckdb")
    try:
        db.execute("UPDATE revisions SET target_publication_id = ? WHERE revision_id = 'rev_a'", [LEGACY])
        db.execute("UPDATE revisions SET target_publication_id = ? WHERE revision_id = 'rev_b'", [LEGACY_B])
    finally:
        db.close()


def _links(tmp_path: Path) -> list:
    return _rows(tmp_path, "SELECT reference_id, publication_id FROM reference_links WHERE status = 'accepted'")


def _fin(tmp_path: Path, rev: str, target: str):
    return _finalize(tmp_path, rev, target_publication_id=target)


def test_rev_target_links_to_target_pub_when_target_finalizes_first(tmp_path: Path) -> None:
    _setup(tmp_path)
    _fin(tmp_path, "rev_a", LEGACY)
    assert _fin(tmp_path, "rev_b", LEGACY_B)["links"]["created"] == 1
    assert _links(tmp_path) == [("r1", LEGACY)]


def test_rev_target_links_to_target_pub_when_citer_finalizes_first(tmp_path: Path) -> None:
    _setup(tmp_path)
    first = _fin(tmp_path, "rev_b", LEGACY_B)["links"]  # the target pub already exists: linked at once, not deferred
    assert first["created"] == 1 and "deferred_links" not in first
    _fin(tmp_path, "rev_a", LEGACY)
    assert _links(tmp_path) == [("r1", LEGACY)]
    assert _rows(tmp_path, "SELECT count(*) FROM publications WHERE publication_id LIKE 'pub_rev_%'") == [(0,)]
# Normal mode (rev:<id> -> pub_<id>) is unchanged: test_finalize_links.py deferred-link tests.


def test_rev_target_resolves_through_the_corpus_when_the_target_revision_was_archived(tmp_path: Path) -> None:
    _setup(tmp_path)
    _fin(tmp_path, "rev_a", LEGACY)
    db = connect(tmp_path / "workflow.duckdb")
    try:  # rev_a left the ingestion database after its run
        db.execute("DELETE FROM revisions WHERE revision_id = 'rev_a'")
    finally:
        db.close()
    assert _fin(tmp_path, "rev_b", LEGACY_B)["links"]["created"] == 1
    assert _links(tmp_path) == [("r1", LEGACY)]
    assert _rows(tmp_path, "SELECT count(*) FROM publications WHERE publication_id LIKE 'pub_rev_%'") == [(0,)]

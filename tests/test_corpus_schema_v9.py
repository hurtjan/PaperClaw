"""Schema v9: fresh databases are created at v9; an existing v8 corpus stays v8 on
connect and is upgraded only through ``CorpusStore.upgrade_schema`` (backup first).

The v8 fixture is built with ``_migrate(con, target=8)``: the real migration code
stopped at v8, so it is exactly what a v8 deployment holds without a frozen DDL copy.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import duckdb

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import CorpusStore, schema_version

ROOT = Path(__file__).resolve().parents[1]
V9_TABLES = {"publication_texts", "publication_lines", "section_texts", "legacy_author_variants", "identity_reviews", "identifier_history"}


def _tables(con) -> set[str]:
    return {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}


def _columns(con, table: str) -> set[str]:
    return {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]).fetchall()}


def _build_v8(path: Path) -> None:
    con = duckdb.connect(str(path))
    try:
        corpus_module._migrate(con, target=8)
        for pid in ("pub_a", "pub_b"):
            con.execute("INSERT INTO publications VALUES (?, ?, 'T', '[]', 2020, 'finalized', '{}', current_timestamp, current_timestamp)", [pid, "rev_" + pid])
        con.execute("INSERT INTO publication_identifiers VALUES ('pub_a', 'doi', '10.1/a', NULL, NULL)")
        con.execute("INSERT INTO link_batches(batch_id, kind) VALUES ('b1', 'finalize')")
        con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES ('ref_1', 'pub_a', 'bib_1', 'p', '{}', NULL, 'indexed', '{}')")
        corpus_module.add_reference_link(con, reference_id="ref_1", publication_id="pub_b", method="doi", origin="auto", batch_id="b1")
        con.execute("INSERT INTO publication_relations VALUES ('pub_a', 'pub_b', 'same_work', 'b1', '{\"reason\": \"x\"}')")
    finally:
        con.close()


def test_v8_untouched_on_connect_then_explicit_upgrade_is_idempotent(tmp_path: Path) -> None:
    db, backups = tmp_path / "c.duckdb", tmp_path / "backups"
    _build_v8(db)
    store = CorpusStore(db)
    with store._connection() as con:
        assert schema_version(con) == 8
        assert not V9_TABLES & _tables(con)
        assert "abstract" not in _columns(con, "publications")
    with store._read_connection() as con:
        assert schema_version(con) == 8

    dry = subprocess.run([sys.executable, str(ROOT / "scripts" / "upgrade_corpus.py"), "--corpus", str(db),
                          "--backup-dir", str(backups), "--dry-run"], capture_output=True, text=True, check=True)
    assert "publication_texts" in dry.stdout and not backups.exists()

    result = store.upgrade_schema(backups)
    assert result["upgraded"] and (result["from"], result["to"]) == (8, 10)
    backup = Path(result["backup"])
    assert backup.is_file() and backup.name.endswith("-before-v10.duckdb")
    old = duckdb.connect(str(backup), read_only=True)
    try:
        assert schema_version(old) == 8
    finally:
        old.close()

    with store._connection() as con:
        assert schema_version(con) == 10
        assert V9_TABLES <= _tables(con)
        assert {"abstract", "venue"} <= _columns(con, "publications")
        assert "legacy_author_id" in _columns(con, "publication_authors")
        assert {"level", "parent_section_id"} <= _columns(con, "sections")
        assert con.execute("SELECT publication_id, related_publication_id, kind, batch_id, status, origin, accepted_key IS NOT NULL, relation_id IS NOT NULL FROM publication_relations").fetchall() == [
            ("pub_a", "pub_b", "same_work", "b1", "accepted", "legacy", True, True)]
        assert con.execute("SELECT publication_id FROM publication_identifiers").fetchall() == [("pub_a",)]
        assert con.execute("SELECT reference_id, publication_id, status FROM reference_links").fetchall() == [("ref_1", "pub_b", "accepted")]
        assert con.execute("SELECT batch_id, kind FROM link_batches").fetchall() == [("b1", "finalize")]
        con.execute("INSERT INTO link_batches(batch_id, kind) VALUES ('b2', 'identity_review')")
        con.execute("INSERT INTO publication_relations(publication_id, related_publication_id, kind, relation_id, status, supersedes) "
                    "VALUES ('pub_a', 'pub_b', 'not_same_work', 'rel_2', 'superseded', NULL)")
        assert corpus_module.check_link_invariants(con) == {}

    again = store.upgrade_schema(backups)
    assert not again["upgraded"] and again["backup"] is None
    assert len(list(backups.iterdir())) == 1


def test_fresh_database_is_v9(tmp_path: Path) -> None:
    with CorpusStore(tmp_path / "fresh.duckdb")._connection() as con:
        assert schema_version(con) == 10
        assert V9_TABLES <= _tables(con)
        assert "accepted_key" in _columns(con, "publication_relations")
        assert {"level", "parent_section_id"} <= _columns(con, "sections")
        assert "text_lines" in {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}

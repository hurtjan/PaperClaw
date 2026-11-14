"""Schema v10 (revision scoping): explicit upgrade from v9 backfills revision_id.

The v9 fixture is ``_migrate(con, target=9)``: the real migration code stopped at v9.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import CorpusStore, schema_version

SCOPED = ("sections", "section_summaries", "document_summaries", "bibliography_references", "citation_contexts")
# publication, representative revision
PUBS = {"pub_rev1": "rev1", "legacy_pub_7": "legacy:7", "legacy_pub_arch9": "legacy:arch9"}


def _build_v9(path: Path) -> None:
    con = duckdb.connect(str(path))
    try:
        corpus_module._migrate(con, target=9)
        assert schema_version(con) == 9
        for pid, rev in PUBS.items():
            con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) VALUES (?, ?, 'T', '[]', 2020, 'finalized', '{}')", [pid, rev])
            n = pid
            con.execute("INSERT INTO sections(section_id, publication_id, ordinal, heading, role, source_units, provenance) VALUES (?, ?, 1, 'H', NULL, NULL, '{}')", ["sec_" + n, pid])
            con.execute("INSERT INTO section_summaries VALUES (?, 's', '[]', 'ok', '{}')", ["sec_" + n])
            con.execute("INSERT INTO document_summaries VALUES (?, 'd', '[]', 'ok', '{}')", [pid])
            con.execute("INSERT INTO bibliography_references VALUES (?, ?, 'h1', 'p', '{}', NULL, 'indexed', '{}')", ["ref_" + n, pid])
            con.execute("INSERT INTO citation_occurrences VALUES (?, ?, ?, 'x', '[]', NULL, NULL, NULL, 'resolved', '{}')", ["occ_" + n, pid, rev])
            con.execute("INSERT INTO citation_contexts(occurrence_id, current_context, provenance, details) VALUES (?, '{}', '{}', '{}')", ["occ_" + n])
        con.execute("INSERT INTO publication_texts(publication_id, revision_id, source, n_lines, sha256) VALUES ('pub_rev1', 'rev1', 'pipeline', 1, 'x')")
        con.execute("INSERT INTO publication_lines VALUES ('pub_rev1', 'rev1', 1, 'hello')")
    finally:
        con.close()


def _col(con, table: str) -> set[str]:
    return {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]).fetchall()}


def test_v9_untouched_on_connect_then_explicit_upgrade(tmp_path: Path) -> None:
    db, backups = tmp_path / "c.duckdb", tmp_path / "backups"
    _build_v9(db)
    store = CorpusStore(db)
    with store._connection() as con:
        assert schema_version(con) == 9
        assert "revision_id" not in _col(con, "sections")

    dry = store.upgrade_schema(backups, dry_run=True)
    assert dry["from"] == 9 and not dry["upgraded"] and dry["planned"] and not backups.exists()

    result = store.upgrade_schema(backups)
    assert result["upgraded"] and result["to"] == 10 and len(list(backups.iterdir())) == 1

    with store._connection() as con:
        assert schema_version(con) == 10
        for table in SCOPED:
            assert "revision_id" in _col(con, table)
            assert con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == len(PUBS)
        rep = dict(con.execute("SELECT publication_id, representative_revision_id FROM publications").fetchall())
        for table in ("sections", "bibliography_references", "document_summaries"):
            assert dict(con.execute(f"SELECT publication_id, revision_id FROM {table}").fetchall()) == rep
        assert dict(con.execute("SELECT s.publication_id, ss.revision_id FROM section_summaries ss JOIN sections s USING (section_id)").fetchall()) == rep
        assert dict(con.execute("SELECT o.publication_id, c.revision_id FROM citation_contexts c JOIN citation_occurrences o USING (occurrence_id)").fetchall()) == rep
        # legacy occurrences agree with the backfilled scope
        assert con.execute("SELECT count(*) FROM citation_occurrences o JOIN publications p USING (publication_id) WHERE o.revision_id <> p.representative_revision_id").fetchone()[0] == 0
        assert con.execute("SELECT text FROM text_lines WHERE publication_id = 'pub_rev1'").fetchall() == [("hello",)]
        # new PK: a second revision's summary for the same publication is allowed
        con.execute("INSERT INTO document_summaries VALUES ('pub_rev1', 'd2', '[]', 'ok', '{}', 'rev2')")
        # a second revision of the same publication reuses the handle; citation_edges sees only the representative's
        con.execute("INSERT INTO bibliography_references VALUES ('ref_pub_rev1_r2', 'pub_rev1', 'h1', 'p', '{}', NULL, 'indexed', '{}', 'rev2')")
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) VALUES ('pub_cited', 'revc', 'C', '[]', 2019, 'finalized', '{}')")
        con.execute("INSERT INTO citation_occurrences VALUES ('occ_r2', 'pub_rev1', 'rev2', 'x', '[]', NULL, NULL, NULL, 'resolved', '{}')")
        con.execute("INSERT INTO occurrence_references VALUES ('occ_pub_rev1', 'ref_pub_rev1', 'h1', 'resolved')")
        con.execute("INSERT INTO occurrence_references VALUES ('occ_r2', 'ref_pub_rev1_r2', 'h1', 'resolved')")
        for ref in ("ref_pub_rev1", "ref_pub_rev1_r2"):
            corpus_module.add_reference_link(con, reference_id=ref, publication_id="pub_cited", method="doi", origin="auto", batch_id=None)
        assert con.execute("SELECT reference_id FROM citation_edges WHERE citing_publication_id = 'pub_rev1'").fetchall() == [("ref_pub_rev1",)]
        con.execute("UPDATE publications SET representative_revision_id = 'rev2' WHERE publication_id = 'pub_rev1'")
        assert con.execute("SELECT reference_id FROM citation_edges WHERE citing_publication_id = 'pub_rev1'").fetchall() == [("ref_pub_rev1_r2",)]

    again = store.upgrade_schema(backups)
    assert not again["upgraded"] and again["backup"] is None
    assert len(list(backups.iterdir())) == 1


def test_fresh_database_is_v10(tmp_path: Path) -> None:
    with CorpusStore(tmp_path / "fresh.duckdb")._connection() as con:
        assert schema_version(con) == 10
        for table in SCOPED:
            assert "revision_id" in _col(con, table)
        assert "text_lines" in {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}

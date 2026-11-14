from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import (
    SCHEMA_VERSION,
    CorpusStore,
    LinkInvariantError,
    add_reference_link,
    assert_link_invariants,
    check_link_invariants,
    schema_version,
)

V2_TABLES = {
    "publication_identifiers", "publication_keys", "reference_keys",
    "reference_links", "publication_relations", "link_batches",
}


def _tables(con: duckdb.DuckDBPyConnection) -> set[str]:
    return {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}


def _seed(con: duckdb.DuckDBPyConnection) -> None:
    for pid in ("pub_a", "pub_b", "legacy_pub_1"):
        con.execute(
            "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, 'T', '[]', 2020, 'x', '{}', current_timestamp, current_timestamp)",
            [pid, "rev_" + pid],
        )
    for rid, handle in (("ref_1", "bib_1"), ("ref_2", "bib_2")):
        con.execute(
            "INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES (?, 'pub_a', ?, 'p', '{}', NULL, 'indexed', '{}')",
            [rid, handle],
        )
    if "revision_id" in {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'bibliography_references'").fetchall()}:
        con.execute("UPDATE bibliography_references SET revision_id = 'rev_pub_a'")
    con.execute("INSERT INTO citation_occurrences VALUES ('occ_1', 'pub_a', 'rev_pub_a', '(1)', '[]', 0, 3, NULL, 'resolved', '{}')")
    con.execute("INSERT INTO occurrence_references VALUES ('occ_1', 'ref_1', 'bib_1', 'resolved')")


def _v1_database(path: Path) -> None:
    con = duckdb.connect(str(path))
    try:
        con.execute(corpus_module._SCHEMA_V1)
        con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp)")
        _seed(con)
        con.execute("INSERT INTO legacy_rows VALUES ('i', 't', 1, '{}')")
    finally:
        con.close()


def test_fresh_create_is_current_version(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        assert schema_version(con) == SCHEMA_VERSION
        assert V2_TABLES <= _tables(con)
        assert check_link_invariants(con) == {}
        con.execute("SELECT * FROM citation_edges").fetchall()
    assert (tmp_path / "c.duckdb.lock").exists()


def test_v1_migration_preserves_data_and_is_idempotent(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _v1_database(path)
    store = CorpusStore(path)
    for _ in range(3):
        with store._connection() as con:
            assert schema_version(con) == 8
            assert V2_TABLES <= _tables(con)
            assert con.execute("SELECT COUNT(*) FROM publications").fetchone()[0] == 3
            assert con.execute("SELECT COUNT(*) FROM bibliography_references").fetchone()[0] == 2
            assert con.execute("SELECT COUNT(*) FROM legacy_rows").fetchone()[0] == 1
            assert con.execute("SELECT COUNT(*) FROM corpus_schema").fetchone()[0] == 8
    with store._read_connection() as con:
        assert schema_version(con) == 8


def test_citation_edges_view_follows_accepted_link_only(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        _seed(con)
        con.execute("INSERT INTO link_batches(batch_id, kind) VALUES ('b1', 'finalize')")
        first = add_reference_link(con, reference_id="ref_1", publication_id="legacy_pub_1", method="doi", origin="auto", batch_id="b1")
        assert con.execute("SELECT cited_publication_id FROM citation_edges").fetchall() == [("legacy_pub_1",)]
        second = add_reference_link(con, reference_id="ref_1", publication_id="pub_b", method="manual", origin="manual", batch_id="b1", supersede=True)
        assert con.execute("SELECT cited_publication_id, link_id FROM citation_edges").fetchall() == [("pub_b", second)]
        assert con.execute("SELECT status FROM reference_links WHERE link_id = ?", [first]).fetchone() == ("superseded",)
        assert con.execute("SELECT supersedes FROM reference_links WHERE link_id = ?", [second]).fetchone() == (first,)
        assert_link_invariants(con)


def test_read_connection_rejects_writes_and_ddl(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection():
        pass
    with store._read_connection() as con:
        with pytest.raises(duckdb.Error):
            con.execute("INSERT INTO link_batches(batch_id, kind) VALUES ('b', 'finalize')")
        with pytest.raises(duckdb.Error):
            con.execute("CREATE TABLE x(a INT)")
    with pytest.raises(FileNotFoundError):
        with CorpusStore(tmp_path / "missing.duckdb")._read_connection():
            pass


def test_read_connection_does_not_migrate_v1(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _v1_database(path)
    with CorpusStore(path)._read_connection() as con:
        assert schema_version(con) == 1
        assert not (V2_TABLES & _tables(con))


def test_read_connection_retries_while_writer_holds_file(tmp_path: Path) -> None:
    import threading
    import time

    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection():
        pass
    started = threading.Event()

    def writer() -> None:
        with store._connection():
            started.set()
            time.sleep(0.4)

    thread = threading.Thread(target=writer)
    thread.start()
    started.wait(5)
    with store._read_connection() as con:
        assert schema_version(con) == SCHEMA_VERSION
    thread.join()


def test_writer_rolls_back_on_error(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with pytest.raises(RuntimeError):
        with store._connection() as con:
            con.execute("INSERT INTO link_batches(batch_id, kind) VALUES ('b', 'finalize')")
            raise RuntimeError("boom")
    with store._connection() as con:
        assert con.execute("SELECT COUNT(*) FROM link_batches").fetchone()[0] == 0


def test_one_accepted_link_per_reference_is_enforced(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        _seed(con)
        add_reference_link(con, reference_id="ref_1", publication_id="pub_b", method="doi", origin="auto")
        with pytest.raises(ValueError, match="already has an accepted link"):
            add_reference_link(con, reference_id="ref_1", publication_id="legacy_pub_1", method="doi", origin="auto")
        with pytest.raises(duckdb.ConstraintException):
            con.execute(
                "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, status, accepted_reference_id) "
                "VALUES ('x', 'ref_1', 'pub_b', 'doi', 'auto', 'accepted', 'ref_1')"
            )


def test_identifier_uniqueness_and_scheme_are_enforced(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        _seed(con)
        con.execute("INSERT INTO publication_identifiers VALUES ('pub_a', 'doi', '10.1/x', 'test', NULL)")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("INSERT INTO publication_identifiers VALUES ('pub_b', 'doi', '10.1/x', 'test', NULL)")
    with store._connection() as con:
        with pytest.raises(duckdb.ConstraintException):
            con.execute("INSERT INTO publication_identifiers VALUES ('pub_a', 'isbn', '1', 'test', NULL)")


def test_invariant_checks_catch_violations(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        _seed(con)
        add_reference_link(con, reference_id="ref_1", publication_id="pub_b", method="doi", origin="auto")
        assert_link_invariants(con)
        # Two accepted rows for one reference, bypassing the helper's marker.
        con.execute(
            "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, status) "
            "VALUES ('dup', 'ref_1', 'legacy_pub_1', 'doi', 'auto', 'accepted')"
        )
        # Dangling targets, unknown batch, bad supersedes.
        con.execute(
            "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, status, batch_id, supersedes) "
            "VALUES ('dangling', 'ref_missing', 'pub_missing', 'manual', 'manual', 'superseded', 'no_batch', 'nope')"
        )
        con.execute("INSERT INTO publication_identifiers VALUES ('pub_missing', 'doi', '10.9/z', NULL, NULL)")
        con.execute("INSERT INTO publication_keys (publication_id, title_key, title_prefix, first_author, year) VALUES ('pub_missing', 'k', 'k', 'a', 2020)")
        con.execute("INSERT INTO reference_keys VALUES ('ref_missing', 'pub_a', 'k', 'k', 'a', 2020, NULL, NULL)")
        con.execute("INSERT INTO publication_relations(publication_id, related_publication_id, kind, batch_id, provenance) VALUES ('pub_a', 'pub_a', 'same_work', NULL, NULL)")
        found = check_link_invariants(con)
        assert set(found) == {
            "multiple_accepted_links", "accepted_marker_mismatch", "identifier_unknown_publication",
            "link_unknown_reference", "link_unknown_publication", "link_unknown_supersedes",
            "link_unknown_batch", "publication_key_unknown_publication",
            "reference_key_unknown_reference", "relation_unknown_publication",
        }
        assert found["multiple_accepted_links"] == ["ref_1"]
        with pytest.raises(LinkInvariantError):
            assert_link_invariants(con)

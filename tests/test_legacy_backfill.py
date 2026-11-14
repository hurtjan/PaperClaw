from __future__ import annotations

from pathlib import Path

import duckdb

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import CorpusStore, check_link_invariants
from paperclaw_mcp.identifiers import title_key, title_prefix
from paperclaw_mcp.migration import backfill_reference_links


def _fixture(path: Path) -> None:
    """A v1 corpus holding legacy tables, legacy publications/references and one owned paper."""
    con = duckdb.connect(str(path))
    try:
        con.execute(corpus_module._SCHEMA_V1)
        con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp)")
        cols = "paper_id VARCHAR, title VARCHAR, authors VARCHAR, year INTEGER, doi VARCHAR, s2_id VARCHAR, arxiv_id VARCHAR, pubmed_id VARCHAR, pmc_id VARCHAR"
        con.execute(f"CREATE TABLE legacy_papers({cols})")
        con.execute(f"CREATE TABLE legacy_papers_archive({cols}, canonical_id VARCHAR)")
        papers = [
            ("ruhnau_2023_a", "Climate &amp; the Five Fi ve Things", "Ruhnau, O.; Qvist, S.", 2023, "https://doi.org/10.1234/ABC.", "S2A", "arXiv:2101.00001v2", None, None),
            ("ruhnau_2023_b", "Other Title", "Ruhnau, O.", 2023, "10.1234/abc", None, None, "123", "PMC9"),
            ("smith_2020_x", "Smith Paper", "Smith, J.", 2020, None, None, None, None, None),
            ("ghost", "", None, None, "arxiv:2209.07454", None, None, None, None),
        ]
        con.executemany("INSERT INTO legacy_papers VALUES (?,?,?,?,?,?,?,?,?)", papers)
        con.execute("INSERT INTO legacy_papers_archive VALUES ('old_smith', 'Smith', 'Smith, J.', 2020, NULL, NULL, NULL, NULL, NULL, 'smith_2020_x')")
        for paper_id, title, authors, year, *_ in papers:
            authors_json = "[]" if not authors else '["' + '","'.join(authors.split("; ")) + '"]'
            con.execute(
                "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, 'legacy_stub', '{}', current_timestamp, current_timestamp)",
                ["legacy_pub_" + paper_id, "legacy:" + paper_id, title, authors_json, year],
            )
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES ('pub_own', 'rev_own', 'Owned Paper', '[\"Doe, A.\"]', 2024, 'ready', '{}', current_timestamp, current_timestamp)")
        refs = [
            ("legacy_ref_smith_2020_x_ruhnau_2023_a", "legacy_pub_smith_2020_x", "legacy:ruhnau_2023_a", "Climate and the Five Things"),
            ("legacy_ref_smith_2020_x_ruhnau_2023_b", "legacy_pub_smith_2020_x", "legacy:ruhnau_2023_b", None),
            ("legacy_ref_ruhnau_2023_a_smith_2020_x", "legacy_pub_ruhnau_2023_a", "legacy:smith_2020_x", "Smith Paper"),
            ("ref_own_1", "pub_own", "bib_1", "Doe A. 2020. Something."),
        ]
        for reference_id, publication_id, handle, printed in refs:
            con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES (?, ?, ?, ?, '{}', NULL, 'x', '{}')", [reference_id, publication_id, handle, printed])
    finally:
        con.close()


def _counts(path: Path) -> dict[str, int]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {
            t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("publication_identifiers", "publication_keys", "reference_keys", "reference_links", "link_batches")
        }
    finally:
        con.close()


def test_dry_run_reports_without_writing(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _fixture(path)
    report = backfill_reference_links(path)
    assert report["apply"] is False and report["schema_version"] == 1
    assert report["publication_keys"] == {"to_insert": 5}
    assert report["reference_links"] == {"to_insert": 3}
    assert report["identifiers_by_scheme"] == {"arxiv": 2, "doi": 1, "legacy_id": 1, "pmcid": 1, "pmid": 1, "s2": 1}
    assert [c["value"] for c in report["identifiers"]["conflicts"]] == ["10.1234/abc"]
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert "reference_links" not in {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
    finally:
        con.close()


def test_apply_backfills_and_is_idempotent(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _fixture(path)
    report = backfill_reference_links(path, apply=True)
    assert report["identifiers"]["inserted"] == 7
    assert report["doi_column_arxiv"] == 1
    assert report["identifiers"]["conflicts"][0]["existing_publication_id"] == "legacy_pub_ruhnau_2023_a"
    assert report["archived_ids"] == 1
    first = _counts(path)
    assert first == {"publication_identifiers": 7, "publication_keys": 5, "reference_keys": 3, "reference_links": 3, "link_batches": 1}

    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute("SELECT publication_id FROM publication_identifiers WHERE scheme = 'legacy_id' AND value = 'old_smith'").fetchone() == ("legacy_pub_smith_2020_x",)
        assert con.execute("SELECT value FROM publication_identifiers WHERE scheme = 'arxiv' ORDER BY value").fetchall() == [("2101.00001",), ("2209.07454",)]
        assert con.execute("SELECT title_key, title_prefix, first_author, year FROM publication_keys WHERE publication_id = 'legacy_pub_ruhnau_2023_a'").fetchone() == (
            title_key("Climate & the Five Fi ve Things"), title_prefix("Climate & the Five Fi ve Things"), "ruhnau", 2023)
        assert con.execute("SELECT first_author FROM publication_keys WHERE publication_id = 'pub_own'").fetchone() == ("doe",)
        assert con.execute("SELECT method, origin, status, publication_id FROM reference_links WHERE reference_id = 'legacy_ref_smith_2020_x_ruhnau_2023_b'").fetchone() == ("legacy_import", "legacy_import", "accepted", "legacy_pub_ruhnau_2023_b")
        assert con.execute("SELECT COUNT(*) FROM reference_links WHERE reference_id = 'ref_own_1'").fetchone()[0] == 0
        assert check_link_invariants(con) == {}
    finally:
        con.close()

    again = backfill_reference_links(path, apply=True)
    assert again["identifiers"]["inserted"] == 0 and again["reference_links"] == {"inserted": 0}
    assert _counts(path) == first
    assert backfill_reference_links(path)["reference_links"] == {"to_insert": 0}


def test_shared_writers(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "c.duckdb")
    with store._connection() as con:
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES ('p1', 'r1', 'T', '[]', 2020, 'x', '{}', current_timestamp, current_timestamp)")
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES ('p2', 'r2', 'T', '[]', 2020, 'x', '{}', current_timestamp, current_timestamp)")
        first = corpus_module.write_publication_identifiers(con, "p1", {"doi": "doi:10.5555/X.", "s2": "ABC"}, "test", {"k": 1})
        assert first["inserted"] == 2 and first["conflicts"] == []
        clash = corpus_module.write_publication_identifiers(con, "p2", {"doi": "10.5555/x"})
        assert clash["inserted"] == 0 and clash["conflicts"][0]["existing_publication_id"] == "p1"
        assert corpus_module.write_publication_identifiers(con, "p1", {"doi": "10.5555/x"})["existing"] == 1
        assert corpus_module.write_publication_keys(con, "p1", "A Title", ["Doe, J."], 2020) is True
        assert corpus_module.write_publication_keys(con, "p1", "A Title", ["Doe, J."], 2020) is False
        assert corpus_module.write_reference_keys(con, "r_x", "p1", {"title": "A Title", "authors": ["J. Doe"], "year": "2019", "doi": "https://doi.org/10.1234/Z"}) is True
        assert con.execute("SELECT first_author, year, doi, title_prefix FROM reference_keys").fetchone() == ("doe", 2019, "10.1234/z", "a_title")

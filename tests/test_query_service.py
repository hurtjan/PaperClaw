from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.query import QueryService


def _corpus(path: Path) -> QueryService:
    store = CorpusStore(path)
    with store._connection() as con:
        con.execute(
            "INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
            "VALUES ('pub_1', 'rev_1', 'Wind Systems', '[\"A Author\"]', 2024, 'ready', '{}')"
        )
        con.execute(
            "INSERT INTO citation_occurrences VALUES ('occ_1', 'pub_1', 'rev_1', '(Author, 2024)', '[\"L1\"]', 0, 14, NULL, 'resolved', '{}')"
        )
        con.execute(
            "INSERT INTO document_summaries VALUES ('pub_1', 'A summary', '[]', 'complete', '{}')"
        )
        con.execute(
            "INSERT INTO analysis_records VALUES ('analysis_1', 'pub_1', 'topic', '{\"topic\":\"wind\"}', 'complete', '{}')"
        )
    return QueryService(path)


def test_query_service_reads_corpus_and_caps_sql_rows(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")

    result = service.sql("SELECT publication_id, title FROM publications ORDER BY publication_id", max_rows=1)
    assert result == {
        "columns": ["publication_id", "title"],
        "rows": [{"publication_id": "pub_1", "title": "Wind Systems"}],
        "truncated": False,
    }
    assert {table["name"] for table in service.schema()["tables"]} >= {
        "publications", "citation_occurrences", "analysis_records"
    }
    assert service.search("wind") == {
        "columns": ["id", "year", "first_author", "n_authors", "state", "title"],
        "rows": [["pub_1", 2024, "A Author", 1, "ready", "Wind Systems"]],
        "total": 1, "truncated": False,
    }
    assert service.search(["wind", "rev_1", "zzz"])["total"] == 1
    assert service.publication("pub_1")["title"] == "Wind Systems"
    assert service.citations("pub_1")[0]["occurrence_id"] == "occ_1"
    assert service.summaries("pub_1")["paper"]["summary"] == "A summary"
    assert service.analysis("pub_1", "topic")[0]["kind"] == "topic"


def test_sql_reports_truncation_when_more_rows_exist(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    result = service.sql("SELECT * FROM range(3) AS t(value)", max_rows=2)
    assert result["rows"] == [{"value": 0}, {"value": 1}]
    assert result["truncated"] is True


def test_sql_json_columns_are_real_values(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    row = service.sql("SELECT authors FROM publications")["rows"][0]
    assert row["authors"] == ["A Author"]


def test_sql_accepts_read_only_cte_select(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    result = service.sql(
        "WITH selected AS (SELECT publication_id, title FROM publications) "
        "SELECT publication_id, title FROM selected"
    )
    assert result["rows"] == [{"publication_id": "pub_1", "title": "Wind Systems"}]


@pytest.mark.parametrize("query", [
    "CREATE TABLE injected(value INTEGER)",
    "SELECT 1; SELECT 2",
    "SELECT * FROM read_csv('/etc/passwd')",
    "WITH deleted AS (DELETE FROM publications RETURNING *) SELECT * FROM deleted",
])
def test_sql_rejects_mutation_multistatement_and_external_access(tmp_path: Path, query: str) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    with pytest.raises(Exception):
        service.sql(query)
    assert service.sql("SELECT count(*) AS n FROM publications")["rows"] == [{"n": 1}]


def test_missing_database_is_not_created(tmp_path: Path) -> None:
    missing = tmp_path / "missing.duckdb"
    service = QueryService(missing)
    with pytest.raises(FileNotFoundError):
        service.sql("SELECT 1")
    assert not missing.exists()


def test_sql_row_limit_is_validated(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    with pytest.raises(ValueError, match="max_rows"):
        service.sql("SELECT 1", max_rows=501)


def _linked(path: Path) -> QueryService:
    from paperclaw_mcp.corpus import add_reference_link

    service = _corpus(path)
    with service.store._connection() as con:
        con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) VALUES ('pub_2', 'rev_2', 'Cited Work', '[]', 2020, 'ready', '{}')")
        for rid, handle in (("ref_1", "bib_1"), ("ref_2", "bib_2")):
            con.execute("INSERT INTO bibliography_references VALUES (?, 'pub_1', ?, 'printed', '{}', NULL, 'indexed', '{}')", [rid, handle])
        con.execute("INSERT INTO occurrence_references VALUES ('occ_1', 'ref_1', 'bib_1', 'resolved')")
        con.execute("INSERT INTO occurrence_references VALUES ('occ_1', 'ref_2', 'bib_2', 'resolved')")
        add_reference_link(con, reference_id="ref_1", publication_id="pub_2", method="doi", origin="auto", confidence="exact", score=7.0)
    return service


def test_links_in_citations_references_and_cited_by(tmp_path: Path) -> None:
    service = _linked(tmp_path / "corpus.duckdb")
    (occurrence,) = service.citations("pub_1")
    assert [(r["handle"], r.get("target_publication_id")) for r in occurrence["references"]] == [("bib_1", "pub_2"), ("bib_2", None)]
    refs = service.references("pub_1")
    assert [r["handle"] for r in refs] == ["bib_1", "bib_2"]
    assert refs[0]["link"]["publication_id"] == "pub_2" and refs[0]["link"]["title"] == "Cited Work"
    assert refs[0]["link"]["method"] == "doi" and "link" not in refs[1]
    cited = service.cited_by("pub_2")
    assert cited["total"] == 1 and cited["truncated"] is False
    assert cited["citing"][0]["citing_publication_id"] == "pub_1" and cited["citing"][0]["occurrences"] == 1
    assert service.cited_by("pub_1")["citing"] == []
    with pytest.raises(ValueError):
        service.cited_by("pub_2", limit=0)


def test_link_queries_degrade_on_v1_corpus(tmp_path: Path) -> None:
    import duckdb

    from paperclaw_mcp import corpus as corpus_module

    path = tmp_path / "v1.duckdb"
    con = duckdb.connect(str(path))
    con.execute(corpus_module._SCHEMA_V1)
    con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp)")
    con.execute("INSERT INTO publications VALUES ('pub_1', 'rev_1', 'T', '[]', 2020, 'x', '{}', current_timestamp, current_timestamp)")
    con.execute("INSERT INTO bibliography_references VALUES ('ref_1', 'pub_1', 'bib_1', 'p', '{}', NULL, 'indexed', '{}')")
    con.execute("INSERT INTO citation_occurrences VALUES ('occ_1', 'pub_1', 'rev_1', '(1)', '[]', 0, 3, NULL, 'resolved', '{}')")
    con.execute("INSERT INTO occurrence_references VALUES ('occ_1', 'ref_1', 'bib_1', 'resolved')")
    con.close()
    service = QueryService(path)
    assert service.citations("pub_1")[0]["references"][0].get("target_publication_id") is None
    assert service.references("pub_1")[0].get("link") is None
    assert service.cited_by("pub_1") == {"publication_id": "pub_1", "total": 0, "truncated": False, "citing": []}
    with duckdb.connect(str(path), read_only=True) as check:
        assert "reference_links" not in {r[0] for r in check.execute("SELECT table_name FROM information_schema.tables").fetchall()}

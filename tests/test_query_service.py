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
        "max_rows": 1,
    }
    assert {table["name"] for table in service.schema()["tables"]} >= {
        "publications", "citation_occurrences", "analysis_records"
    }
    assert service.search("wind") == [
        {
            "publication_id": "pub_1", "revision_id": "rev_1", "title": "Wind Systems",
            "authors": '["A Author"]', "year": 2024, "state": "ready",
        }
    ]
    assert service.publication("pub_1")["title"] == "Wind Systems"
    assert service.citations("pub_1")[0]["occurrence_id"] == "occ_1"
    assert service.summaries("pub_1")["paper"][0] == "A summary"
    assert service.analysis("pub_1", "topic")[0]["kind"] == "topic"


def test_sql_reports_truncation_when_more_rows_exist(tmp_path: Path) -> None:
    service = _corpus(tmp_path / "corpus.duckdb")
    result = service.sql("SELECT * FROM range(3) AS t(value)", max_rows=2)
    assert result["rows"] == [{"value": 0}, {"value": 1}]
    assert result["truncated"] is True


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

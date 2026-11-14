from __future__ import annotations

from pathlib import Path

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.engine import execute
from paperclaw_mcp.query import AGENT_VIEWS, QueryService


def _pub(con, pid: str, state: str, title: str, authors: str = '["Ann Able", "Bob Baker"]', year: int = 2020) -> None:
    con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                "VALUES (?, ?, ?, ?, ?, ?, '{}')", [pid, "rev_" + pid, title, authors, year, state])


def _service(path: Path) -> QueryService:
    store = CorpusStore(path)
    with store._connection() as con:
        _pub(con, "pub_a", "legacy_stub", "Alpha")
        _pub(con, "pub_b", "finalized", "Alpha again")
        _pub(con, "pub_c", "ready", "Gamma", '[]')
        _pub(con, "pub_gone", "retired", "Retired")
        con.execute("INSERT INTO publication_relations(publication_id, related_publication_id, kind) VALUES ('pub_a', 'pub_b', 'same_work')")
        con.execute("INSERT INTO document_summaries(publication_id, summary, evidence, status, provenance, revision_id) SELECT 'pub_a', 'sum', '[]', 'complete', '{}', representative_revision_id FROM publications WHERE publication_id = 'pub_a'")
        con.execute("INSERT INTO sections(section_id, publication_id, ordinal, heading, provenance, revision_id) VALUES ('s1', 'pub_a', 1, 'Intro', '{}', (SELECT representative_revision_id FROM publications WHERE publication_id = 'pub_a'))")
        con.execute("INSERT INTO section_summaries(section_id, summary, evidence, status, provenance, revision_id) VALUES ('s1', 'intro sum', '[]', 'complete', '{}', (SELECT representative_revision_id FROM publications WHERE publication_id = 'pub_a'))")
        con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES ('ref_1', 'pub_a', 'r1', 'Gamma 2020', '{}', NULL, 'ok', '{}', (SELECT representative_revision_id FROM publications WHERE publication_id = 'pub_a'))")
        con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                    "VALUES ('l1', 'ref_1', 'pub_c', 'doi', 'auto', 'exact', 'accepted')")
    return QueryService(path)


def _cols(service: QueryService, view: str) -> list[str]:
    return service.sql(f"SELECT * FROM {view} LIMIT 1")["columns"]


def test_views_answer_with_documented_columns(tmp_path: Path) -> None:
    s = _service(tmp_path / "c.duckdb")
    assert _cols(s, "papers") == ["publication_id", "work_id", "year", "first_author", "authors", "n_authors", "title", "venue",
                                  "abstract", "doi", "state", "source", "representative_revision_id"]
    assert _cols(s, "refs") == ["publication_id", "reference_id", "target_id", "method", "printed_text"]
    assert s.sql("SELECT * FROM refs")["rows"] == [["pub_a", "ref_1", "pub_c", "doi", "Gamma 2020"]]
    assert _cols(s, "cites") == ["citing_id", "cited_id", "source", "n_occurrences"]
    assert _cols(s, "lines") == ["publication_id", "revision_id", "line_no", "text"]
    assert s.sql("SELECT publication_id, scope, section_id, summary FROM summaries_all ORDER BY scope")["rows"] == [
        ["pub_a", "paper", None, "sum"], ["pub_a", "section", "s1", "intro sum"]]
    assert _cols(s, "summaries_all") == ["publication_id", "scope", "section_id", "level", "heading", "summary"]
    row = s.sql("SELECT first_author, n_authors, source FROM papers WHERE publication_id = 'pub_c'")["rows"]
    assert row == [[None, 0, "pipeline"]]


def test_retired_hidden_and_work_id_representative(tmp_path: Path) -> None:
    s = _service(tmp_path / "c.duckdb")
    rows = dict(s.sql("SELECT publication_id, work_id FROM papers")["rows"])
    assert "pub_gone" not in rows
    assert rows["pub_a"] == rows["pub_b"] == "pub_b"  # finalized outranks legacy_stub
    assert rows["pub_c"] == "pub_c"
    assert s.sql("SELECT count(*) FROM papers WHERE publication_id = work_id")["rows"] == [[2]]


def test_hint_and_default_schema_start_with_views(tmp_path: Path) -> None:
    s = _service(tmp_path / "c.duckdb")
    try:
        s.sql("SELECT first_author FROM publications")
    except ValueError as exc:
        assert "papers" in str(exc)
    else:
        raise AssertionError("expected a binder error")
    # `schema` lists the agent views first (kind, name, n_cols, columns), then other views, then tables
    out, ok = execute("schema", None, s)
    lines = out.splitlines()
    assert ok and lines[0] == "kind\tname\tn_cols\tcolumns"
    assert [ln.split("\t")[:2] for ln in lines[1:6]] == [["agent view", v] for v in AGENT_VIEWS]
    assert lines[-1].startswith("# start with the agent views; schema NAME")
    out, ok = execute("schema papers", None, s)
    assert ok and out.splitlines()[0] == "kind\ttable\tcolumn\ttype"
    assert "\tpapers\tfirst_author\tVARCHAR" in out
    out, ok = execute("schema nope", None, s)
    assert not ok and "unknown table or view: nope" in out and "papers, lines, refs, cites, summaries_all" in out

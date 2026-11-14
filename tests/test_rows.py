from __future__ import annotations

from paperclaw_mcp import rows
from query_helpers import FakeService


def test_cell_normalises_nested():
    assert rows.cell(3) == 3 and rows.cell(None) is None and rows.cell("x") == "x"
    assert rows.cell({"a": [1]}) == '{"a":[1]}'


def test_search_rows_shape_and_truncation():
    t = rows.search_rows(FakeService().search("x"))
    assert t.columns == ["id", "year", "title"] and t.rows == [["p1", 2020, "A\ttitle\nwrapped"]] and t.notes == []
    cols, rs, notes = rows.sql_rows({"columns": ["a"], "rows": [{"a": 1}], "total": 5, "truncated": True})[:3]
    assert rs == [[1]] and notes == ["truncated: 4 rows cut, showing 1 of 5 rows"]


def test_cited_by_plain_and_contexts():
    svc = FakeService()
    t = rows.cited_by_rows(svc.cited_by("T"), "T")
    assert len(t.columns) == 10 and t.rows[0][0] == "c1" and t.rows[0][8] == "contests" and t.info
    t = rows.cited_by_rows(svc.cited_by("T", include_contexts=True), "T", contexts=True)
    assert t.rows[0][:5] == ["c1", "T", "o1", "background", "contests"] and t.rows[0][-1] == "line1\nline2"
    assert all(len(r) == len(t.columns) for r in t.rows)
    t = rows.cited_by_rows(svc.cited_by("T", include_contexts=True), "T", contexts=True, with_contexts_only=True)
    assert [r[0] for r in t.rows] == ["c1"]


def test_cited_by_truncated_note():
    t = rows.cited_by_rows({"citing": [], "total": 9, "truncated": True}, "T", offset=3)
    assert t.notes == ["0 of 9 shown; use --offset 3 for more"]


def test_publication_citations_refs_summaries_analysis_schema():
    pub = rows.publication_rows(FakeService().publication("p"))
    assert pub.rows[0][4] == "A B; C D" and pub.rows[0][-1] == "T"
    occ = [{"occurrence_id": "o", "references": [{"reference_id": "r", "target_publication_id": "t"}, {}], "purpose": "p"}]
    c = rows.citations_rows(occ)
    assert len(c.rows) == 2 and c.rows[0][:4] == ["o", "r", "t", "p"]
    refs = [{"reference_id": "r", "link": {"publication_id": "t", "method": "m"}, "printed_text": "pt",
             "contexts": [{"occurrence_id": "o", "purpose": "b"}, {"purpose": "a"}]}]
    assert rows.references_rows(refs).rows == [["r", "t", "m", 2, "a,b", "", "pt"]]
    assert len(rows.references_rows(refs, contexts=True).rows) == 2
    s = rows.summaries_rows({"paper": {"status": "ok", "summary": "S"}, "sections": [{"section_id": "1", "heading": "H"}]})
    assert [r[0] for r in s.rows] == ["paper", "section"]
    a = rows.analysis_rows([{"record_id": "x", "kind": "k", "status": "s", "payload": {"a": 1}}])
    assert a.rows == [["x", "k", "s", {"a": 1}]]
    schema = {"tables": [{"name": "t", "columns": [{"name": "c", "type": "INT"}]}], "views": []}
    assert rows.schema_rows(schema).rows == [["table", "t", 1, "c"]]
    assert rows.schema_rows(schema, names=["t"]).rows == [["table", "t", "c", "INT"]]

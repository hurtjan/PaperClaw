import pytest

from paperclaw_mcp import chain as C
from paperclaw_mcp import chain_graph as G
from paperclaw_mcp.chain import ChainError, apply_chain
from test_citation_contexts import _finalized

PUB = ("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
       "VALUES (?, ?, ?, '[\"Ada Lovelace\"]', ?, 'ready', '{}')")
LINK = ("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
        "VALUES (?, ?, ?, 'doi', 'auto', 'exact', 'accepted')")


@pytest.fixture()
def svc(tmp_path):
    G.register_graph_steps()
    service = _finalized(tmp_path)          # pub_rev_1 cites ref_1
    with service.store._connection() as con:
        for pid, y in (("pub_target", 2020), ("pub_t2", 2019)):
            con.execute(PUB, [pid, f"rev_{pid}", f"Title {pid}", y])
        con.execute(LINK, ["l1", "ref_1", "pub_target"])
        con.execute(PUB, ["pub_citer_2", "rev_c2", "Citer 2", 2021])
        for ref, tgt in (("ref_c2a", "pub_target"), ("ref_c2b", "pub_t2")):
            con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES (?, 'pub_citer_2', ?, NULL, '{}', NULL, 'indexed', '{}', (SELECT representative_revision_id FROM publications WHERE publication_id = 'pub_citer_2'))", [ref, 'bib_' + ref])
            con.execute(LINK, [f"l_{ref}", ref, tgt])
    return service


def run(chain, svc, cols=("id",), rows=(("pub_target",), ("pub_t2",))):
    return apply_chain(chain, list(cols), [list(r) for r in rows], svc)


def test_refs(svc):
    cols, rows = run("refs('id')", svc, rows=[["pub_rev_1"]])
    assert cols[0] == "from_id" and "target_id" in cols
    assert rows[0][0] == "pub_rev_1" and rows[0][cols.index("target_id")] == "pub_target"
    cols, rows = run("refs('id', 'contexts')", svc, rows=[["pub_rev_1"]])
    assert rows[0][cols.index("purpose")] == "method"


def test_cited_by_and_flags(svc):
    cols, rows = run("cited_by('id')", svc)
    assert cols[:2] == ["from_id", "citing_id"]
    assert {(r[0], r[1]) for r in rows} == {("pub_target", "pub_rev_1"), ("pub_target", "pub_citer_2"),
                                           ("pub_t2", "pub_citer_2")}
    cols, rows = run("cited_by('id', 'contexts', 'printed')", svc, rows=[["pub_target"]])
    assert "claim" in cols and rows[0][cols.index("target_id")] == "pub_target"
    with pytest.raises(ChainError, match="option"):
        run("cited_by('id', 'bogus')", svc)


def test_shared_citer_recipe(svc):
    cols, rows = run("cited_by('id').count_by('citing_id').where(r.n >= 2)", svc)
    assert rows == [["pub_citer_2", 2]]
    cols, rows = run("cited_by('id').count_by('citing_id').where(r.n >= 2).pub('citing_id').cols('citing_id', 'title')", svc,)
    assert rows == [["pub_citer_2", "Citer 2"]]


def test_pub_join_and_unknown(svc):
    cols, rows = run("pub('id')", svc, rows=[["pub_target"], ["nope"], [None]])
    assert cols == ["id", "year", "state", "first_author", "title"]
    assert rows[0][1:] == [2020, "ready", "Ada Lovelace", "Title pub_target"]
    assert rows[1][1:] == [None] * 4 and rows[2][1:] == [None] * 4
    cols, _ = run("cited_by('id').pub('citing_id')", svc)
    assert "pub_year" in cols and "pub_title" in cols


def test_related_rank(svc):
    cols, rows = run("related('id')", svc)
    assert cols and isinstance(rows, list)
    cols, rows = run("rank('id', 'reverse')", svc)
    assert isinstance(rows, list)


def test_errors(svc):
    with pytest.raises(ChainError, match="Columns"):
        run("refs('nope')", svc)
    with pytest.raises(ChainError, match="id column"):
        run("refs()", svc)
    with pytest.raises(ChainError, match="corpus connection"):
        apply_chain("refs('id')", ["id"], [["x"]])


def test_caps(svc, monkeypatch):
    many = [[f"p{i}"] for i in range(51)]
    with pytest.raises(ChainError, match=r"max 50.*\[:50\]"):
        run("cited_by('id')", svc, rows=many)
    run("cited_by('id')", svc, rows=many[:50])
    monkeypatch.setattr(G, "MAX_OUT_ROWS", 1)
    with pytest.raises(ChainError, match="more than"):
        run("cited_by('id')", svc)
    monkeypatch.setattr(G, "STEP_BUDGET", -1.0)
    with pytest.raises(ChainError, match="too long"):
        run("pub('id')", svc)


def test_intermediate_row_cap(monkeypatch):
    monkeypatch.setattr(C, "MAX_ROWS", 3)
    with pytest.raises(ChainError, match="intermediate"):
        apply_chain("head(2)", ["a"], [[i] for i in range(4)])
    assert apply_chain("head(2)", ["a"], [[i] for i in range(3)])[1] == [[0], [1]]


def test_register_idempotent():
    G.register_graph_steps(); G.register_graph_steps()
    assert {"refs", "cited_by", "pub", "related", "rank"} <= set(C.STEPS)

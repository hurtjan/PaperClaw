from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.query import QueryService


def _build(path: Path) -> QueryService:
    store = CorpusStore(path)
    with store._connection() as con:
        # A,B,C ready; S is an s2 stub; D is isolated-ish dangling target
        for pid, state in (("A", "ready"), ("B", "ready"), ("C", "ready"), ("D", "ready"), ("S", "s2_stub")):
            con.execute(
                "INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                f"VALUES ('{pid}', 'rev_{pid}', 'T{pid}', '[\"{pid} Author\"]', 2020, '{state}', '{{}}')")
        con.execute("DROP VIEW IF EXISTS citation_edges")
        con.execute("CREATE TABLE citation_edges (citing_publication_id VARCHAR, cited_publication_id VARCHAR, source VARCHAR)")
        # printed: A->B, A->C, B->C ; s2: S->C, S->D (C and D dangling; A->B twice must dedupe)
        for a, b, src in (("A", "B", "printed"), ("A", "B", "printed"), ("A", "C", "printed"),
                          ("B", "C", "printed"), ("S", "C", "s2"), ("S", "D", "s2")):
            con.execute(f"INSERT INTO citation_edges VALUES ('{a}', '{b}', '{src}')")
    return QueryService(path)


@pytest.fixture
def svc(tmp_path: Path) -> QueryService:
    return _build(tmp_path / "corpus.duckdb")


def _scores(res):
    c = res["columns"]
    return {r[c.index("id")]: r[c.index("score")] for r in res["rows"]}


def test_global_sums_to_one_and_dangling(svc):
    res = svc.rank()
    s = _scores(res)
    assert res["converged"] and res["nodes"] == 5 and res["edges"] == 5
    assert sum(s.values()) == pytest.approx(1.0, abs=1e-6)
    assert max(s, key=s.get) == "C"
    assert s["C"] > s["B"] > s["A"]


def test_seed_personalization_and_exclusion(svc):
    res = svc.rank(seeds=["A"])
    s = _scores(res)
    assert "A" not in s
    full = svc.rank(seeds=["A"], exclude_seeds=False)
    assert sum(_scores(full).values()) == pytest.approx(1.0, abs=1e-6)
    multi = _scores(svc.rank(seeds=["A", "S"], exclude_seeds=False))
    assert multi["S"] > 0.07 and multi["D"] > 0
    assert "D" not in _scores(svc.rank(seeds=["A"], exclude_seeds=False))


def test_reverse(svc):
    s = _scores(svc.rank(reverse=True))
    assert s["A"] > s["C"] and s["S"] > s["D"]


def test_include_s2_off(svc):
    res = svc.rank(include_s2=False)
    assert res["nodes"] == 3 and res["edges"] == 3
    assert "S" not in _scores(res)
    c = res["columns"]
    row = next(r for r in svc.rank()["rows"] if r[1] == "C")
    assert row[c.index("in_printed")] == 2 and row[c.index("in_s2")] == 1


def test_states_filter(svc):
    res = svc.rank(states=["s2_stub"])
    assert [r[1] for r in res["rows"]] == ["S"]
    assert res["rows"][0][0] == 1


def test_related(svc):
    c = svc.related(["B", "D"], "cocited")
    ids = {r[1]: r for r in c["rows"]}
    # citers of B or D: A (B), S (D); A also cites C, S also cites C -> C shared by 2, seeds both
    assert ids["C"][2] == 2 and ids["C"][3] == ["B", "D"]
    assert "B" not in ids
    k = svc.related(["B", "S"], "coupling")
    ids = {r[1]: r for r in k["rows"]}
    # B cites C, S cites C and D; A cites B,C -> shares C with seeds B,S
    assert ids["A"][2] == 1 and ids["A"][3] == ["B", "S"]
    assert svc.related(["B"], "coupling", include_s2=False)["source"] == "printed"


def test_unknown_seed_error(svc):
    with pytest.raises(ValueError, match="nope"):
        svc.rank(seeds=["A", "nope"])
    with pytest.raises(ValueError, match="nope"):
        svc.related(["nope"])


def test_sparse_seed_converges_and_no_zero_rows(svc):
    res = svc.rank(seeds=["D"], exclude_seeds=False)  # D has no out edges, one citer
    assert res["converged"]
    assert all(r[2] > 0 for r in res["rows"])
    iso = svc.rank(seeds=["D"], states=["s2_stub"])
    assert iso["rows"] == [] and iso["total"] == 0
    rev = svc.rank(seeds=["C"], reverse=True, states=["s2_stub"])
    assert [r[1] for r in rev["rows"]] == ["S"]

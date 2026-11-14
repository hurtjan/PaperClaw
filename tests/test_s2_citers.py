"""S2 citers as graph nodes: identification rows, s2_stub publications, rematch, cited_by, views."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import add_reference_link, check_link_invariants
from paperclaw_mcp.query import QueryService

from s2_helpers import body, make_service, paper, seed


def _citing(pid, title, year, author, doi=None):
    return {"citingPaper": {"paperId": pid, "title": title, "year": year, "authors": [{"name": author}],
                            "externalIds": {"DOI": doi} if doi else {}}}


def _service(tmp_path, data, count=3, extra_seeds=None):
    """pub_a (S2A) cites-list ``data``; optional {other seed: (s2 id, data)} for pub_b."""
    seeds = {"DOI:10.1001/a": ("S2A", data)}

    def handler(request):
        url = request.full_url
        if "/paper/batch" in url:
            ids = body(request)["ids"]
            return [paper("S2A", "Alpha Study of Things", doi="10.1001/a", count=count) if i in ("DOI:10.1001/a", "S2A") else
                    (paper("S2B", "Beta Methods Paper", year=2019, count=count) if i == "S2B" else None) for i in ids]
        if "/search/match" in url:
            return {"data": [{**paper("S2B", "Beta Methods Paper", year=2019, author="K Jones"), "matchScore": 200.0}]}
        if "/citations" in url:
            sid = url.split("/paper/")[1].split("/")[0]
            return {"data": (extra_seeds or {}).get(sid, data) if sid != "S2A" else data}
        return 404

    return make_service(tmp_path, handler)


def _rows(store, sql):
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_forward_identifies_existing_and_creates_one_stub_reused_across_seeds(tmp_path: Path) -> None:
    store = seed(tmp_path)
    data = [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee", "10.1001/c"), _citing("S2X", "Outside Paper", 2023, "Zed Quux")]
    service, _ = _service(tmp_path, data, extra_seeds={"S2B": data})
    result = service.run("forward", ids=["pub_a", "pub_b"])
    assert result["citers"]["stubs_created"] == 1 and result["citers"]["to_existing"] == 1
    links = _rows(store, "SELECT s2_id, publication_id, method, confidence, status, origin FROM s2_citer_links ORDER BY s2_id")
    assert links == [("S2C", "pub_c", "doi", "exact", "accepted", "s2"), ("S2X", "s2_S2X", "stub", "exact", "accepted", "s2")]
    assert _rows(store, "SELECT count(*) FROM publications WHERE state = 's2_stub'") == [(1,)]
    assert _rows(store, "SELECT count(*) FROM bibliography_references WHERE publication_id = 's2_S2X'") == [(0,)]
    # one node, edges to both seeds
    edges = _rows(store, "SELECT cited_publication_id, source FROM citation_edges WHERE citing_publication_id = 's2_S2X' ORDER BY 1")
    assert edges == [("pub_a", "s2"), ("pub_b", "s2")]
    assert _rows(store, "SELECT citer, n_seeds FROM s2_citer_overlap WHERE n_seeds >= 2 ORDER BY citer") == [("pub_c", 2), ("s2_S2X", 2)]
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        assert check_link_invariants(con) == {}
    finally:
        con.close()
    again = service.run("rematch")
    assert again["citers"]["identified"] == 0 and again["citers"]["unchanged"] == 2
    assert again["summary"]["s2_to_stub"] == 2 and again["summary"]["stub_citers_ge2_seeds"] == 1


def test_graph_skips_s2_edge_where_printed_edge_exists_and_cited_by_splits(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:
        add_reference_link(con, reference_id="ref_c1", publication_id="pub_a", method="manual", origin="manual")
        con.execute("INSERT INTO citation_occurrences VALUES ('occ_1', 'pub_c', 'rev_pub_c', '(1)', '[]', 0, 3, NULL, 'resolved', '{}')")
        con.execute("INSERT INTO occurrence_references VALUES ('occ_1', 'ref_c1', 'b1', 'resolved')")
    data = [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee", "10.1001/c"), _citing("S2X", "Outside Paper", 2023, "Zed Quux")]
    service, _ = _service(tmp_path, data)
    service.run("forward", ids=["pub_a"])
    assert _rows(store, "SELECT DISTINCT citing_publication_id, source FROM citation_edges WHERE cited_publication_id = 'pub_a' ORDER BY 1") == [
        ("pub_c", "printed"), ("s2_S2X", "s2")]
    query = QueryService(store.path)
    result = query.cited_by("pub_a")
    assert (result["total"], result["total_printed"], result["total_s2_only"]) == (2, 1, 1)
    assert [(r["citing_publication_id"], r["source"]) for r in result["citing"]] == [("pub_c", "printed"), ("s2_S2X", "s2")]
    assert result["citing"][1]["state"] == "s2_stub" and result["citing"][1]["confidence"] == "exact"
    assert query.cited_by("pub_a", include_s2=False)["total"] == 1
    page = query.cited_by("pub_a", limit=1, offset=1)
    assert [r["citing_publication_id"] for r in page["citing"]] == ["s2_S2X"] and page["truncated"] is False
    assert query.cited_by("pub_a", limit=1)["truncated"] is True
    assert query.publication("s2_S2X")["s2_cites"] == [{"cited_publication_id": "pub_a", "title": "Alpha Study of Things", "year": 2020, "source": "s2"}]
    assert "s2_cites" not in query.publication("pub_c")
    names = {t["name"] for t in query.schema()["tables"]}
    assert "s2_citer_links" in names
    assert {v["name"] for v in query.schema()["views"]} >= {"citation_edges", "s2_citer_overlap"}


def test_rematch_supersedes_stub_when_the_real_paper_is_ingested_and_hides_the_stub(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, _ = _service(tmp_path, [_citing("S2X", "Outside Paper", 2023, "Zed Quux")])
    service.run("forward", ids=["pub_a"])
    query = QueryService(store.path)
    assert query.search("Outside")["total"] == 1
    with store._connection() as con:  # the real paper shows up later (different author spelling, no DOI)
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES ('pub_x', 'rev_x', 'Outside Paper', CAST(? AS JSON), 2023, 'x', '{}', current_timestamp, current_timestamp)",
                    [json.dumps(["Quux, Z."])])
        corpus_module.write_publication_keys(con, "pub_x", "Outside Paper", ["Quux, Z."], 2023)
    result = service.run("rematch")
    assert result["citers"]["superseded"] == 1 and result["citers"]["to_existing"] == 1
    rows = _rows(store, "SELECT publication_id, method, confidence, status, supersedes IS NOT NULL FROM s2_citer_links ORDER BY created_at, status DESC")
    assert sorted(rows) == [("pub_x", "title_author_year", "probable", "accepted", True), ("s2_S2X", "stub", "exact", "superseded", False)]
    assert _rows(store, "SELECT citing_publication_id FROM citation_edges WHERE source = 's2'") == [("pub_x",)]
    assert [r[0] for r in query.search("Outside")["rows"]] == ["pub_x"]  # the edge-less stub is hidden
    assert _rows(store, "SELECT state FROM publications WHERE publication_id = 's2_S2X'") == [("s2_stub",)]  # never edited
    assert service.run("rematch")["citers"]["superseded"] == 0  # stable
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        assert check_link_invariants(con) == {}
    finally:
        con.close()


def test_unresolvable_citers_are_counted_and_the_skip_rule_uses_them(tmp_path: Path) -> None:
    store = seed(tmp_path)
    data = [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee"), {"citingPaper": {"paperId": None, "title": "No id"}}]
    service, fake = _service(tmp_path, data, count=2)
    assert service.run("forward", ids=["pub_a"])["new_citing"] == 1
    assert _rows(store, "SELECT citing_unresolvable FROM s2_records WHERE subject_id = 'pub_a'") == [(1,)]
    before = len(fake.requests)
    assert service.run("forward", ids=["pub_a"])["new_citing"] == 0
    assert not [p for p in fake.paths()[before:] if "/citations" in p]  # count 2 == 1 stored + 1 unresolvable
    service.run("resolve", ids=["pub_a"], force=True)  # a re-resolve keeps the stored count
    assert _rows(store, "SELECT citing_unresolvable FROM s2_records WHERE subject_id = 'pub_a'") == [(1,)]


def test_two_seeds_with_one_s2_id_are_reported(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:
        for pid in ("pub_a", "pub_b"):
            con.execute("INSERT INTO s2_records(subject_kind, subject_id, s2_id, status) VALUES ('publication', ?, 'S2A', 'found')", [pid])
    service, _ = _service(tmp_path, [])
    assert service.run("rematch")["duplicate_seeds"] == [{"s2_id": "S2A", "publication_ids": ["pub_a", "pub_b"]}]


def test_v5_database_migrates_additively_to_v6(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:
        con.execute("DROP VIEW s2_citer_overlap")
        con.execute("DROP VIEW citation_edges")
        con.execute(next(x for x in corpus_module._SCHEMA_V2 if x.lstrip().startswith("CREATE OR REPLACE VIEW citation_edges")))  # the v5 form
        con.execute("DROP TABLE s2_citer_links")
        con.execute("DROP INDEX s2_records_s2_id")
        con.execute("ALTER TABLE s2_records DROP COLUMN citing_unresolvable")
        con.execute("DELETE FROM corpus_schema WHERE version >= 6")
        con.execute("INSERT INTO s2_citing(cited_publication_id, s2_id, title) VALUES ('pub_a', 'S2Q', 'Quiet Paper')")
    service, _ = _service(tmp_path, [])
    assert service.run("rematch")["citers"]["stubs_created"] == 1
    assert _rows(store, "SELECT max(version) FROM corpus_schema") == [(8,)]
    assert _rows(store, "SELECT source, cited_publication_id FROM citation_edges") == [("s2", "pub_a")]
    assert _rows(store, "SELECT count(*) FROM publications WHERE title = 'Quiet Paper'") == [(1,)]


def test_s2_edge_is_excluded_by_a_printed_reference_link_without_an_in_text_occurrence(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:  # pub_c's bibliography links to the seed, but nothing cites it in text
        add_reference_link(con, reference_id="ref_c1", publication_id="pub_a", method="manual", origin="manual")
    data = [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee", "10.1001/c"), _citing("S2X", "Outside Paper", 2023, "Zed Quux")]
    service, _ = _service(tmp_path, data)
    service.run("forward", ids=["pub_a"])
    assert _rows(store, "SELECT citing_publication_id, source FROM citation_edges WHERE cited_publication_id = 'pub_a' AND citing_publication_id = 'pub_c'") == [("pub_c", "s2")]
    assert _rows(store, "SELECT DISTINCT citing_publication_id, source FROM citation_edges WHERE cited_publication_id = 'pub_a' ORDER BY 1") == [("pub_c", "s2"), ("s2_S2X", "s2")]
    result = QueryService(store.path).cited_by("pub_a")
    printed = [(r["citing_publication_id"], r["source"]) for r in result["citing"] if r["citing_publication_id"] == "pub_c"]
    print("cited_by pub_c rows:", printed, "total:", result["total"], "total_printed:", result["total_printed"], "total_s2_only:", result["total_s2_only"])
    assert printed == [("pub_c", "printed")]
    assert (result["total"], result["total_printed"], result["total_s2_only"]) == (2, 1, 1)

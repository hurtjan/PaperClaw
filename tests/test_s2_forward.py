from __future__ import annotations

import duckdb
from pathlib import Path

from paperclaw_mcp.corpus import check_link_invariants
from paperclaw_mcp.query import QueryService

from s2_helpers import body, make_service, paper, seed


def _citing(pid, title, year, author, doi=None):
    return {"citingPaper": {"paperId": pid, "title": title, "year": year, "authors": [{"name": author}],
                            "externalIds": {"DOI": doi} if doi else {}}}


def _handler(pages):
    def handler(request):
        url = request.full_url
        if "/paper/batch" in url:
            return [paper("S2A", "Alpha Study of Things", doi="10.1001/a") if i == "DOI:10.1001/a" else None for i in body(request)["ids"]]
        if "/citations" in url:
            offset = int(url.split("offset=")[1].split("&")[0])
            return pages[offset]
        return 404
    return handler


PAGES = {
    0: {"next": 2, "data": [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee", "10.1001/c")]},
    2: {"data": [_citing("S2X", "Outside Paper", 2023, "Zed Quux")]},
}


def test_forward_stores_citing_and_links_with_origin_s2(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, fake = make_service(tmp_path, _handler(PAGES))
    result = service.run("forward", ids=["pub_a"])
    assert result["new_citing"] == 2 and result["links"]["created"] == 1
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        assert con.execute("SELECT count(*) FROM s2_citing WHERE cited_publication_id = 'pub_a'").fetchone()[0] == 2
        link = con.execute("SELECT reference_id, publication_id, origin, method, confidence, status FROM reference_links").fetchall()
        assert link == [("ref_c1", "pub_a", "s2", "title_author_year", "probable", "accepted")]
        assert con.execute("SELECT count(*) FROM publications").fetchone()[0] == 4  # S2X became one s2_stub
        assert con.execute("SELECT id FROM (SELECT publication_id AS id FROM publications WHERE state = 's2_stub')").fetchall() == [("s2_S2X",)]
        assert check_link_invariants(con) == {}
    finally:
        con.close()
    # stored count (3) != stored rows (2): rerun fetches every page, nothing new
    before = len(fake.requests)
    again = service.run("forward", ids=["pub_a"])
    assert again["new_citing"] == 0 and again["links"]["created"] == 0
    assert len([p for p in fake.paths()[before:] if "/citations" in p]) == 2
    forced = service.run("forward", ids=["pub_a"], force=True)
    assert forced["new_citing"] == 0


def test_forward_never_overrides_an_existing_link(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:
        from paperclaw_mcp.corpus import add_reference_link
        add_reference_link(con, reference_id="ref_c1", publication_id="pub_b", method="manual", origin="manual")
    service, _ = make_service(tmp_path, _handler(PAGES))
    assert service.run("forward", ids=["pub_a"])["links"]["created"] == 0


def test_forward_contradicting_year_blocks_title_link(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with store._connection() as con:
        con.execute("UPDATE reference_keys SET year = 2000 WHERE reference_id = 'ref_c1'")
    service, _ = make_service(tmp_path, _handler(PAGES))
    assert service.run("forward", ids=["pub_a"])["links"]["created"] == 0


def test_query_exposes_stored_s2_rows_compactly(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, _ = make_service(tmp_path, _handler(PAGES))
    service.run("forward", ids=["pub_a"])
    query = QueryService(store.path)
    external = query.publication("pub_a")["external"]
    assert external["s2"]["s2_id"] == "S2A" and external["s2"]["citation_count"] == 3
    assert external["citing"] == {"total": 2, "in_corpus": 1, "stubs": 1, "unidentified": 0}
    assert query.cited_by("pub_a")["external"] == external
    assert query.publication("s2_S2X")["authors"] == ["Zed Quux"]
    assert "external" not in query.publication("pub_b")


def test_forward_finds_new_citing_behind_a_known_page_and_skips_when_count_matches(tmp_path: Path) -> None:
    store = seed(tmp_path)
    state = {"count": 1, "pages": {0: {"next": 1, "data": [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee")]},
                                   1: {"data": []}}}

    def handler(request):
        url = request.full_url
        if "/paper/batch" in url:
            return [paper("S2A", "Alpha Study of Things", doi="10.1001/a", count=state["count"]) for _ in body(request)["ids"]]
        if "/citations" in url:
            return state["pages"][int(url.split("offset=")[1].split("&")[0])]
        return 404

    service, fake = make_service(tmp_path, handler)
    assert service.run("forward", ids=["pub_a"])["new_citing"] == 1
    before = len(fake.requests)
    assert service.run("forward", ids=["pub_a"])["new_citing"] == 0  # count matches: no citations call
    assert not [p for p in fake.paths()[before:] if "/citations" in p]
    state["count"] = 2  # known page 1, new paper only on page 2
    state["pages"] = {0: {"next": 1, "data": [_citing("S2C", "Gamma Citing Work", 2022, "Pat Lee")]},
                      1: {"data": [_citing("S2N", "Newer Citing Work", 2024, "Ann Roe")]}}
    assert service.run("forward", ids=["pub_a"])["new_citing"] == 1
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        assert con.execute("SELECT count(*) FROM s2_citing WHERE cited_publication_id = 'pub_a'").fetchone()[0] == 2
    finally:
        con.close()

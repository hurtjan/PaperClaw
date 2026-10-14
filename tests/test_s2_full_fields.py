"""Schema v7: everything S2 returns is stored (raw + typed), stubs get s2_records rows, refresh mode."""
from __future__ import annotations

from s2_helpers import body, make_service, seed

from paperclaw_mcp.query import QueryService

FULL = {"venue": "J Test", "publicationDate": "2023-05-01", "publicationTypes": ["JournalArticle"],
        "fieldsOfStudy": ["Economics"], "referenceCount": 40, "isOpenAccess": True, "abstract": "An abstract.",
        "url": "https://www.semanticscholar.org/paper/S2X", "openAccessPdf": {"url": "https://x.org/s2x.pdf", "status": "GREEN"},
        "citationCount": 7, "externalIds": {"DOI": "10.9/x", "ArXiv": "2301.1"}}


def _citer() -> dict:
    return {"citingPaper": {"paperId": "S2X", "title": "Outside Paper", "year": 2023, "authors": [{"name": "Zed Quux"}], **FULL}}


def _handler(request):
    url = request.full_url
    if "/paper/batch" in url:
        out = []
        for i in body(request)["ids"]:
            if i in ("DOI:10.1001/a", "S2A"):
                out.append({"paperId": "S2A", "title": "Alpha Study of Things", "year": 2020, "authors": [{"name": "J Smith"}],
                            "externalIds": {"DOI": "10.1001/a"}, "citationCount": 1, "venue": "V"})
            elif i == "S2X":
                out.append({"paperId": "S2X", "title": "Outside Paper", "year": 2023, "authors": [{"name": "Zed Quux"}], **FULL, "citationCount": 9})
            else:
                out.append(None)
        return out
    if "/citations" in url:
        return {"data": [_citer()]}
    return 404


def test_everything_is_stored_stub_gets_record_and_refresh_updates(tmp_path):
    store = seed(tmp_path)
    service, fake = make_service(tmp_path, _handler)
    service.run("forward", ids=["pub_a"])
    con = store._open_read()
    try:
        cit = con.execute("SELECT oa_pdf_url, venue, publication_types, reference_count, abstract, CAST(raw AS VARCHAR), CAST(external_ids AS VARCHAR) "
                          "FROM s2_citing WHERE s2_id = 'S2X'").fetchone()
        stub = con.execute("SELECT s2_id, status, match_method, oa_pdf_url, is_open_access, oa_status, venue FROM s2_records "
                           "WHERE subject_kind = 'publication' AND subject_id = 's2_S2X'").fetchone()
        seed_row = con.execute("SELECT venue, CAST(raw AS VARCHAR) FROM s2_records WHERE subject_id = 'pub_a'").fetchone()
    finally:
        con.close()
    assert cit[0] == "https://x.org/s2x.pdf" and cit[1] == "J Test" and cit[3] == 40 and cit[4] == "An abstract."
    assert "JournalArticle" in cit[2] and "S2X" in cit[5] and "ArXiv" in cit[6]
    assert stub == ("S2X", "found", None, "https://x.org/s2x.pdf", True, "GREEN", "J Test")
    assert seed_row[0] == "V" and "Alpha" in seed_row[1]
    query = QueryService(store.path)
    row = next(r for r in query.cited_by("pub_a")["citing"] if r["citing_publication_id"] == "s2_S2X")
    assert row["oa_pdf_url"] == "https://x.org/s2x.pdf"
    assert query.publication("s2_S2X")["external"]["s2"]["oa_pdf_url"] == "https://x.org/s2x.pdf"
    result = service.run("refresh")
    assert result["requested"] == 2 and result["fetched"] == 2 and result["citing"] == 1
    con = store._open_read()
    try:
        assert con.execute("SELECT citation_count FROM s2_citing WHERE s2_id = 'S2X'").fetchone() == (9,)
        assert con.execute("SELECT citation_count FROM s2_records WHERE subject_id = 's2_S2X'").fetchone() == (9,)
    finally:
        con.close()
    assert service.run("rematch")["citers"]["stub_records"] == 0

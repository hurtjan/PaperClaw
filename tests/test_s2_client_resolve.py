from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp.corpus import request_key, works_agree
from paperclaw_mcp.s2 import S2Client, S2Error

from s2_helpers import FakeS2, body, make_service, paper, seed


def _client(handler, key="k"):
    sleeps: list[float] = []
    fake = FakeS2(handler)
    return S2Client(key, opener=fake, sleep=sleeps.append), fake, sleeps


def test_retries_429_then_succeeds_with_backoff() -> None:
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return 429 if calls["n"] < 3 else [{"paperId": "x"}]

    client, fake, sleeps = _client(handler)
    assert client.batch(["DOI:10.1001/a"], "paperId") == [{"paperId": "x"}]
    assert [s for s in sleeps if s >= 5] == [5.0, 10.0]


def test_gives_up_after_max_retries() -> None:
    client, _, _ = _client(lambda r: 500)
    with pytest.raises(S2Error):
        client.batch(["x"], "paperId")


def test_403_retries_unauthenticated_and_stays_unauthenticated() -> None:
    def handler(request):
        return 403 if request.get_header("X-api-key") else [None]

    client, fake, _ = _client(handler)
    assert client.batch(["a"], "paperId") == [None]
    assert client.api_key is None
    client.batch(["b"], "paperId")
    assert [bool(r.get_header("X-api-key")) for r in fake.requests] == [True, False, False]


def test_403_without_key_is_an_error() -> None:
    client, _, _ = _client(lambda r: 403, key=None)
    with pytest.raises(S2Error):
        client.batch(["a"], "paperId")


def test_batch_chunks_at_500() -> None:
    client, fake, _ = _client(lambda r: [None] * len(body(r)["ids"]))
    assert len(client.batch([f"DOI:{i}" for i in range(1200)], "paperId")) == 1200
    assert [len(body(r)["ids"]) for r in fake.requests] == [500, 500, 200]


def test_search_match_404_is_none() -> None:
    client, _, _ = _client(lambda r: 404)
    assert client.search_match("Nothing", "paperId") is None


def test_works_agree_is_forgiving_but_not_blind() -> None:
    base = {"title": "Alpha Study of Things", "year": 2020, "authors": ["Smith, J."]}
    assert works_agree(base, {"title": "Alpha study of things.", "year": None, "authors": []})
    assert works_agree(base, {"title": "Alpha Study of Things", "year": 2021, "authors": ["John Smith"]})
    assert not works_agree(base, {"title": "Alpha Study of Things", "year": 2025, "authors": ["John Smith"]})
    assert not works_agree(base, {"title": "Alpha Study of Things", "year": 2020, "authors": ["Maria Brown"]})
    assert not works_agree(base, {"title": "Completely other", "year": 2020, "authors": ["John Smith"]})
    assert not works_agree({"title": "", "year": None, "authors": []}, base)


def test_resolve_by_doi_then_title_and_status(tmp_path: Path) -> None:
    seed(tmp_path)

    def handler(request):
        if request.full_url.split("?")[0].endswith("/paper/batch"):
            return [paper("S2A", "Alpha Study of Things", doi="10.1001/a", pdf="http://x/a.pdf") if i == "DOI:10.1001/a" else None
                    for i in body(request)["ids"]]
        title = request.full_url.split("query=")[1].split("&")[0]
        if "Beta" in title:
            return {"data": [{**paper("S2B", "Beta Methods Paper", 2019, author="K Jones"), "matchScore": 80.5}]}
        return {"data": [{**paper("S2G", "Totally Different Gamma", 2022, author="P Lee"), "matchScore": 12}]}

    service, fake = make_service(tmp_path, handler)
    result = service.run("resolve")
    assert result["found"] == 2 and result["not_found"] == 1 and result["by_doi"] == 1 and result["by_title"] == 1
    store = service.store
    found = {r["subject_id"]: r for r in store.s2_found("publication")}
    assert set(found) == {"pub_a", "pub_b"} and found["pub_a"]["oa_pdf_url"] == "http://x/a.pdf"
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        rows = {r[0]: r[1:] for r in con.execute("SELECT subject_id, status, match_method, s2_id, match_score FROM s2_records").fetchall()}
        assert rows["pub_c"][0] == "not_found" and rows["pub_b"][1] == "title"
        # printed data untouched, no new publications
        assert con.execute("SELECT count(*) FROM publications").fetchone()[0] == 3
    finally:
        con.close()
    n = len(fake.requests)
    again = service.run("resolve")  # everything cached
    assert again["requested"] == 0 and len(fake.requests) == n


def test_not_found_cache_invalidated_by_changed_doi(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, fake = make_service(tmp_path, lambda r: [None] * len(body(r)["ids"]) if "batch" in r.full_url else 404)
    service.run("resolve", ids=["pub_b"])
    assert service.run("resolve", ids=["pub_b"])["requested"] == 0  # cached not_found
    from paperclaw_mcp import corpus as c
    with store._connection() as con:  # a DOI is found for pub_b later
        c.write_publication_identifiers(con, "pub_b", {"doi": "10.7007/b"})
    assert service.run("resolve", ids=["pub_b"])["requested"] == 1
    assert service.run("resolve", ids=["pub_b"], force=True)["requested"] == 1


def test_rate_limit_exhaustion_keeps_saved_progress(tmp_path: Path) -> None:
    seed(tmp_path)
    service, _ = make_service(tmp_path, lambda r: 429)
    result = service.run("resolve")
    assert "error" in result and result["found"] == 0


def test_request_key_depends_on_doi_and_title() -> None:
    assert request_key("10.1001/A", "T") == request_key("https://doi.org/10.1001/a", "t")
    assert request_key(None, "T") != request_key("10.1001/a", "T")

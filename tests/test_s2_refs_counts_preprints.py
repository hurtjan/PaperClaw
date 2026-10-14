from __future__ import annotations

from pathlib import Path

import duckdb

from s2_helpers import body, make_service, paper, seed

PDF = b"%PDF-1.7\n" + b"x" * 64


def _routes(pdf: bytes = PDF):
    def handler(request):
        url = request.full_url
        if "/paper/batch" in url:
            ids = body(request)["ids"]
            if "citationCount" in url and "paperId" not in url.split("fields=")[1].split("&")[0]:
                return [{"citationCount": 42} if i in {"S2D", "S2A"} else None for i in ids]
            return [paper("S2D", "Delta Unknown Survey", 2018, "10.9009/delta", "X Wu", 7, "http://pubs.example/d.pdf") if i == "DOI:10.9009/delta" else None for i in ids]
        if url.startswith("http://pubs.example"):
            return pdf
        return 404
    return handler


def test_enrich_refs_stores_records_without_links_or_changes(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, _ = make_service(tmp_path, _routes())
    result = service.run("enrich_refs")
    assert result["kind"] == "reference" and result["by_doi"] == 1
    con = duckdb.connect(str(store.path), read_only=True)
    try:
        assert con.execute("SELECT subject_id, s2_id, oa_pdf_url FROM s2_records WHERE status = 'found'").fetchall() == [
            ("ref_c2", "S2D", "http://pubs.example/d.pdf")]
        assert con.execute("SELECT count(*) FROM reference_links").fetchone()[0] == 0
        assert con.execute("SELECT fields::VARCHAR FROM bibliography_references WHERE reference_id = 'ref_c2'").fetchone()[0].count("S2D") == 0
    finally:
        con.close()


def test_counts_refresh(tmp_path: Path) -> None:
    store = seed(tmp_path)
    service, _ = make_service(tmp_path, _routes())
    service.run("enrich_refs")
    result = service.run("counts")
    assert result["requested"] == 1 and result["updated"] == 1
    assert store.s2_found("reference")[0]["citation_count"] == 42


def test_preprints_go_to_inbox_atomically(tmp_path: Path) -> None:
    seed(tmp_path)
    service, _ = make_service(tmp_path, _routes())
    service.run("enrich_refs")
    result = service.run("preprints", all_=True)
    assert result["downloaded"] == 1
    assert [p.name for p in (tmp_path / "inbox").iterdir()] == ["s2_S2D.pdf"]
    assert (tmp_path / "inbox" / "s2_S2D.pdf").read_bytes() == PDF
    assert not list((tmp_path / "data" / "s2_tmp").iterdir())
    again = service.run("preprints", all_=True)
    assert again["downloaded"] == 0 and again["skipped_existing"] == 1


def test_preprints_reject_non_pdf(tmp_path: Path) -> None:
    seed(tmp_path)
    service, _ = make_service(tmp_path, _routes(b"<html>login</html>"))
    service.run("enrich_refs")
    result = service.run("preprints", all_=True)
    assert result["invalid"] == 1 and result["downloaded"] == 0
    assert not (tmp_path / "inbox").exists() or not list((tmp_path / "inbox").iterdir())


def test_preprints_never_send_the_api_key_to_publishers(tmp_path: Path) -> None:
    seed(tmp_path)
    service, fake = make_service(tmp_path, _routes())
    service.run("enrich_refs")
    service.run("preprints", all_=True)
    pdf_request = [r for r in fake.requests if r.full_url.startswith("http://pubs.example")][0]
    assert pdf_request.get_header("X-api-key") is None


def test_unknown_mode_rejected(tmp_path: Path) -> None:
    import pytest
    seed(tmp_path)
    service, _ = make_service(tmp_path, _routes())
    with pytest.raises(ValueError):
        service.run("everything")


def test_preprints_require_ids_or_all_and_report_per_id(tmp_path: Path) -> None:
    seed(tmp_path)
    service, _ = make_service(tmp_path, _routes())
    service.run("enrich_refs")
    assert service.run("preprints")["error"].startswith("preprints needs ids")
    assert not (tmp_path / "inbox" / "s2_S2D.pdf").exists()
    ref = service.store.s2_found("reference")[0]["subject_id"]
    first = service.run("preprints", ids=[ref, "nope"])
    assert first["ids"] == {ref: "downloaded", "nope": "no_oa_link"}
    assert service.run("preprints", ids=[ref])["ids"] == {ref: "already_in_inbox"}


def test_s2_min_interval_setting(tmp_path: Path, monkeypatch) -> None:
    from paperclaw_mcp.config import Settings
    assert Settings(tmp_path).s2_min_interval == 1.05
    monkeypatch.setenv("PAPERCLAW_S2_MIN_INTERVAL", "2.5")
    assert Settings(tmp_path).s2_min_interval == 2.5

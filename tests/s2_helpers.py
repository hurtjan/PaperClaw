"""Shared fixtures for the S2 tests: a scripted urlopen and a seeded corpus (no network)."""
from __future__ import annotations

import io
import json
import urllib.error
from pathlib import Path
from typing import Any, Callable

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.config import Settings
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.s2 import S2Client, S2Service

Route = Callable[[Any], Any]


class FakeS2:
    """Scripted opener: ``handler(request)`` returns a body (JSON-able / bytes) or an int HTTP status."""

    def __init__(self, handler: Route) -> None:
        self.handler = handler
        self.requests: list[Any] = []

    def __call__(self, request: Any, timeout: float = 0) -> Any:
        self.requests.append(request)
        outcome = self.handler(request)
        if isinstance(outcome, int):
            raise urllib.error.HTTPError(request.full_url, outcome, "err", {}, io.BytesIO(b"{}"))
        data = outcome if isinstance(outcome, bytes) else json.dumps(outcome).encode()
        response = io.BytesIO(data)
        response.__enter__ = lambda: response  # type: ignore[attr-defined]
        return _Ctx(response)

    def paths(self) -> list[str]:
        return [r.full_url.split("/graph/v1")[-1] for r in self.requests]


class _Ctx:
    def __init__(self, stream: io.BytesIO) -> None:
        self.stream = stream

    def __enter__(self) -> io.BytesIO:
        return self.stream

    def __exit__(self, *exc: Any) -> None:
        return None


def body(request: Any) -> Any:
    return json.loads(request.data.decode()) if request.data else None


def make_service(tmp_path: Path, handler: Route, key: str | None = "k") -> tuple[S2Service, FakeS2]:
    fake = FakeS2(handler)
    settings = Settings(tmp_path)
    client = S2Client(key, opener=fake, sleep=lambda s: None)
    return S2Service(settings, client=client), fake


def seed(tmp_path: Path) -> CorpusStore:
    """pub_a (doi 10.1001/a, 'Alpha Study of Things'), pub_b (no doi, 'Beta Methods Paper'),
    pub_c cites pub_a through an unlinked reference ref_c1; ref_c2 is an unlinked ref with a title."""
    store = CorpusStore(Settings(tmp_path).corpus_database)
    store.s2_prepare()
    with store._connection() as con:
        for pid, title, authors, year, doi in (
            ("pub_a", "Alpha Study of Things", ["Smith, J."], 2020, "10.1001/a"),
            ("pub_b", "Beta Methods Paper", ["Jones, K."], 2019, None),
            ("pub_c", "Gamma Citing Work", ["Lee, P."], 2022, "10.1001/c"),
        ):
            con.execute(
                "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, 'x', '{}', current_timestamp, current_timestamp)",
                [pid, "rev_" + pid, title, json.dumps(authors), year],
            )
            corpus_module.write_publication_keys(con, pid, title, authors, year)
            if doi:
                corpus_module.write_publication_identifiers(con, pid, {"doi": doi})
        for rid, handle, fields in (
            ("ref_c1", "b1", {"title": "Alpha Study of Things", "authors": ["Smith, J."], "year": 2020}),
            ("ref_c2", "b2", {"title": "Delta Unknown Survey", "authors": ["Wu, X."], "year": 2018, "doi": "10.9009/delta"}),
        ):
            con.execute(
                "INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES (?, 'pub_c', ?, ?, CAST(? AS JSON), NULL, 'indexed', '{}', 'rev_pub_c')",
                [rid, handle, fields["title"], json.dumps(fields)],
            )
            corpus_module.write_reference_keys(con, rid, "pub_c", fields)
    return store


def paper(pid: str, title: str, year: int = 2020, doi: str | None = None, author: str = "J Smith", count: int = 3, pdf: str | None = None) -> dict[str, Any]:
    return {
        "paperId": pid, "title": title, "year": year, "authors": [{"name": author}],
        "externalIds": {"DOI": doi} if doi else {}, "citationCount": count,
        "openAccessPdf": {"url": pdf} if pdf else None,
    }

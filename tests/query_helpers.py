"""Shared fixtures of the query tests: a small finalized corpus and a fake QueryService."""
from __future__ import annotations

from pathlib import Path


def _store(con, publication_id, revision_id, text):
    from paperclaw_mcp.corpus import store_publication_text

    store_publication_text(con, publication_id, revision_id, "primary", "pipeline", None, text)


def _corpus(tmp_path: Path):
    from test_citation_contexts import _finalized

    service = _finalized(tmp_path)
    with service.store._connection() as con:
        con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('pub_target', 'rev_t', 'Target', '[]', 2020, 'ready', '{}')")
        con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                    "VALUES ('l1', 'ref_1', 'pub_target', 'doi', 'auto', 'exact', 'accepted')")
        _store(con, "pub_rev_1", "rev_1", "".join(f"[L{i}] line {i} x\n" for i in range(1, 8)))
    return service


class FakeService:
    def search(self, query, limit=20, exclude_states=None):
        return {"columns": ["id", "year", "title"], "rows": [["p1", 2020, "A\ttitle\nwrapped"]], "total": 1, "truncated": False}

    def publication(self, pid):
        return None if pid == "nope" else {"publication_id": pid, "revision_id": "r", "state": "ok", "year": 2020,
                                           "authors": ["A B", "C D"], "title": "T", "manifest": {"k": [1]}}

    def cited_by(self, pid, limit=200, include_contexts=False, include_s2=True, offset=0):
        ctx = {"occurrence_id": "o1", "purpose": "background", "stance": "contests", "confidence": 0.9,
               "claim": "c", "context": {"current": {"text": "line1\nline2"}}}
        row = {"citing_publication_id": "c1", "citing_title": "Citer", "citing_year": 2021, "source": "printed",
               "occurrences": 1}
        row["contexts" if include_contexts else "mentions"] = [ctx] if include_contexts else [
            {"occurrence_id": "o1", "purpose": "background", "stance": "contests"}]
        s2 = {"citing_publication_id": "s2_1", "citing_title": "S2", "source": "s2", "state": "s2_stub"}
        return {"citing": [row, s2], "total": 2, "truncated": False, "by_stance": {"contests": 1}, "by_purpose": {}}

    def text(self, pid, lines=None, section_id=None):
        if pid == "gone":
            return {"publication_id": pid, "error": "no stored text for this publication (or corpus schema < 9)"}
        return {"publication_id": pid, "revision_id": "r", "source": "pipeline", "n_lines": 120,
                "lines": ["L29 first line", "L30 "], "truncated": True, "next": "L31-L120"}

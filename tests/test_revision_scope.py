"""Step 5b reader rule: at schema v10 readers show only the representative revision (``--revision R`` audits
another); below v10 everything is unchanged.  Synthetic tmp corpus; v10 is simulated in ONE function
(``upgrade_to_v10``, db-checker's ``upgrade_schema``); the v9 fixture is ``_migrate(con, target=9)``."""
from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import corpus as corpus_module, engine, search_index
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.query import QueryService

OLD, NEW = "legacy:a", "R2"


def _pub(con, pid: str, rev: str, title: str) -> None:
    con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                "VALUES (?, ?, ?, '[\"Ann Able\"]', 2020, 'finalized', '{}')", [pid, rev, title])


def _content(con, pid: str, rev: str, tag: str, cited: str, rev_col: bool) -> None:
    """One section, summaries, one reference linked to ``cited``, one occurrence + context, two text lines."""
    r = [rev] if rev_col else []
    rc = ", revision_id" if rev_col else ""
    q = ", ?" if rev_col else ""
    con.execute(f"INSERT INTO sections(section_id, publication_id, ordinal, heading, source_units, provenance, level{rc}) "
                f"VALUES (?, ?, 1, ?, '[\"L1\", \"L2\"]', '{{}}', 1{q})", [f"sec_{tag}", pid, f"Intro {tag}", *r])
    con.execute(f"INSERT INTO section_summaries(section_id, summary, evidence, status, provenance{rc}) "
                f"VALUES (?, ?, '[]', 'complete', '{{}}'{q})", [f"sec_{tag}", f"section sum {tag}", *r])
    con.execute(f"INSERT INTO document_summaries(publication_id, summary, evidence, status, provenance{rc}) "
                f"VALUES (?, ?, '[]', 'complete', '{{}}'{q})", [pid, f"paper sum {tag}", *r])
    _cite(con, pid, rev, tag, cited, rev_col)
    con.execute("INSERT INTO publication_texts(publication_id, revision_id, source, n_lines, sha256, created_at) "
                "VALUES (?, ?, 'pipeline', 2, 'x', TIMESTAMP '2026-01-01')", [pid, rev])
    for n in (1, 2):
        con.execute("INSERT INTO publication_lines VALUES (?, ?, ?, ?)", [pid, rev, n, f"line {n} {tag}"])


def _cite(con, pid: str, rev: str, tag: str, cited: str, rev_col: bool, handle: str = "h1") -> None:
    """One reference of ``pid`` linked to ``cited``, with one in-text occurrence and its context."""
    r = [rev] if rev_col else []
    rc = ", revision_id" if rev_col else ""
    q = ", ?" if rev_col else ""
    con.execute(f"INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, status, provenance{rc}) "
                f"VALUES (?, ?, ?, ?, '{{}}', 'ok', '{{}}'{q})", [f"ref_{tag}", pid, handle, f"printed {tag}", *r])
    con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                "VALUES (?, ?, ?, 'doi', 'auto', 'exact', 'accepted')", [f"link_{tag}", f"ref_{tag}", cited])
    con.execute("INSERT INTO citation_occurrences(occurrence_id, publication_id, revision_id, visible_text, source_units, "
                "section_id, resolution_state, provenance) VALUES (?, ?, ?, '[1]', '[\"L2\"]', ?, 'resolved', '{}')",
                [f"occ_{tag}", pid, rev, f"sec_{tag[:3]}"])
    con.execute("INSERT INTO occurrence_references VALUES (?, ?, ?, 'resolved')", [f"occ_{tag}", f"ref_{tag}", handle])
    con.execute(f"INSERT INTO citation_contexts(occurrence_id, current_context, provenance, details, purpose, stance{rc}) "
                f"VALUES (?, ?, '{{}}', '{{}}', 'background', 'neutral'{q})", [f"occ_{tag}", f"\"ctx {tag}\"", *r])


def upgrade_to_v10(path: Path, tmp_path: Path) -> None:
    """The real v10 path: CorpusStore.upgrade_schema backfills revision_id with the representative revision."""
    assert CorpusStore(path).upgrade_schema(tmp_path / "backups")["to"] == 10


@pytest.fixture
def corpus(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.delenv("PAPERCLAW_SEARCH_DATABASE", raising=False)
    path = tmp_path / "corpus.duckdb"
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(path))
    con = duckdb.connect(str(path))
    try:
        corpus_module._migrate(con, target=9)
        _pub(con, "pub_a", OLD, "Alpha")      # re-run target
        _pub(con, "pub_b", "rev_b", "Beta")   # cites pub_a (incoming)
        _pub(con, "pub_c", "rev_c", "Gamma")  # cited by pub_a
        _pub(con, "pub_d", "rev_d", "Delta")  # cited only by pub_a's OLD revision
        _content(con, "pub_a", OLD, "old", "pub_c", False)
        _cite(con, "pub_a", OLD, "oldd", "pub_d", False, "h2")
        _content(con, "pub_b", "rev_b", "b", "pub_a", False)
    finally:
        con.close()
    return path


def snapshot(path: Path, tmp_path: Path, **rev) -> dict:
    svc = QueryService(path)
    store = svc.store
    out = {
        "refs": store.references_for("pub_a", **rev), "cits": store.citations_for("pub_a", **rev),
        "sums": store.summaries_for("pub_a", **rev), "cited_by_a": store.cited_by("pub_a", include_contexts=True),
        "cited_by_c": store.cited_by("pub_c", include_contexts=True),
        "cited_by_d": store.cited_by("pub_d"), "related": store.related(["pub_c"]), "rank": store.rank(),
    }
    if not rev:
        for v in ("lines", "refs", "cites", "summaries_all"):
            out["view_" + v] = svc.sql(f"SELECT * FROM {v} ORDER BY ALL")["rows"]
        out["passages"] = engine.run_script("passages line", "k", svc)
        idx = tmp_path / f"idx{len(list(tmp_path.glob('idx*')))}.duckdb"
        search_index.build_index(path, idx)
        con = duckdb.connect(str(idx), read_only=True)
        out["index"] = con.execute("SELECT publication_id, revision_id, line_no, section_id, text FROM lines ORDER BY ALL").fetchall()
        con.close()
    flag = f" --revision {rev['revision']}" if rev else ""
    out["outline"] = engine.run_script("outline pub_a" + flag, "k", svc)
    out["cli_refs"] = engine.run_script("refs pub_a" + flag, "k", svc)
    out["cli_cits"] = engine.run_script("citations pub_a" + flag, "k", svc)
    out["cli_sums"] = engine.run_script("summaries pub_a" + flag, "k", svc)
    return out


def test_v9_unchanged_and_v10_shows_representative_only(corpus, tmp_path):
    before = snapshot(corpus, tmp_path)
    assert "printed old" in before["cli_refs"] and "Intro old" in before["outline"]
    assert before["cited_by_d"]["total"] == 1 and [r[1] for r in before["related"]["rows"]] == ["pub_d"]
    assert _in_printed(before["rank"])["pub_d"] == 1
    upgrade_to_v10(corpus, tmp_path)
    assert snapshot(corpus, tmp_path) == before                    # backfill alone: same outputs at v10

    con = duckdb.connect(str(corpus))
    _content(con, "pub_a", NEW, "new", "pub_c", True)              # second revision of pub_a, then switch
    con.execute("UPDATE publications SET representative_revision_id = ? WHERE publication_id = 'pub_a'", [NEW])
    con.execute("INSERT INTO sections(section_id, publication_id, ordinal, heading, provenance, revision_id) "
                "VALUES ('sec_ghost', 'pub_a', 2, 'Ghost', '{}', NULL)")      # NULL revision_id: hidden at v10
    con.close()
    now = snapshot(corpus, tmp_path)

    assert [r["reference_id"] for r in now["refs"]] == ["ref_new"]
    assert [c["occurrence_id"] for c in now["cits"]] == ["occ_new"]
    assert now["cits"][0]["context"]["current"] == "ctx new"
    assert now["sums"]["paper"]["summary"] == "paper sum new"
    assert [s["summary"] for s in now["sums"]["sections"]] == ["section sum new"]
    assert now["cited_by_a"] == before["cited_by_a"]                # incoming to pub_a unchanged
    assert [c["reference_id"] for c in now["cited_by_c"]["citing"]] == ["ref_new"]   # citing side scoped, no double count
    assert now["cited_by_c"]["total"] == 1
    assert now["cited_by_d"]["total"] == 0 and now["related"]["rows"] == []        # old-only citation of pub_d gone
    assert _in_printed(now["rank"]).get("pub_d", 0) == 0 and _in_printed(now["rank"])["pub_c"] == 1
    assert "Ghost" not in str(now["outline"]) and "Ghost" not in str(now["sums"])
    assert "not in the current revision" in engine.run_script("section pub_a sec_old", "k", QueryService(corpus))
    for key in ("view_lines", "view_refs", "view_summaries_all", "index", "outline", "cli_refs", "cli_cits", "cli_sums", "passages"):
        text = str(now[key])
        assert "new" in text and "old" not in text, key
    assert {r[1] for r in now["view_lines"] if r[0] == "pub_a"} == {NEW}
    assert [r[3] for r in now["view_cites"]] == [1, 1]

    old = snapshot(corpus, tmp_path, revision=OLD)                 # audit override
    assert [c["occurrence_id"] for c in old["cits"]] == ["occ_old", "occ_oldd"]
    assert old["sums"]["paper"]["summary"] == "paper sum old"
    assert [s["summary"] for s in old["sums"]["sections"]] == ["section sum old"]
    assert "Intro old" in old["outline"] and "printed old" in old["cli_refs"] and "new" not in old["cli_refs"]
    assert "printed oldd" in old["cli_refs"] and [r["reference_id"] for r in old["refs"]] == ["ref_old", "ref_oldd"]
    assert "occ_old" in old["cli_cits"] and "new" not in old["cli_cits"]
    assert "paper sum old" in old["cli_sums"] and "new" not in old["cli_sums"]


def _in_printed(rank: dict) -> dict:
    cols = rank["columns"]
    return {r[cols.index("id")]: r[cols.index("in_printed")] for r in rank["rows"]}


def test_fresh_v10_corpus_reads_representative_only(tmp_path):
    path = tmp_path / "fresh.duckdb"
    with CorpusStore(path)._connection() as con:
        _pub(con, "pub_a", NEW, "Alpha")
        _pub(con, "pub_c", "rev_c", "Gamma")
        _content(con, "pub_a", OLD, "old", "pub_c", True)
        _content(con, "pub_a", NEW, "new", "pub_c", True)      # same handle h1 under both revisions
    store = CorpusStore(path)
    assert [r["reference_id"] for r in store.references_for("pub_a")] == ["ref_new"]
    assert [r["reference_id"] for r in store.references_for("pub_a", revision=OLD)] == ["ref_old"]
    assert store.summaries_for("pub_a")["paper"]["summary"] == "paper sum new"
    assert store.cited_by("pub_c")["total"] == 1

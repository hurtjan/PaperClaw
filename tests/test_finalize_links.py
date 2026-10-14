from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import CorpusStore, check_link_invariants
from paperclaw_mcp.database import connect

from test_corpus_finalization import _artifacts, _write


def _revision(workflow: Path, revision_id: str) -> None:
    con = connect(workflow)
    try:
        con.execute("INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, 'p.pdf', 1) ON CONFLICT DO NOTHING", ["s_" + revision_id, revision_id])
        con.execute("INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version, page_count, source_complete, status) VALUES (?, ?, 'i', 'f', '1', 1, true, 'ready_to_finalize')", [revision_id, "s_" + revision_id])
    finally:
        con.close()


def _decision(workflow: Path, revision_id: str, direction: str, item: str, decision: str, target: str | None, origin: str = "auto", confidence: str | None = "exact", flags: tuple[str, ...] = ("title_exact",)) -> dict:
    con = connect(workflow)
    try:
        con.execute(
            "INSERT INTO match_decisions(revision_id, direction, item_id, decision, target_id, origin, confidence, score, signals) VALUES (?, ?, ?, ?, ?, ?, ?, 7.0, CAST(? AS JSON))",
            [revision_id, direction, item, decision, target, origin, confidence, json.dumps({"flags": list(flags)})],
        )
    finally:
        con.close()
    return {"direction": direction, "item_id": item, "decision": decision, "target_id": target, "origin": origin, "confidence": confidence, "score": 7.0, "signals": {"flags": list(flags)}}


def _paper(tmp_path: Path, revision_id: str, *, refs: dict[str, dict] | None = None, decisions: list[tuple] = (), identifiers: dict | None = None, title: str = "Title") -> Path:
    """Revision with references ``{ref_id: fields}``; ``decisions`` are _decision() argument tuples."""
    workflow = tmp_path / "workflow.duckdb"
    _revision(workflow, revision_id)
    artifacts = _artifacts(tmp_path / "artifacts", revision_id)
    structure = json.loads(artifacts.joinpath("structure.records.json").read_text())
    structure["metadata"].update({"title": title, "identifiers": identifiers or {}})
    structure["sections"] = [{**structure["sections"][0], "section_id": "sec_" + revision_id}]
    _write(artifacts, "structure.records.json", structure)
    refs = refs if refs is not None else {"ref_" + revision_id: {}}
    _write(artifacts, "bibliography.records.json", {"references": [
        {"reference_id": rid, "handle": "bib_" + rid, "printed_text": "A. Ref. A ref title. 2020.", "fields": fields, "source_units": ["L2"], "status": "indexed"}
        for rid, fields in refs.items()
    ]})
    _write(artifacts, "citations.json", {"occurrences": []})
    _write(artifacts, "summaries.json", {"document": {"revision_id": revision_id, "stage": "summaries", "status": "complete"}, "sections": []})
    _write(artifacts, "citation_contexts.json", {"document": {"revision_id": revision_id, "stage": "citation_contexts", "status": "complete"}, "contexts": []})
    rows = [_decision(workflow, revision_id, *d) for d in decisions]
    _write(artifacts, "matches.json", {"document": {"revision_id": revision_id, "stage": "matching", "status": "complete"}, "summary": {}, "decisions": rows})
    return workflow


def _finalize(tmp_path: Path, revision_id: str, **kwargs):
    return CorpusStore(tmp_path / "corpus.duckdb").finalize_revision(
        workflow_db=tmp_path / "workflow.duckdb", artifact_root=tmp_path / "artifacts", revision_id=revision_id, **kwargs
    )


def _rows(tmp_path: Path, sql: str, params: list | None = None) -> list:
    con = duckdb.connect(str(tmp_path / "corpus.duckdb"), read_only=True)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def _seed_target(tmp_path: Path) -> None:
    """A finalized owned publication pub_rev_t with a DOI."""
    _paper(tmp_path, "rev_t", identifiers={"doi": "10.1000/target"}, title="Target Paper")
    _finalize(tmp_path, "rev_t")


def test_auto_worker_and_degraded_links_and_none(tmp_path: Path) -> None:
    _seed_target(tmp_path)
    refs = {"r_auto": {}, "r_worker": {}, "r_degraded": {}, "r_none": {}}
    _paper(tmp_path, "rev_a", refs=refs, decisions=[
        ("self", "self", "none", None),
        ("forward", "r_auto", "match", "pub_rev_t", "auto", "exact", ("doi_match",)),
        ("forward", "r_worker", "match", "pub_rev_t", "worker", "probable", ("title_high",)),
        ("forward", "r_degraded", "match", "pub_rev_t", "degraded", None, ("title_exact",)),
        ("forward", "r_none", "none", None, "auto", None, ()),
    ])
    result = _finalize(tmp_path, "rev_a")
    links = result["links"]
    assert links["created"] == 3
    assert links["by_method"] == {"doi": 1, "worker_judged": 1, "title_author_year": 1}
    assert links["by_origin"] == {"auto": 1, "worker": 1, "degraded": 1}
    got = {r[0]: r[1:] for r in _rows(tmp_path, "SELECT reference_id, publication_id, method, origin, confidence, score FROM reference_links WHERE status = 'accepted'")}
    assert set(got) == {"r_auto", "r_worker", "r_degraded"}  # none -> no link
    assert got["r_degraded"][3] is None and got["r_worker"][3] == "probable"
    assert _rows(tmp_path, "SELECT kind, revision_id FROM link_batches WHERE revision_id = 'rev_a'") == [("finalize", "rev_a")]
    assert len(_rows(tmp_path, "SELECT 1 FROM reference_keys WHERE publication_id = 'pub_rev_a'")) == 4
    assert _rows(tmp_path, "SELECT 1 FROM publication_keys WHERE publication_id = 'pub_rev_a'")
    # no new rows in publications besides the two papers
    assert _rows(tmp_path, "SELECT COUNT(*) FROM publications") == [(2,)]


def test_none_with_exact_identifier_becomes_auto_link(tmp_path: Path) -> None:
    _seed_target(tmp_path)
    _paper(tmp_path, "rev_a", refs={"r1": {"doi": "https://doi.org/10.1000/TARGET"}}, decisions=[
        ("self", "self", "none", None), ("forward", "r1", "none", None, "auto", None, ())])
    links = _finalize(tmp_path, "rev_a")["links"]
    assert links["by_method"] == {"doi": 1} and links["by_origin"] == {"auto": 1}
    assert _rows(tmp_path, "SELECT publication_id, confidence FROM reference_links") == [("pub_rev_t", "exact")]


def test_missing_target_is_dropped_not_linked(tmp_path: Path) -> None:
    _paper(tmp_path, "rev_a", refs={"r1": {}}, decisions=[
        ("self", "self", "none", None), ("forward", "r1", "match", "pub_gone")])
    links = _finalize(tmp_path, "rev_a")["links"]
    assert links["created"] == 0 and links["dropped"][0]["reason"] == "target_missing"


def test_identifier_conflict_is_reported(tmp_path: Path) -> None:
    _seed_target(tmp_path)
    _paper(tmp_path, "rev_b", identifiers={"doi": "10.1000/target"}, decisions=[("self", "self", "none", None)])
    result = _finalize(tmp_path, "rev_b")
    conflicts = result["links"]["identifier_conflicts"]
    assert conflicts and conflicts[0]["existing_publication_id"] == "pub_rev_t"


def test_deferred_rev_link_resolves_when_second_revision_finalizes(tmp_path: Path) -> None:
    # A cites B; both unfinalized when matched; A finalizes first.
    _paper(tmp_path, "rev_b", decisions=[("self", "self", "none", None)])
    _paper(tmp_path, "rev_a", refs={"r1": {}}, decisions=[
        ("self", "self", "none", None), ("forward", "r1", "match", "rev:rev_b", "worker", "probable", ("title_high",))])
    first = _finalize(tmp_path, "rev_a")["links"]
    assert first["created"] == 0 and first["deferred_links"] == [{"reference_id": "r1", "target_id": "rev:rev_b"}]
    second = _finalize(tmp_path, "rev_b")["links"]
    assert second["resolved_deferred"] == 1 and second["by_method"] == {"worker_judged": 1}
    assert _rows(tmp_path, "SELECT reference_id, publication_id FROM reference_links WHERE status = 'accepted'") == [("r1", "pub_rev_b")]
    assert check_link_invariants(duckdb.connect(str(tmp_path / "corpus.duckdb"), read_only=True)) == {}


def test_deferred_link_when_target_finalizes_first(tmp_path: Path) -> None:
    _paper(tmp_path, "rev_b", decisions=[("self", "self", "none", None)])
    _paper(tmp_path, "rev_a", refs={"r1": {}}, decisions=[
        ("self", "self", "none", None), ("forward", "r1", "match", "rev:rev_b")])
    _finalize(tmp_path, "rev_b")
    assert _finalize(tmp_path, "rev_a")["links"]["created"] == 1


def test_duplicate_blocks_then_skip_and_separate(tmp_path: Path) -> None:
    _seed_target(tmp_path)
    _paper(tmp_path, "rev_d", refs={"r1": {}}, decisions=[
        ("self", "self", "match", "pub_rev_t"), ("forward", "r1", "match", "pub_rev_t")])
    with pytest.raises(ValueError, match="duplicate of owned publication pub_rev_t"):
        _finalize(tmp_path, "rev_d")
    assert _rows(tmp_path, "SELECT COUNT(*) FROM publications") == [(1,)]
    skipped = _finalize(tmp_path, "rev_d", on_duplicate="skip")
    assert skipped["state"] == "skipped_duplicate" and skipped["duplicate_of"] == "pub_rev_t"
    assert _rows(tmp_path, "SELECT COUNT(*) FROM publications") == [(1,)]
    assert _rows(tmp_path, "SELECT COUNT(*) FROM reference_links") == [(0,)]
    separate = _finalize(tmp_path, "rev_d", on_duplicate="separate")
    assert separate["state"] == "finalized" and separate["links"]["duplicate_of"] == "pub_rev_t"
    assert _rows(tmp_path, "SELECT publication_id, related_publication_id, kind FROM publication_relations") == [("pub_rev_d", "pub_rev_t", "same_work")]


def test_legacy_self_match_is_not_a_duplicate(tmp_path: Path) -> None:
    store = CorpusStore(tmp_path / "corpus.duckdb")
    with store._connection() as con:
        con.execute("INSERT INTO publications VALUES ('legacy_pub_1', 'legacy:1', 'Old', CAST('[]' AS JSON), 2000, 'legacy_paper', CAST('{}' AS JSON), current_timestamp, current_timestamp)")
        con.execute("INSERT INTO publication_revisions VALUES ('legacy_pub_1', 'legacy:1', 'legacy_imported', NULL, 'x', CAST('{}' AS JSON), current_timestamp)")
    _paper(tmp_path, "rev_l", decisions=[("self", "self", "match", "legacy_pub_1")])
    assert _finalize(tmp_path, "rev_l")["state"] == "finalized"


def test_invariant_violation_rolls_back_everything(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _seed_target(tmp_path)
    before = _rows(tmp_path, "SELECT (SELECT COUNT(*) FROM publications), (SELECT COUNT(*) FROM reference_links), (SELECT COUNT(*) FROM link_batches), (SELECT COUNT(*) FROM publication_identifiers)")
    _paper(tmp_path, "rev_a", refs={"r1": {}}, identifiers={"doi": "10.1000/a"}, decisions=[
        ("self", "self", "none", None), ("forward", "r1", "match", "pub_rev_t")])

    def broken(con):  # a violated invariant surfaces as an error
        raise corpus_module.LinkInvariantError("link invariants violated: {}")

    monkeypatch.setattr(corpus_module, "assert_link_invariants", broken)
    with pytest.raises(corpus_module.LinkInvariantError):
        _finalize(tmp_path, "rev_a")
    after = _rows(tmp_path, "SELECT (SELECT COUNT(*) FROM publications), (SELECT COUNT(*) FROM reference_links), (SELECT COUNT(*) FROM link_batches), (SELECT COUNT(*) FROM publication_identifiers)")
    assert before == after
    assert _rows(tmp_path, "SELECT COUNT(*) FROM bibliography_references WHERE publication_id = 'pub_rev_a'") == [(0,)]
    monkeypatch.undo()
    assert _finalize(tmp_path, "rev_a")["links"]["created"] == 1


def test_invalid_on_duplicate_rejected(tmp_path: Path) -> None:
    _paper(tmp_path, "rev_a", decisions=[("self", "self", "none", None)])
    with pytest.raises(ValueError, match="on_duplicate"):
        _finalize(tmp_path, "rev_a", on_duplicate="merge")


def test_old_structure_artifact_gets_identifier_via_fallback(tmp_path: Path) -> None:
    _paper(tmp_path, "rev_old", decisions=[("self", "self", "none", None)])
    artifacts = tmp_path / "artifacts" / "rev_old"
    structure = json.loads(artifacts.joinpath("structure.records.json").read_text())
    del structure["metadata"]["identifiers"]  # predates the field
    _write(artifacts, "structure.records.json", structure)
    artifacts.joinpath("normalized.txt").write_text("[L1] Title\n[L2] https://doi.org/10.1038/s41560-025-01715-x\n", encoding="utf-8")
    result = _finalize(tmp_path, "rev_old")
    assert result["links"]["identifiers"]["inserted"] == 1
    assert _rows(tmp_path, "SELECT scheme, value, source FROM publication_identifiers") == [("doi", "10.1038/s41560-025-01715-x", "server_parsed_fallback")]


def test_plan_time_helper_uses_fallback(tmp_path: Path) -> None:
    from paperclaw_mcp.config import Settings
    from paperclaw_mcp.service import IngestService

    service = IngestService(Settings(root=tmp_path))
    service.store.write_once_text("rev_x", "normalized.txt", "[L1] Title\n[L2] doi: 10.1038/s41467-026-75433-7\n")
    structure = {"metadata": {"title": "T", "authors": []}}
    assert service._with_own_identifiers("rev_x", structure)["metadata"]["identifiers"] == {"doi": "10.1038/s41467-026-75433-7"}
    assert "identifiers" not in structure["metadata"]  # input untouched

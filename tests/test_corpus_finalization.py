from __future__ import annotations

import json
from pathlib import Path

import pytest

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.database import connect


def _write(path: Path, name: str, value: object) -> None:
    (path / name).write_text(json.dumps(value), encoding="utf-8")


def _ready_revision(workflow: Path, revision_id: str) -> None:
    con = connect(workflow)
    try:
        con.execute("INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES ('source', 'a', 'paper.pdf', 1)")
        con.execute("INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version, page_count, source_complete, status) VALUES (?, 'source', 'ingest', 'fixture', '1', 1, true, 'ready_to_finalize')", [revision_id])
    finally:
        con.close()


def _artifacts(root: Path, revision_id: str) -> Path:
    path = root / revision_id
    path.mkdir(parents=True)
    _write(path, "structure.records.json", {"metadata": {"title": "Title", "authors": ["A"], "year": 2024}, "sections": [{"section_id": "sec_1", "heading": "Intro", "role": "introduction", "source_units": ["L1"]}]})
    _write(path, "bibliography.records.json", {"references": [{"reference_id": "ref_1", "handle": "bib_1", "printed_text": "A ref", "fields": {}, "source_units": ["L2"], "status": "indexed"}]})
    _write(path, "citations.json", {"occurrences": [{"occurrence_id": "occ_1", "visible_text": "(A)", "source_units": ["L1"], "start": 0, "end": 3, "section_id": "sec_1", "status": "resolved", "handles": ["bib_1"], "reference_ids": ["ref_1"]}]})
    _write(path, "citation_contexts.json", {"document": {"revision_id": revision_id, "stage": "citation_contexts", "status": "complete"}, "contexts": [{"occurrence_id": "occ_1", "context": {"before": None, "current": {"text": "(A)", "source_units": ["L1"]}, "after": None}, "provenance": {"task_id": "ctx"}}]})
    _write(path, "summaries.json", {"document": {"revision_id": revision_id, "stage": "summaries", "status": "complete"}, "paper": {"summary": "Summary", "evidence": [{"source_units": ["L1"], "quote": "Title"}], "provenance": {"task_id": "sum"}}, "sections": [{"section_id": "sec_1", "summary": "Section summary", "evidence": [], "provenance": {"task_id": "sum"}}]})
    _write(path, "matches.json", {"document": {"revision_id": revision_id, "stage": "matching", "status": "complete"}, "summary": {}, "decisions": []})
    _write(path, "manifest.json", {"revision_id": revision_id, "artifacts": ["citation_contexts", "summaries"]})
    return path


def test_finalization_requires_complete_hashed_artifacts(tmp_path: Path) -> None:
    revision_id = "rev_1"
    workflow = tmp_path / "workflow.duckdb"
    _ready_revision(workflow, revision_id)
    artifacts = _artifacts(tmp_path / "artifacts", revision_id)
    corpus = CorpusStore(tmp_path / "corpus.duckdb")
    first = corpus.finalize_revision(workflow_db=workflow, artifact_root=artifacts.parent, revision_id=revision_id)
    assert first["state"] == "finalized"
    assert corpus.finalize_revision(workflow_db=workflow, artifact_root=artifacts.parent, revision_id=revision_id)["state"] == "already_finalized"
    _write(artifacts, "summaries.json", {"document": {"revision_id": revision_id, "stage": "summaries", "status": "complete"}, "paper": {"summary": "changed", "evidence": [], "provenance": {}}, "sections": []})
    with pytest.raises(ValueError, match="different artifacts"):
        corpus.finalize_revision(workflow_db=workflow, artifact_root=artifacts.parent, revision_id=revision_id)
    artifacts.joinpath("citation_contexts.json").unlink()
    with pytest.raises(ValueError, match="missing accepted artifacts"):
        CorpusStore(tmp_path / "second.duckdb").finalize_revision(workflow_db=workflow, artifact_root=artifacts.parent, revision_id=revision_id)


def test_finalization_requires_matches_artifact(tmp_path: Path) -> None:
    workflow = tmp_path / "workflow.duckdb"
    _ready_revision(workflow, "rev_1")
    artifacts = _artifacts(tmp_path / "artifacts", "rev_1")
    artifacts.joinpath("matches.json").unlink()
    corpus = CorpusStore(tmp_path / "corpus.duckdb")
    with pytest.raises(ValueError, match="matches.json is missing"):
        corpus.finalize_revision(workflow_db=workflow, artifact_root=artifacts.parent, revision_id="rev_1")
    assert not (tmp_path / "corpus.duckdb").exists() or CorpusStore(tmp_path / "corpus.duckdb").publication("pub_rev_1") is None

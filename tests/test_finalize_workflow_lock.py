from __future__ import annotations

from pathlib import Path

from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.database import connect

from test_corpus_finalization import _artifacts, _ready_revision


def test_finalize_works_while_workflow_db_is_open_read_write(tmp_path: Path) -> None:
    """The dispatcher thread holds a read-write connection; finalize must not
    open the same file with a different (read-only) configuration."""
    workflow = tmp_path / "workflow.duckdb"
    _ready_revision(workflow, "rev_1")
    artifacts = _artifacts(tmp_path / "artifacts", "rev_1")
    dispatcher = connect(workflow)
    try:
        result = CorpusStore(tmp_path / "corpus.duckdb").finalize_revision(
            workflow_db=workflow, artifact_root=artifacts.parent, revision_id="rev_1"
        )
    finally:
        dispatcher.close()
    assert result["state"] == "finalized"

"""The revisions.supersedes_revision_id migration (database._migrate) on an older run DB.

The older DB is the _SCHEMA-only shape: _SCHEMA creates revisions without the column,
and only _migrate adds it. A tasks row references the revision, as in a live run DB.
"""

from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import database
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

# Explicit column lists: the migration adds columns, so only these are compared.
SHARED = {
    "sources": "source_id, sha256, source_name, byte_count",
    "revisions": (
        "revision_id, source_id, ingest_id, extractor, extractor_version, "
        "page_count, source_complete, status"
    ),
    "tasks": "task_id, revision_id, stage, state",
}


def _columns(db: duckdb.DuckDBPyConnection) -> list[str]:
    return [row[1] for row in db.execute("PRAGMA table_info('revisions')").fetchall()]


def _rows(db: duckdb.DuckDBPyConnection) -> dict[str, list[tuple]]:
    return {
        table: db.execute(f"SELECT {cols} FROM {table} ORDER BY 1").fetchall()
        for table, cols in SHARED.items()
    }


def _reset_prepared(monkeypatch: pytest.MonkeyPatch) -> None:
    # connect() runs schema and migrations once per process per file; a new
    # process is simulated by forgetting that the file was prepared.
    monkeypatch.setattr(database, "_PREPARED", set())


def test_older_run_db_regains_the_column_and_keeps_its_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = Settings(tmp_path).database
    path.parent.mkdir(parents=True, exist_ok=True)

    # Build the older DB: the schema only, no _migrate, plus one revision and its task.
    old = duckdb.connect(str(path))
    try:
        old.execute(database._SCHEMA)
        old.execute(
            "INSERT INTO sources (source_id, sha256, source_name, byte_count) "
            "VALUES ('src_1', 'sha_1', 'paper.pdf', 10)"
        )
        old.execute(
            "INSERT INTO revisions (revision_id, source_id, ingest_id, extractor, "
            "extractor_version, page_count, source_complete, status) "
            "VALUES ('rev_1', 'src_1', 'ingest_old', 'fixture', '1', 1, true, 'ready_to_finalize')"
        )
        old.execute(
            "INSERT INTO tasks (task_id, revision_id, stage, state) "
            "VALUES ('task_1', 'rev_1', 'structure', 'ready')"
        )
        columns_old = _columns(old)
        rows_old = _rows(old)
    finally:
        old.close()
    assert "supersedes_revision_id" not in columns_old
    assert len(rows_old["revisions"]) == 1

    # Reopen through the normal code path: the column is added, nothing else changes.
    _reset_prepared(monkeypatch)
    service = IngestService(Settings(tmp_path))
    with service._database() as db:
        columns_after = _columns(db)
        rows_after = _rows(db)
    assert "supersedes_revision_id" in columns_after
    assert rows_after == rows_old

    # A third open is a no-op: no error, same schema, same rows.
    _reset_prepared(monkeypatch)
    with service._database() as db:
        assert _columns(db) == columns_after
        assert _rows(db) == rows_old

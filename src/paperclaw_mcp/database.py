from __future__ import annotations

from contextlib import contextmanager
import fcntl
from pathlib import Path

import duckdb

_SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
    source_id VARCHAR PRIMARY KEY,
    sha256 VARCHAR UNIQUE NOT NULL,
    source_name VARCHAR NOT NULL,
    byte_count BIGINT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS revisions (
    revision_id VARCHAR PRIMARY KEY,
    source_id VARCHAR NOT NULL REFERENCES sources(source_id),
    ingest_id VARCHAR NOT NULL,
    extractor VARCHAR NOT NULL,
    extractor_version VARCHAR NOT NULL,
    page_count INTEGER NOT NULL,
    source_complete BOOLEAN NOT NULL,
    status VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS tasks (
    task_id VARCHAR PRIMARY KEY,
    revision_id VARCHAR NOT NULL REFERENCES revisions(revision_id),
    stage VARCHAR NOT NULL,
    state VARCHAR NOT NULL,
    dependency_task_id VARCHAR,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    phase VARCHAR NOT NULL DEFAULT 'main',
    scope_start INTEGER,
    scope_end INTEGER,
    scope_ranges JSON,
    accepted_content VARCHAR NOT NULL DEFAULT '',
    last_error_key VARCHAR,
    same_error_count INTEGER NOT NULL DEFAULT 0,
    warning_count INTEGER NOT NULL DEFAULT 0,
    input_artifact VARCHAR,
    output_artifact VARCHAR,
    input_sha256 VARCHAR,
    prompt_sha256 VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    accepted_at TIMESTAMP,
    UNIQUE(revision_id, stage)
);
CREATE TABLE IF NOT EXISTS task_submissions (
    submission_id VARCHAR PRIMARY KEY,
    task_id VARCHAR NOT NULL REFERENCES tasks(task_id),
    attempt INTEGER NOT NULL,
    content VARCHAR NOT NULL,
    outcome VARCHAR NOT NULL,
    diagnostics JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS ingest_runs (
    run_id VARCHAR PRIMARY KEY,
    state VARCHAR NOT NULL DEFAULT 'runnable',
    debug BOOLEAN NOT NULL DEFAULT false,
    scan_complete BOOLEAN NOT NULL DEFAULT false,
    blocked_reason VARCHAR,
    last_error VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    updated_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    finished_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS run_tasks (
    run_id VARCHAR NOT NULL REFERENCES ingest_runs(run_id),
    task_id VARCHAR PRIMARY KEY REFERENCES tasks(task_id)
);
CREATE TABLE IF NOT EXISTS run_workers (
    association_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL REFERENCES ingest_runs(run_id),
    task_id VARCHAR NOT NULL REFERENCES tasks(task_id),
    worker_id VARCHAR,
    outcome VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
"""


def _migrate(connection: duckdb.DuckDBPyConnection) -> None:
    task_columns = {row[1] for row in connection.execute("PRAGMA table_info('tasks')").fetchall()}
    columns = {
        "input_artifact": "VARCHAR",
        "output_artifact": "VARCHAR",
        "input_sha256": "VARCHAR",
        "prompt_sha256": "VARCHAR",
        "claim_token": "VARCHAR",
        "claimed_at": "TIMESTAMP",
        "lease_expires_at": "TIMESTAMP",
        "phase": "VARCHAR DEFAULT 'main'",
        "scope_start": "INTEGER",
        "scope_end": "INTEGER",
        "scope_ranges": "JSON",
        "accepted_content": "VARCHAR DEFAULT ''",
        "last_error_key": "VARCHAR",
        "same_error_count": "INTEGER DEFAULT 0",
        "warning_count": "INTEGER DEFAULT 0",
    }
    for name, kind in columns.items():
        if name not in task_columns:
            connection.execute(f"ALTER TABLE tasks ADD COLUMN {name} {kind}")
    submission = {row[1]: row[2] for row in connection.execute("PRAGMA table_info('task_submissions')").fetchall()}
    if submission.get("content", "").upper() == "JSON":
        connection.execute("ALTER TABLE task_submissions ALTER COLUMN content TYPE VARCHAR")
    # Legacy work must be discoverable even when no coordinator session survived.
    # Adopt the whole revision, including accepted siblings; never reset attempts.
    orphaned = connection.execute(
        """SELECT DISTINCT t.revision_id FROM tasks t
           LEFT JOIN run_tasks rt ON rt.task_id = t.task_id
           WHERE rt.task_id IS NULL AND t.state <> 'accepted'"""
    ).fetchall()
    for (revision_id,) in orphaned:
        run_id = "run_legacy_" + revision_id
        connection.execute(
            """INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true)
               ON CONFLICT DO NOTHING""",
            [run_id],
        )
        connection.execute(
            """INSERT INTO run_tasks
               SELECT ?, t.task_id FROM tasks t
               LEFT JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE t.revision_id = ? AND rt.task_id IS NULL""",
            [run_id, revision_id],
        )


def connect(path: Path) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path))
    try:
        # TIMESTAMP lease values are UTC-naive, including casts from SQL now().
        connection.execute("SET TimeZone = 'UTC'")
        connection.execute(_SCHEMA)
        _migrate(connection)
    except BaseException:
        connection.close()
        raise
    return connection


@contextmanager
def locked_connection(path: Path):
    """Open one short-lived writer connection under a project-wide file lock."""
    lock_path = path.with_suffix(path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        connection = connect(path)
        try:
            connection.execute("BEGIN TRANSACTION")
            yield connection
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise
        finally:
            connection.close()
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

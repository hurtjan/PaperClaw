"""The ingestion (workflow) DuckDB: schema, in-place migrations and the locked connection.

`connect` opens the database, applies the table DDL (sources, revisions, tasks,
task_submissions, match_*, finalize_outcomes, ingest_runs, run_*, identity_*, run_policy,
run_escalations) and `_migrate` once per process per file; migrations only add missing
columns or rebuild a table from its canonical DDL and keep existing rows.  Timestamps are UTC.

Locking: `locked_connection` is the only way service code reaches the database.  It takes an
exclusive `flock` on `<db>.lock`, opens a fresh connection, runs the body in one transaction
(COMMIT on success, ROLLBACK on any exception), closes the connection and then releases the
lock.  So a service call is atomic and serialized across threads and processes; nested use
from the same process would wait on itself.  Wait/hold times are kept for the last ~200
acquisitions (`lock_stats_line`) and per tool call (`lock_trace_reset`, `lock_trace_take`);
a wait over 2 s or a hold over 1 s logs a warning.  `compact_database` rebuilds the file when
most of it is free space.  This module holds no SQL beyond schema and migrations; queries live
in ingest_store.py.  The separate corpus database is in corpus.py.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import os
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

import duckdb

_SCHEMA_BASE = """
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
    issues JSON,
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
"""

_MATCHING_DDL = """
CREATE TABLE IF NOT EXISTS match_candidates (
    revision_id VARCHAR NOT NULL,
    direction VARCHAR NOT NULL,
    item_id VARCHAR NOT NULL,
    target_id VARCHAR NOT NULL,
    score DOUBLE NOT NULL,
    signals JSON NOT NULL,
    target JSON,
    rank INTEGER NOT NULL,
    PRIMARY KEY (revision_id, direction, item_id, target_id)
);
CREATE TABLE IF NOT EXISTS match_decisions (
    revision_id VARCHAR NOT NULL,
    direction VARCHAR NOT NULL,
    item_id VARCHAR NOT NULL,
    decision VARCHAR NOT NULL CHECK (decision IN ('match', 'none')),
    target_id VARCHAR,
    origin VARCHAR NOT NULL CHECK (origin IN ('auto', 'worker', 'degraded')),
    confidence VARCHAR CHECK (confidence IN ('exact', 'probable')),
    score DOUBLE,
    signals JSON,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    UNIQUE (revision_id, direction, item_id)
);
CREATE TABLE IF NOT EXISTS match_assignments (
    revision_id VARCHAR NOT NULL,
    stage VARCHAR NOT NULL,
    direction VARCHAR NOT NULL,
    item_id VARCHAR NOT NULL,
    handle VARCHAR NOT NULL,
    ordinal INTEGER NOT NULL,
    PRIMARY KEY (revision_id, direction, item_id)
);
"""

_FINALIZE_OUTCOMES_DDL = """
CREATE TABLE IF NOT EXISTS finalize_outcomes (
    revision_id VARCHAR PRIMARY KEY,
    outcome VARCHAR NOT NULL,
    detail JSON,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
"""

_INGEST_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS ingest_runs (
    run_id VARCHAR PRIMARY KEY,
    state VARCHAR NOT NULL DEFAULT 'runnable',
    debug BOOLEAN NOT NULL DEFAULT false,
    scan_complete BOOLEAN NOT NULL DEFAULT false,
    blocked_reason VARCHAR,
    last_error VARCHAR,
    isolation_waiver BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    updated_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    finished_at TIMESTAMP
);
"""

_RUN_TASKS_DDL = """
CREATE TABLE IF NOT EXISTS run_tasks (
    run_id VARCHAR NOT NULL REFERENCES ingest_runs(run_id),
    task_id VARCHAR PRIMARY KEY REFERENCES tasks(task_id)
);
"""

_RUN_WORKERS_DDL = """
CREATE TABLE IF NOT EXISTS run_workers (
    association_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL REFERENCES ingest_runs(run_id),
    task_id VARCHAR NOT NULL REFERENCES tasks(task_id),
    worker_id VARCHAR,
    outcome VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
"""

_RUN_IMPORTS_DDL = """
CREATE TABLE IF NOT EXISTS run_imports (
    import_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    source_name VARCHAR NOT NULL,
    sha256 VARCHAR NOT NULL,
    byte_count BIGINT NOT NULL,
    mtime_ns BIGINT NOT NULL,
    state VARCHAR NOT NULL DEFAULT 'queued',
    error VARCHAR,
    revision_id VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    updated_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    claimed_by VARCHAR,
    claimed_at TIMESTAMP
);
"""

_IDENTITY_DDL = """
CREATE TABLE IF NOT EXISTS identity_candidates (
    revision_id VARCHAR NOT NULL,
    pair_id VARCHAR NOT NULL,
    a VARCHAR NOT NULL,
    b VARCHAR NOT NULL,
    route VARCHAR,
    band VARCHAR,
    queue VARCHAR NOT NULL,
    features JSON,
    flags JSON,
    sides JSON,
    high_impact JSON,
    escalate_if_not_same BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (revision_id, pair_id)
);
CREATE TABLE IF NOT EXISTS identity_decisions (
    revision_id VARCHAR NOT NULL,
    pair_id VARCHAR NOT NULL,
    decision VARCHAR NOT NULL,
    confidence VARCHAR,
    reason VARCHAR,
    origin VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (revision_id, pair_id)
);
CREATE TABLE IF NOT EXISTS identity_assignments (
    revision_id VARCHAR NOT NULL,
    stage VARCHAR NOT NULL,
    pair_id VARCHAR NOT NULL,
    handle VARCHAR NOT NULL,
    ordinal INTEGER NOT NULL,
    PRIMARY KEY (revision_id, stage, handle)
);
CREATE TABLE IF NOT EXISTS identity_batches (
    batch_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    revision_id VARCHAR NOT NULL,
    state VARCHAR NOT NULL,
    result JSON,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
"""

_AUTOPILOT_DDL = """
CREATE TABLE IF NOT EXISTS run_policy (
    run_id VARCHAR PRIMARY KEY,
    policy JSON NOT NULL,
    backup VARCHAR,
    backup_note VARCHAR,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS run_escalations (
    escalation_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    scope VARCHAR NOT NULL,
    revision_id VARCHAR,
    task_id VARCHAR,
    stage VARCHAR,
    kind VARCHAR NOT NULL,
    summary VARCHAR NOT NULL,
    details JSON,
    wake VARCHAR NOT NULL DEFAULT 'now',
    fired_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    resolved_at TIMESTAMP,
    resolution VARCHAR,
    note VARCHAR
);
"""

_SCHEMA = _SCHEMA_BASE + _MATCHING_DDL + _FINALIZE_OUTCOMES_DDL + _INGEST_RUNS_DDL + _RUN_TASKS_DDL + _RUN_WORKERS_DDL + _RUN_IMPORTS_DDL + _IDENTITY_DDL + _AUTOPILOT_DDL


def _migrate_isolation_waiver(connection: duckdb.DuckDBPyConnection) -> None:
    """Give ``ingest_runs.isolation_waiver`` its NOT NULL DEFAULT FALSE contract.

    DuckDB cannot add a NOT NULL column to an existing table, and it refuses
    ``ALTER COLUMN ... SET NOT NULL`` while ``run_tasks``/``run_workers`` hold
    foreign keys to ``ingest_runs``. Databases that lack the column, or hold the
    nullable variant, are therefore rebuilt atomically from the canonical DDL;
    every legacy run keeps its rows and gets the waiver FALSE. A database that
    already satisfies the contract is left untouched.
    """
    info = {
        row[1]: row
        for row in connection.execute("PRAGMA table_info('ingest_runs')").fetchall()
    }
    if "isolation_waiver" in info and info["isolation_waiver"][3]:
        return
    waiver = (
        "COALESCE(isolation_waiver, FALSE)" if "isolation_waiver" in info else "FALSE"
    )
    connection.execute("BEGIN TRANSACTION")
    try:
        connection.execute(
            f"""CREATE TEMPORARY TABLE _legacy_runs AS
                SELECT run_id, state, debug, scan_complete, blocked_reason,
                       last_error, {waiver} AS isolation_waiver, created_at,
                       updated_at, finished_at
                FROM ingest_runs"""
        )
        connection.execute(
            "CREATE TEMPORARY TABLE _legacy_run_tasks AS SELECT run_id, task_id FROM run_tasks"
        )
        connection.execute(
            """CREATE TEMPORARY TABLE _legacy_run_workers AS
               SELECT association_id, run_id, task_id, worker_id, outcome, created_at
               FROM run_workers"""
        )
        for table in ("run_workers", "run_tasks", "ingest_runs"):
            connection.execute(f"DROP TABLE {table}")
        for ddl in (_INGEST_RUNS_DDL, _RUN_TASKS_DDL, _RUN_WORKERS_DDL):
            connection.execute(ddl)
        connection.execute(
            """INSERT INTO ingest_runs(
                   run_id, state, debug, scan_complete, blocked_reason,
                   last_error, isolation_waiver, created_at, updated_at,
                   finished_at)
               SELECT run_id, state, debug, scan_complete, blocked_reason,
                      last_error, isolation_waiver, created_at, updated_at,
                      finished_at
               FROM _legacy_runs"""
        )
        connection.execute(
            "INSERT INTO run_tasks(run_id, task_id) SELECT run_id, task_id FROM _legacy_run_tasks"
        )
        connection.execute(
            """INSERT INTO run_workers(
                   association_id, run_id, task_id, worker_id, outcome, created_at)
               SELECT association_id, run_id, task_id, worker_id, outcome, created_at
               FROM _legacy_run_workers"""
        )
        for table in ("_legacy_run_workers", "_legacy_run_tasks", "_legacy_runs"):
            connection.execute(f"DROP TABLE {table}")
        connection.execute("COMMIT")
    except BaseException:
        connection.execute("ROLLBACK")
        raise


def _migrate(connection: duckdb.DuckDBPyConnection) -> None:
    """Bring an older task database up to the current schema by adding missing columns, and adopt
    unfinished tasks that belong to no run into a `run_legacy_<revision>` run."""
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
        "issues": "JSON",
        "offered_at": "TIMESTAMP",
        "format_version": "INTEGER",
        "worker_profile": "VARCHAR",
    }
    for name, kind in columns.items():
        if name not in task_columns:
            connection.execute(f"ALTER TABLE tasks ADD COLUMN {name} {kind}")
    _migrate_isolation_waiver(connection)
    revision_columns = {row[1] for row in connection.execute("PRAGMA table_info('revisions')").fetchall()}
    if "supersedes_revision_id" not in revision_columns:
        # A re-run (rerun_stage) clones a revision; the old one is marked superseded.
        connection.execute("ALTER TABLE revisions ADD COLUMN supersedes_revision_id VARCHAR")
    if "target_publication_id" not in revision_columns:
        # Step 5b: a legacy re-run revision publishes under this existing publication.
        connection.execute("ALTER TABLE revisions ADD COLUMN target_publication_id VARCHAR")
    import_columns = {row[1] for row in connection.execute("PRAGMA table_info('run_imports')").fetchall()}
    for name, kind in {"claimed_by": "VARCHAR", "claimed_at": "TIMESTAMP"}.items():
        if name not in import_columns:
            connection.execute(f"ALTER TABLE run_imports ADD COLUMN {name} {kind}")
    escalation_columns = {row[1] for row in connection.execute("PRAGMA table_info('run_escalations')").fetchall()}
    for name, kind in {"wake": "VARCHAR DEFAULT 'now'", "fired_at": "TIMESTAMP", "note": "VARCHAR", "stage": "VARCHAR"}.items():
        if name not in escalation_columns:
            connection.execute(f"ALTER TABLE run_escalations ADD COLUMN {name} {kind}")
    policy_columns = {row[1] for row in connection.execute("PRAGMA table_info('run_policy')").fetchall()}
    for name, kind in {"backup": "VARCHAR", "backup_note": "VARCHAR"}.items():
        if name not in policy_columns:
            connection.execute(f"ALTER TABLE run_policy ADD COLUMN {name} {kind}")
    source_columns = {row[1] for row in connection.execute("PRAGMA table_info('sources')").fetchall()}
    for name, kind in {"archived_path": "VARCHAR", "archived_at": "TIMESTAMP"}.items():
        if name not in source_columns:
            connection.execute(f"ALTER TABLE sources ADD COLUMN {name} {kind}")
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


_PREPARED: set[str] = set()
_PREPARED_LOCK = threading.Lock()


def connect(path: Path) -> duckdb.DuckDBPyConnection:
    """Open a connection; schema and migrations run once per process per file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    key = str(path.resolve())
    existed = path.exists()
    connection = duckdb.connect(str(path))
    try:
        # TIMESTAMP lease values are UTC-naive, including casts from SQL now().
        connection.execute("SET TimeZone = 'UTC'")
        with _PREPARED_LOCK:
            prepared = existed and key in _PREPARED
        if not prepared:
            connection.execute(_SCHEMA)
            _migrate(connection)
            with _PREPARED_LOCK:
                _PREPARED.add(key)
    except BaseException:
        connection.close()
        raise
    return connection


_LOCK_WAITS: deque[float] = deque(maxlen=200)  # this process, last ~200 acquisitions
_LOCK_HOLDS: deque[float] = deque(maxlen=200)
_LOCK_COUNT = 0
_TRACE = threading.local()  # per-thread lock use of the current tool call


def lock_trace_reset() -> None:
    _TRACE.acc = [0, 0.0, 0.0, 0.0]  # acquisitions, total wait, total hold, max wait


def lock_trace_take() -> dict[str, float]:
    n, wait, hold, wmax = getattr(_TRACE, "acc", [0, 0.0, 0.0, 0.0])
    return {"n": n, "wait_ms": round(wait * 1000), "max_wait_ms": round(wmax * 1000), "hold_ms": round(hold * 1000)}


def _pct(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(int(q * len(ordered)), len(ordered) - 1)] if ordered else 0.0


def lock_stats_line() -> str:
    """One line of rolling run-DB lock stats (flock wait and hold time) for this process."""
    waits, holds = list(_LOCK_WAITS), list(_LOCK_HOLDS)
    return (
        f"db_lock n={_LOCK_COUNT} wait p50/p95 {_pct(waits, .5):.2f}/{_pct(waits, .95):.2f}s "
        f"hold p50/p95 {_pct(holds, .5):.2f}/{_pct(holds, .95):.2f}s (last {len(waits)})"
    )


@contextmanager
def locked_connection(path: Path):
    """Open one short-lived writer connection under a project-wide file lock."""
    global _LOCK_COUNT
    lock_path = path.with_suffix(path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as lock:
        asked = time.monotonic()
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        got = time.monotonic()
        try:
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
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            wait, hold = got - asked, time.monotonic() - got
            _LOCK_WAITS.append(wait)
            _LOCK_HOLDS.append(hold)
            _LOCK_COUNT += 1
            acc = getattr(_TRACE, "acc", None)
            if acc is not None:
                acc[0] += 1
                acc[1] += wait
                acc[2] += hold
                acc[3] = max(acc[3], wait)
            if wait > 2.0 or hold > 1.0:
                import logging

                logging.getLogger(__name__).warning(
                    "run DB lock: waited %.1f s, held %.1f s", wait, hold
                )


def compact_database(path: Path, min_free_bytes: int = 16 * 1024 * 1024) -> dict[str, Any]:
    """Rebuild the database file when at least half of it, and at least `min_free_bytes`, is free
    space. DuckDB never returns freed blocks to the file system, so deletes alone leave the file
    large and every connection slow to open. Runs under the project lock: export, import into a
    new file, compare the row count of every table, then replace the old file."""
    import shutil
    import tempfile

    lock_path = path.with_suffix(path.suffix + ".lock")
    if not path.exists():
        return {"compacted": False, "reason": "no database"}
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            connection = connect(path)
            try:
                connection.execute("CHECKPOINT")
                block, total, free = connection.execute(
                    "SELECT block_size, total_blocks, free_blocks FROM pragma_database_size()").fetchone()
                before = path.stat().st_size
                if free * block < min_free_bytes or free * 2 < total:
                    return {"compacted": False, "bytes": before, "free_bytes": free * block}
                tables = [r[0] for r in connection.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY 1").fetchall()]
                counts = {t: connection.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tables}
                work = Path(tempfile.mkdtemp(prefix=".compact-", dir=path.parent))
                try:
                    connection.execute(f"EXPORT DATABASE '{work / 'export'}' (FORMAT PARQUET)")
                    connection.close()
                    fresh = work / path.name
                    target = duckdb.connect(str(fresh))
                    try:
                        target.execute(f"IMPORT DATABASE '{work / 'export'}'")
                        target.execute("CHECKPOINT")
                        copied = {t: target.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tables}
                    finally:
                        target.close()
                    if copied != counts:
                        raise RuntimeError("compaction changed row counts; the database was left as it was")
                    os.replace(fresh, path)
                finally:
                    shutil.rmtree(work, ignore_errors=True)
                return {"compacted": True, "bytes_before": before, "bytes": path.stat().st_size}
            finally:
                try:
                    connection.close()
                except Exception:
                    pass
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

"""Every SQL statement the ingestion service runs against the run database.

Plain functions that take the open ``database`` connection and plain values and
return plain data. The service keeps the ``with self._database()`` blocks, the
transactions and the decisions; this module only holds the statements, so the
storage layout can change without touching the service logic. The module imports
nothing from the service, autopilot, dispatch or rerun code.

Conventions: the first argument of every function is the open connection that
``database.locked_connection`` yielded; functions never open, commit or roll back
a transaction, so a caller composes them inside one ``with self._database()`` block.
Functions are grouped by table family, in this order: runs (ingest_runs, run_tasks,
run_workers, run_last_action), revisions and sources, tasks and claims (tasks and the
aggregation inputs read from them), submissions (task_submissions), imports
(run_imports), comments and review, matching (match_*), identity review
(identity_*) and debug/trace. Names ending in ``_row`` return one tuple or None
(``fetchone``); names ending in ``_rows`` or returning ``list[tuple]`` return
``fetchall`` results. Whenever a function returns tuples that callers index by
position, its docstring names the columns in SELECT order.
"""

from __future__ import annotations

from typing import Any

from .task_rules import _READY_PREDICATE

# --- runs --------------------------------------------------------------------


def insert_run(
    database: Any, run_id: str, debug: bool, isolation_waiver: bool
) -> None:
    database.execute(
        "INSERT INTO ingest_runs(run_id, debug, isolation_waiver) VALUES (?, ?, ?)",
        [run_id, debug, isolation_waiver],
    )


def insert_scan_complete_run(database: Any, run_id: str) -> None:
    database.execute(
        "INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true)", [run_id]
    )


def run_row(database: Any, run_id: str) -> tuple[Any, ...] | None:
    """(state, debug, scan_complete, blocked_reason, last_error, created_at, isolation_waiver)."""
    return database.execute(
        "SELECT state, debug, scan_complete, blocked_reason, last_error, created_at, isolation_waiver FROM ingest_runs WHERE run_id = ?",
        [run_id],
    ).fetchone()


def block_run(database: Any, run_id: str, error_name: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET state = 'blocked', last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
        [error_name, run_id],
    )


def clear_run_block(database: Any, run_id: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET blocked_reason = NULL, updated_at = current_timestamp WHERE run_id = ?",
        [run_id],
    )


def block_run_on_capability(database: Any, run_id: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET blocked_reason = 'worker_capability_unavailable' WHERE run_id = ?",
        [run_id],
    )


def set_run_state(database: Any, run_id: str, state: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET state = ?, updated_at = current_timestamp, finished_at = CASE WHEN ? = 'completed' THEN current_timestamp ELSE NULL END WHERE run_id = ?",
        [state, state, run_id],
    )


def mark_scan_incomplete(database: Any, run_id: str, error_code: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET scan_complete = false, last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
        [error_code, run_id],
    )


def mark_scan_complete(database: Any, run_id: str) -> None:
    database.execute(
        "UPDATE ingest_runs SET scan_complete = true, last_error = NULL, updated_at = current_timestamp WHERE run_id = ?",
        [run_id],
    )


def unfinished_run_ids(database: Any) -> list[str]:
    return [
        row[0]
        for row in database.execute(
            "SELECT run_id FROM ingest_runs WHERE state <> 'completed' ORDER BY created_at, run_id"
        ).fetchall()
    ]


def completed_run_count(database: Any) -> int:
    return database.execute(
        "SELECT count(*) FROM ingest_runs WHERE state = 'completed'"
    ).fetchone()[0]


def run_of_task_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(run_id,) of the run the task belongs to."""
    return database.execute(
        "SELECT run_id FROM run_tasks WHERE task_id = ?",
        [task_id],
    ).fetchone()


def run_of_revision_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(run_id,) of one run that holds a task of the revision."""
    return database.execute(
        """SELECT rt.run_id
           FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           WHERE t.revision_id = ? LIMIT 1""",
        [revision_id],
    ).fetchone()


def ensure_last_action_table(database: Any) -> None:
    database.execute(
        "CREATE TABLE IF NOT EXISTS run_last_action (run_id VARCHAR PRIMARY KEY, action VARCHAR)"
    )


def last_action_row(database: Any, run_id: str) -> tuple[Any, ...] | None:
    """(action,) last recorded for the run."""
    return database.execute(
        "SELECT action FROM run_last_action WHERE run_id = ?", [run_id]
    ).fetchone()


def set_last_action(database: Any, run_id: str, action: str) -> None:
    database.execute(
        "INSERT OR REPLACE INTO run_last_action VALUES (?, ?)",
        [run_id, action],
    )


def worker_outcomes_of_run(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(task_id, worker_id, outcome) of the coordinator's worker reports, oldest first."""
    return database.execute(
        "SELECT task_id, worker_id, outcome FROM run_workers WHERE run_id = ? ORDER BY created_at, association_id",
        [run_id],
    ).fetchall()


def worker_report_count(database: Any, run_id: str) -> int:
    return database.execute(
        "SELECT count(*) FROM run_workers WHERE run_id = ?", [run_id]
    ).fetchone()[0]


def worker_reported(
    database: Any, run_id: str, task_id: str, worker_id: str
) -> bool:
    return (
        database.execute(
            "SELECT 1 FROM run_workers WHERE run_id = ? AND task_id = ? AND worker_id = ?",
            [run_id, task_id, worker_id],
        ).fetchone()
        is not None
    )


def insert_worker_outcome(
    database: Any,
    association_id: str,
    run_id: str,
    task_id: str,
    worker_id: str | None,
    outcome: str,
) -> None:
    database.execute(
        "INSERT INTO run_workers(association_id, run_id, task_id, worker_id, outcome) VALUES (?, ?, ?, ?, ?)",
        [association_id, run_id, task_id, worker_id, outcome],
    )

# --- revisions and sources ---------------------------------------------------


def insert_source(
    database: Any, source_id: str, digest: str, name: str, byte_count: int
) -> None:
    database.execute(
        "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
        [source_id, digest, name, byte_count],
    )


def source_hash_known(database: Any, digest: str) -> bool:
    """True when a revision of this file is in the database or was archived from it."""
    return (
        database.execute("SELECT 1 FROM sources WHERE sha256 = ?", [digest]).fetchone()
        is not None
    ) or archived_hash_known(database, digest)


def source_id_by_hash(database: Any, digest: str) -> str | None:
    row = database.execute(
        "SELECT source_id FROM sources WHERE sha256 = ?", [digest]
    ).fetchone()
    return None if row is None else row[0]


def source_of_revision(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(source_id, sha256, source_name, archived_path) of the revision's source."""
    return database.execute(
        """SELECT s.source_id, s.sha256, s.source_name, s.archived_path
           FROM sources s JOIN revisions r ON r.source_id = s.source_id
           WHERE r.revision_id = ?""",
        [revision_id],
    ).fetchone()


def slim_finalized_revision(database: Any, revision_id: str) -> None:
    """Drop the bulky working rows of a published revision. Kept: the task, run and comment rows
    (run views and late worker reports read them), submission outcomes and diagnostics (autopilot
    statistics), the self decision (it marks matching as done) and `rev:` matches (a later
    finalize of the target turns them into links)."""
    database.execute("DELETE FROM match_candidates WHERE revision_id = ?", [revision_id])
    database.execute("DELETE FROM match_assignments WHERE revision_id = ?", [revision_id])
    database.execute(
        """DELETE FROM match_decisions
           WHERE revision_id = ? AND direction <> 'self'
             AND NOT (direction = 'forward' AND decision = 'match' AND target_id LIKE 'rev:%')""",
        [revision_id],
    )
    database.execute(
        """UPDATE task_submissions SET content = ''
           WHERE content <> '' AND task_id IN (SELECT task_id FROM tasks WHERE revision_id = ?)""",
        [revision_id],
    )
    database.execute(
        "UPDATE tasks SET accepted_content = '' WHERE revision_id = ? AND accepted_content <> ''",
        [revision_id],
    )


def provenance_rows(
    database: Any, revision_id: str
) -> tuple[tuple[Any, ...] | None, list[tuple[Any, ...]]]:
    """What finalize records in the corpus about where a revision came from:
    (sha256, source_name, byte_count, extractor, extractor_version, page_count, run_id) and, per task,
    (stage, state, attempts, prompt_sha256, worker_profile)."""
    head = database.execute(
        """SELECT s.sha256, s.source_name, s.byte_count, r.extractor, r.extractor_version, r.page_count,
                  (SELECT min(rt.run_id) FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   WHERE t.revision_id = r.revision_id)
           FROM revisions r JOIN sources s ON s.source_id = r.source_id
           WHERE r.revision_id = ?""",
        [revision_id],
    ).fetchone()
    tasks = database.execute(
        """SELECT stage, state, attempts, prompt_sha256, worker_profile
           FROM tasks WHERE revision_id = ? ORDER BY created_at, task_id""",
        [revision_id],
    ).fetchall()
    return head, tasks


def mark_source_archived(
    database: Any, relative_path: str, archived_at: Any, source_id: str
) -> None:
    database.execute(
        "UPDATE sources SET archived_path = ?, archived_at = ? WHERE source_id = ?",
        [relative_path, archived_at, source_id],
    )


def insert_revision(
    database: Any,
    revision_id: str,
    source_id: str,
    ingest_id: str,
    extractor: str,
    extractor_version: str,
    page_count: int | None,
    status: str = "processing",
) -> None:
    database.execute(
        "INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version, page_count, source_complete, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            revision_id,
            source_id,
            ingest_id,
            extractor,
            extractor_version,
            page_count,
            True,
            status,
        ],
    )


def set_revision_status(database: Any, revision_id: str, status: str) -> None:
    database.execute(
        "UPDATE revisions SET status = ? WHERE revision_id = ?",
        [status, revision_id],
    )


def running_task_count_of_revision(database: Any, revision_id: str) -> int:
    """Tasks of the revision in state 'running' (claimed by a worker)."""
    return database.execute(
        "SELECT count(*) FROM tasks WHERE revision_id = ? AND state = 'running'", [revision_id]
    ).fetchone()[0]


def abort_open_tasks_of_revision(database: Any, revision_id: str) -> int:
    """Abort the revision's pending and retry_required tasks (rows kept); returns how many."""
    return database.execute(
        """UPDATE tasks SET state = 'aborted', claim_token = NULL, claimed_at = NULL,
               lease_expires_at = NULL, offered_at = NULL
           WHERE revision_id = ? AND state IN ('pending', 'retry_required')""",
        [revision_id],
    ).fetchone()[0]


def mark_matching_pending(database: Any, revision_id: str) -> None:
    database.execute(
        "UPDATE revisions SET status = 'matching_pending' WHERE revision_id = ?",
        [revision_id],
    )


def mark_enriching(database: Any, revision_id: str) -> None:
    database.execute(
        "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status = 'matching_pending'",
        [revision_id],
    )


def mark_enriching_unless_matching_pending(database: Any, revision_id: str) -> None:
    database.execute(
        "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status <> 'matching_pending'",
        [revision_id],
    )


def revision_status_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(status,) of the revision."""
    return database.execute(
        "SELECT status FROM revisions WHERE revision_id = ?", [revision_id]
    ).fetchone()


def revision_status_in_run(
    database: Any, revision_id: str, run_id: str
) -> tuple[Any, ...] | None:
    """The revision's status, only when one of its tasks belongs to the run."""
    return database.execute(
        """SELECT r.status FROM revisions r WHERE r.revision_id = ?
           AND r.revision_id IN (
               SELECT t.revision_id FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ?)""",
        [revision_id, run_id],
    ).fetchone()


def maintenance_revision_row(
    database: Any, revision_or_ingest_id: str
) -> tuple[Any, ...] | None:
    """(revision_id,) of the maintenance revision named by revision id or ingest id."""
    return database.execute(
        "SELECT revision_id FROM revisions WHERE status = 'maintenance' AND (revision_id = ? OR ingest_id = ?)",
        [revision_or_ingest_id, revision_or_ingest_id],
    ).fetchone()


def maintenance_revision_of_run(database: Any, run_id: str) -> tuple[Any, ...] | None:
    """(revision_id,) of the maintenance revision whose ingest id is the run id."""
    return database.execute(
        "SELECT revision_id FROM revisions WHERE ingest_id = ? AND status = 'maintenance'",
        [run_id],
    ).fetchone()


def target_publication_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(target_publication_id, supersedes_revision_id) of the revision; the target is NULL outside
    target mode. Callers use `ArchiveMixin._revision_target`, which also follows superseded revisions."""
    return database.execute(
        "SELECT target_publication_id, supersedes_revision_id FROM revisions WHERE revision_id = ?",
        [revision_id],
    ).fetchone()


def live_revisions_of_run(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(source_id, ingest_id, revision_id, status) of the run's revisions that are not superseded."""
    return database.execute(
        """SELECT DISTINCT r.source_id, r.ingest_id, r.revision_id, r.status
           FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           JOIN revisions r ON r.revision_id = t.revision_id WHERE rt.run_id = ?
             AND r.status <> 'superseded'
           ORDER BY r.revision_id""",
        [run_id],
    ).fetchall()


def other_revision_ids(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(revision_id,) of every revision except the given one, ordered by id."""
    return database.execute(
        "SELECT revision_id FROM revisions WHERE revision_id <> ? ORDER BY revision_id",
        [revision_id],
    ).fetchall()


def live_target_revision_ids(
    database: Any, publication_id: str, sha: str | None
) -> list[str]:
    """Revision ids of the publication's target-mode revisions that are not removed,
    not_a_paper or recorded 'undone', newest first; optionally only with this text sha."""
    query = """SELECT r.revision_id FROM revisions r JOIN sources s ON s.source_id = r.source_id
               WHERE r.target_publication_id = ? AND r.status NOT IN ('removed', 'not_a_paper')
                 AND r.revision_id NOT IN (SELECT revision_id FROM finalize_outcomes WHERE outcome = 'undone')"""
    params: list[Any] = [publication_id]
    if sha is not None:
        query += " AND s.sha256 = ?"
        params.append(sha)
    return [r[0] for r in database.execute(query + " ORDER BY r.created_at DESC", params).fetchall()]


def revisions_awaiting_matching(
    database: Any, run_id: str, only_run: bool
) -> list[tuple[Any, ...]]:
    """(revision_id, status) of ready or matching_pending revisions without a self decision."""
    return database.execute(
        f"""SELECT r.revision_id, r.status FROM revisions r
            WHERE r.status IN ('ready_to_finalize',
                               'ready_to_finalize_with_warnings',
                               'matching_pending')
              AND NOT EXISTS (
                  SELECT 1 FROM match_decisions d
                  WHERE d.revision_id = r.revision_id AND d.direction = 'self')
              {"AND EXISTS (SELECT 1 FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE t.revision_id = r.revision_id AND rt.run_id = ?)" if only_run else ""}
            ORDER BY r.revision_id""",
        [run_id] if only_run else [],
    ).fetchall()


def revisions_ready_to_auto_finalize(database: Any, run_id: str) -> list[str]:
    return [
        row[0]
        for row in database.execute(
            """SELECT DISTINCT r.revision_id FROM run_tasks rt
               JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions r ON r.revision_id = t.revision_id
               WHERE rt.run_id = ?
                 AND r.status IN ('ready_to_finalize', 'ready_to_finalize_with_warnings')
                 AND NOT EXISTS (SELECT 1 FROM revision_comments c
                                 WHERE c.revision_id = r.revision_id
                                   AND (c.kind LIKE 'auto_finalize%'
                                        OR c.kind = 'needs_review'))
               ORDER BY r.revision_id""",
            [run_id],
        ).fetchall()
    ]


def delete_finalize_outcome(database: Any, revision_id: str) -> None:
    database.execute(
        "DELETE FROM finalize_outcomes WHERE revision_id = ?", [revision_id]
    )


def insert_finalize_outcome(
    database: Any, revision_id: str, outcome: str, detail_json: str
) -> None:
    database.execute(
        "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, ?, CAST(? AS JSON))",
        [revision_id, outcome, detail_json],
    )

# --- tasks and claims --------------------------------------------------------

# SET fragment that drops a task's claim, lease and offer (the old token is stale).
CLAIM_CLEARED = "claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL, offered_at = NULL"


def task_format_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(format_version,) of the task; the value is NULL for tasks created before it was stored."""
    return database.execute(
        "SELECT format_version FROM tasks WHERE task_id = ?", [task_id]
    ).fetchone()


def task_exists(database: Any, task_id: str) -> bool:
    return (
        database.execute("SELECT 1 FROM tasks WHERE task_id = ?", [task_id]).fetchone()
        is not None
    )


def insert_task_row(
    database: Any, names: list[str], marks: list[str], values: list[Any]
) -> None:
    database.execute(
        f"INSERT INTO tasks({', '.join(names)}) VALUES ({', '.join(marks)})",
        values,
    )


def link_task_to_run(database: Any, run_id: str, task_id: str) -> None:
    database.execute(
        "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
        [run_id, task_id],
    )


def task_in_run(database: Any, run_id: str, task_id: str) -> bool:
    return (
        database.execute(
            "SELECT 1 FROM run_tasks WHERE run_id = ? AND task_id = ?",
            [run_id, task_id],
        ).fetchone()
        is not None
    )


def task_columns(
    database: Any, task_id: str, *columns: str
) -> dict[str, Any] | None:
    """The named columns of one task row, or None for an unknown task."""
    row = database.execute(
        f"SELECT {', '.join(columns)} FROM tasks WHERE task_id = ?", [task_id]
    ).fetchone()
    return None if row is None else dict(zip(columns, row, strict=True))


def task_state_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(state,) of the task."""
    return database.execute(
        "SELECT state FROM tasks WHERE task_id = ?",
        [task_id],
    ).fetchone()


def task_state(database: Any, task_id: str) -> str:
    return task_state_row(database, task_id)[0]


def task_attempts(database: Any, task_id: str) -> int:
    return database.execute(
        "SELECT attempts FROM tasks WHERE task_id = ?", [task_id]
    ).fetchone()[0]


def task_attempt_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(state, attempts, max_attempts)."""
    return database.execute(
        "SELECT state, attempts, max_attempts FROM tasks WHERE task_id = ?",
        [task_id],
    ).fetchone()


def offered_marker(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(offered_at,) of the task; the value is NULL while the task is not offered."""
    return database.execute(
        "SELECT offered_at FROM tasks WHERE task_id = ?", [task_id]
    ).fetchone()


def claim_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(state, claim_token, lease_expires_at, claimed_at)."""
    return database.execute(
        "SELECT state, claim_token, lease_expires_at, claimed_at FROM tasks WHERE task_id = ?",
        [task_id],
    ).fetchone()


def submit_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(revision_id, stage, attempts, max_attempts, state, claim_token, lease_expires_at,
    input_artifact, phase, accepted_content, last_error_key, same_error_count,
    warning_count, scope_ranges, issues) of the task."""
    return database.execute(
        """SELECT revision_id, stage, attempts, max_attempts, state,
                  claim_token, lease_expires_at, input_artifact, phase,
                  accepted_content, last_error_key, same_error_count,
                  warning_count, scope_ranges, issues
           FROM tasks WHERE task_id = ?""",
        [task_id],
    ).fetchone()


def claim_task(
    database: Any,
    input_sha256: str,
    token: str,
    claimed_at: Any,
    lease_expires_at: Any,
    task_id: str,
) -> None:
    database.execute(
        "UPDATE tasks SET state = 'running', input_sha256 = ?, claim_token = ?, claimed_at = ?, lease_expires_at = ?, offered_at = NULL WHERE task_id = ?",
        [input_sha256, token, claimed_at, lease_expires_at, task_id],
    )


def set_lease(database: Any, lease_expires_at: Any, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ?",
        [lease_expires_at, task_id],
    )


def cap_lease(database: Any, cap: Any, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ? AND lease_expires_at > ?",
        [cap, task_id, cap],
    )


def mark_offered(
    database: Any, offered_at: Any, task_id: str, worker_profile: str | None = None
) -> None:
    """Mark the task offered; `worker_profile` is the profile the offer names (kept for provenance)."""
    database.execute(
        "UPDATE tasks SET offered_at = ?, worker_profile = COALESCE(?, worker_profile) WHERE task_id = ?",
        [offered_at, worker_profile, task_id],
    )


def reoffer_task(database: Any, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET offered_at = NULL WHERE task_id = ? AND state IN ('pending', 'retry_required')",
        [task_id],
    )


def reoffer_open_tasks(database: Any, run_id: str) -> None:
    database.execute(
        """UPDATE tasks SET offered_at = NULL
           WHERE state IN ('pending', 'retry_required')
             AND task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)""",
        [run_id],
    )


def clear_claim_with_attempts(
    database: Any, attempts: int, state: str, task_id: str
) -> None:
    database.execute(
        f"UPDATE tasks SET attempts = ?, state = ?, {CLAIM_CLEARED} WHERE task_id = ?",
        [attempts, state, task_id],
    )


def clear_claim_with_state(database: Any, state: str, task_id: str) -> None:
    database.execute(
        f"UPDATE tasks SET state = ?, {CLAIM_CLEARED} WHERE task_id = ?",
        [state, task_id],
    )


def exclude_task_counting_attempt(database: Any, attempts: int, task_id: str) -> None:
    database.execute(
        f"UPDATE tasks SET attempts = ?, state = 'excluded', {CLAIM_CLEARED} WHERE task_id = ?",
        [attempts, task_id],
    )


def exclude_open_tasks_of_revision(
    database: Any, revision_id: str, except_task_id: str
) -> None:
    database.execute(
        f"""UPDATE tasks SET state = 'excluded', {CLAIM_CLEARED}
            WHERE revision_id = ? AND task_id <> ?
              AND state NOT IN ('accepted', 'accepted_with_warnings')""",
        [revision_id, except_task_id],
    )


def close_front_matter_task(
    database: Any, warning_count: int, issues_json: str, task_id: str
) -> None:
    """Close an abandoned front_matter task as accepted_with_warnings with no records."""
    database.execute(
        f"""UPDATE tasks
           SET state = 'accepted_with_warnings', accepted_at = current_timestamp,
               accepted_content = '', warning_count = ?, issues = CAST(? AS JSON),
               {CLAIM_CLEARED}
           WHERE task_id = ?""",
        [warning_count, issues_json, task_id],
    )


def front_matter_task_row(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(revision_id, state, issues, warning_count) of a front_matter task."""
    return database.execute(
        "SELECT revision_id, state, issues, warning_count FROM tasks WHERE task_id = ? AND stage = 'front_matter'",
        [task_id],
    ).fetchone()


def front_matter_states(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(state, issues) of the revision's front_matter tasks."""
    return database.execute(
        "SELECT state, issues FROM tasks WHERE revision_id = ? AND stage = 'front_matter'",
        [revision_id],
    ).fetchall()


def expired_running_tasks(
    database: Any, run_id: str, now: Any
) -> list[tuple[Any, ...]]:
    """(task_id, attempts, max_attempts, claimed) of running tasks without a live lease."""
    return database.execute(
        """SELECT t.task_id, t.attempts, t.max_attempts, t.claim_token IS NOT NULL
           FROM tasks t
           JOIN run_tasks rt ON rt.task_id = t.task_id
           WHERE rt.run_id = ? AND t.state = 'running'
             AND (t.claim_token IS NULL OR t.lease_expires_at IS NULL OR t.lease_expires_at <= ?)""",
        [run_id, now],
    ).fetchall()


def unblock_ready_dependents(database: Any) -> None:
    database.execute(
        """UPDATE tasks SET state = 'pending' WHERE state = 'blocked'
           AND task_id IN (
               SELECT child.task_id
               FROM tasks child
               JOIN tasks parent
                 ON parent.task_id = child.dependency_task_id
               WHERE parent.state IN ('accepted', 'accepted_with_warnings')
           )"""
    )


def aborted_front_matter_tasks(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(task_id,) of the run's aborted front_matter tasks of live revisions (a dead revision's stay aborted)."""
    return database.execute(
        f"""SELECT t.task_id FROM tasks t
           JOIN run_tasks rt ON rt.task_id = t.task_id
           JOIN revisions r ON r.revision_id = t.revision_id
           WHERE rt.run_id = ? AND t.stage = 'front_matter' AND t.state = 'aborted'
             AND r.status NOT IN {_DEAD_REVISION_STATES}""",
        [run_id],
    ).fetchall()


def revision_is_dead(database: Any, revision_id: str) -> bool:
    """True for a removed, not_a_paper or superseded revision."""
    return database.execute(
        f"SELECT count(*) FROM revisions WHERE revision_id = ? AND status IN {_DEAD_REVISION_STATES}",
        [revision_id],
    ).fetchone()[0] > 0


def excluded_tasks_of_revision(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(task_id,) of the revision's excluded tasks."""
    return database.execute(
        "SELECT task_id FROM tasks WHERE revision_id = ? AND state = 'excluded'",
        [revision_id],
    ).fetchall()


def reopen_task(database: Any, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET state = 'pending', attempts = 0, offered_at = NULL WHERE task_id = ?",
        [task_id],
    )


def aborted_tasks_of_run(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(task_id, revision_id, stage, max_attempts) of aborted non-front_matter tasks of live
    revisions; a removed/not_a_paper/superseded revision's aborted tasks stay aborted (never settled)."""
    return database.execute(
        f"""SELECT t.task_id, t.revision_id, t.stage, t.max_attempts
           FROM tasks t JOIN run_tasks rt ON rt.task_id = t.task_id
           JOIN revisions r ON r.revision_id = t.revision_id
           WHERE rt.run_id = ? AND t.state = 'aborted'
             AND t.stage <> 'front_matter' AND r.status NOT IN {_DEAD_REVISION_STATES}
           ORDER BY t.created_at, t.task_id""",
        [run_id],
    ).fetchall()


def lease_for_settling(
    database: Any,
    attempts: int,
    token: str,
    claimed_at: Any,
    lease_expires_at: Any,
    task_id: str,
) -> None:
    database.execute(
        """UPDATE tasks SET state = 'running', attempts = ?, claim_token = ?,
               claimed_at = ?, lease_expires_at = ?
           WHERE task_id = ?""",
        [attempts, token, claimed_at, lease_expires_at, task_id],
    )


def abort_exhausted_task(database: Any, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET state = 'aborted', attempts = max_attempts, claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL WHERE task_id = ?",
        [task_id],
    )


def snapshot_task_rows(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """Task rows of the run's live revisions (not not_a_paper or superseded): (task_id,
    revision_id, stage, state, attempts, max_attempts, lease_expires_at, claimed (bool),
    phase, scope_start, scope_end, warning_count, offered_at, ready); ready is the ready rule."""
    return database.execute(
        f"""SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts,
                  t.max_attempts, t.lease_expires_at,
                  t.claim_token IS NOT NULL, t.phase,
                  t.scope_start, t.scope_end, t.warning_count, t.offered_at,
                  COALESCE({_READY_PREDICATE}, false)
           FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           JOIN revisions rev ON rev.revision_id = t.revision_id
           LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
           WHERE rt.run_id = ? AND rev.status NOT IN ('not_a_paper', 'superseded')
           ORDER BY (t.stage = 'front_matter'), t.created_at, t.task_id""",
        [run_id],
    ).fetchall()


def unoffered_ready_tasks(
    database: Any, run_id: str, offered_before: Any
) -> list[tuple[Any, ...]]:
    """task_id of the run's ready tasks not offered since `offered_before`."""
    return database.execute(
        f"""SELECT t.task_id
           FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
           WHERE rt.run_id = ? AND {_READY_PREDICATE}
             AND (t.offered_at IS NULL OR t.offered_at <= ?)""",
        [run_id, offered_before],
    ).fetchall()


def task_state_counts_sorted(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(state, count) of the run's tasks, ordered by state."""
    return database.execute(
        """SELECT t.state, count(*) FROM run_tasks rt
           JOIN tasks t ON t.task_id = rt.task_id
           WHERE rt.run_id = ? GROUP BY t.state ORDER BY t.state""",
        [run_id],
    ).fetchall()


def ready_tasks_not_offered_since(
    database: Any, offered_before: Any
) -> list[tuple[Any, ...]]:
    """Ready tasks of every run not offered since `offered_before`, paper by paper:
    (run_id, task_id, revision_id, stage, phase, isolation_waiver, attempts, max_attempts)."""
    return database.execute(
        f"""SELECT rt.run_id, t.task_id, t.revision_id, t.stage, t.phase,
                  r.isolation_waiver, t.attempts, t.max_attempts
           FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           JOIN ingest_runs r ON r.run_id = rt.run_id
           LEFT JOIN tasks parent
             ON parent.task_id = t.dependency_task_id
           LEFT JOIN revisions rv ON rv.revision_id = t.revision_id
           WHERE {_READY_PREDICATE}
             AND (t.offered_at IS NULL OR t.offered_at <= ?)
             AND (rv.status IS NULL OR rv.status NOT IN {_DEAD_REVISION_STATES})
           ORDER BY COALESCE(rv.created_at, t.created_at), t.revision_id,
                    (t.stage = 'front_matter'), t.created_at, t.task_id""",
        [offered_before],
    ).fetchall()


def submission_counts(database: Any, task_ids: list[str]) -> dict[str, int]:
    """Number of submissions per task, for the given tasks (tasks without one are absent)."""
    return dict(database.execute(
        f"SELECT task_id, count(*) FROM task_submissions WHERE task_id IN ({','.join('?' * len(task_ids))}) GROUP BY task_id",
        task_ids,
    ).fetchall())


def count_ready_tasks(database: Any, run_id: str) -> int:
    return database.execute(
        f"""SELECT count(*) FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
           LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
           WHERE rt.run_id = ? AND {_READY_PREDICATE}""",
        [run_id],
    ).fetchone()[0]


def set_task_issues(database: Any, issues_json: str, task_id: str) -> None:
    database.execute(
        "UPDATE tasks SET issues = CAST(? AS JSON) WHERE task_id = ?",
        [issues_json, task_id],
    )


def record_rejection(
    database: Any,
    attempts: int,
    state: str,
    working: str,
    error_key: str,
    repeats: int,
    keep_claim: bool,
    offered_marker_value: Any,
    task_id: str,
) -> None:
    """Count a rejected submission; keep_claim keeps token, claim time and lease."""
    database.execute(
        """UPDATE tasks
           SET attempts = ?, state = ?, accepted_content = ?,
               last_error_key = ?, same_error_count = ?,
               claim_token = CASE WHEN ? THEN claim_token END,
               claimed_at = CASE WHEN ? THEN claimed_at END,
               lease_expires_at = CASE WHEN ? THEN lease_expires_at END,
               offered_at = ?
           WHERE task_id = ?""",
        [
            attempts,
            state,
            working,
            error_key,
            repeats,
            keep_claim,
            keep_claim,
            keep_claim,
            offered_marker_value,
            task_id,
        ],
    )


def mark_task_accepted(
    database: Any,
    attempts: int,
    state: str,
    accepted_content: str,
    warning_count: int,
    task_id: str,
) -> None:
    database.execute(
        """UPDATE tasks
           SET attempts = ?, state = ?, accepted_at = current_timestamp,
               accepted_content = ?, warning_count = ?,
               claim_token = NULL, claimed_at = NULL,
               lease_expires_at = NULL
           WHERE task_id = ?""",
        [attempts, state, accepted_content, warning_count, task_id],
    )


def reopen_for_enrichment(
    database: Any, warning_count: int, prompt_sha256: str, task_id: str
) -> None:
    """Send a bibliography task back to pending for its enrichment phase."""
    database.execute(
        """UPDATE tasks
           SET attempts = 0, state = 'pending', phase = 'enrich',
               input_artifact = 'normalized.bibliography.indexed.txt',
               accepted_content = '', last_error_key = NULL,
               same_error_count = 0, warning_count = ?,
               prompt_sha256 = ?, claim_token = NULL,
               claimed_at = NULL, lease_expires_at = NULL
           WHERE task_id = ?""",
        [warning_count, prompt_sha256, task_id],
    )


def citation_task_scopes(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(task_id, scope_ranges) of the revision's citation shards, in scope order."""
    return database.execute(
        """SELECT task_id, scope_ranges
           FROM tasks
           WHERE revision_id = ? AND stage LIKE 'citations:%'
           ORDER BY scope_start, stage""",
        [revision_id],
    ).fetchall()


def citation_task_contents(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(task_id, accepted_content, state, warning_count) of the citation shards, in scope order."""
    return database.execute(
        """SELECT task_id, accepted_content, state, warning_count
           FROM tasks
           WHERE revision_id = ? AND stage LIKE 'citations:%'
           ORDER BY scope_start, stage""",
        [revision_id],
    ).fetchall()


def enrichment_task_rows(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(task_id, stage, state, accepted_content, scope_ranges) of the context and summary tasks."""
    return database.execute(
        """SELECT task_id, stage, state, accepted_content, scope_ranges
           FROM tasks
           WHERE revision_id = ?
             AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
           ORDER BY stage, scope_start, task_id""",
        [revision_id],
    ).fetchall()


def enrichment_tasks_exist(database: Any, revision_id: str) -> bool:
    return (
        database.execute(
            """SELECT 1 FROM tasks
               WHERE revision_id = ?
                 AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
               LIMIT 1""",
            [revision_id],
        ).fetchone()
        is not None
    )


def bibliography_task_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(task_id,) of the revision's bibliography task, in any state."""
    return database.execute(
        "SELECT task_id FROM tasks WHERE revision_id = ? AND stage = 'bibliography'",
        [revision_id],
    ).fetchone()


def accepted_bibliography_task(
    database: Any, revision_id: str
) -> tuple[Any, ...] | None:
    """(task_id,) of the revision's bibliography task when it is accepted (with or without warnings)."""
    return database.execute(
        """SELECT task_id FROM tasks
           WHERE revision_id = ? AND stage = 'bibliography'
             AND state IN ('accepted', 'accepted_with_warnings')""",
        [revision_id],
    ).fetchone()


def matching_task_states(database: Any, revision_id: str) -> list[str]:
    return [
        row[0]
        for row in database.execute(
            "SELECT state FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%'",
            [revision_id],
        ).fetchall()
    ]


def stage_warning_counts(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(stage, warning_count) of every task of the revision."""
    return database.execute(
        "SELECT stage, warning_count FROM tasks WHERE revision_id = ?",
        [revision_id],
    ).fetchall()


def issue_rows_of_revision(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(task_id, issues) of the revision's tasks that carry issues, oldest first."""
    return database.execute(
        """SELECT task_id, issues FROM tasks
           WHERE revision_id = ? AND issues IS NOT NULL
           ORDER BY created_at, task_id""",
        [revision_id],
    ).fetchall()


def issue_rows_of_revisions(
    database: Any, revision_ids: list[str]
) -> list[tuple[Any, ...]]:
    """(revision_id, task_id, issues) of several revisions' tasks that carry issues."""
    marks = ", ".join("?" * len(revision_ids))
    return database.execute(
        f"""SELECT revision_id, task_id, issues FROM tasks
            WHERE revision_id IN ({marks}) AND issues IS NOT NULL
            ORDER BY created_at, task_id""",
        revision_ids,
    ).fetchall()


def issue_values_of_revision(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(issues,) of each of the revision's tasks that has issues (JSON text or value)."""
    return database.execute(
        "SELECT issues FROM tasks WHERE revision_id = ? AND issues IS NOT NULL",
        [revision_id],
    ).fetchall()

# --- submissions -------------------------------------------------------------


def insert_submission(
    database: Any,
    submission_id: str,
    task_id: str,
    attempt: int,
    content: str,
    outcome: str,
    diagnostics_json: str,
) -> None:
    database.execute(
        "INSERT INTO task_submissions(submission_id, task_id, attempt, content, outcome, diagnostics, created_at) VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), current_timestamp)",
        [submission_id, task_id, attempt, content, outcome, diagnostics_json],
    )


def last_submission_outcome(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(outcome,) of the task's newest submission row."""
    return database.execute(
        "SELECT outcome FROM task_submissions WHERE task_id = ? ORDER BY created_at DESC, attempt DESC LIMIT 1",
        [task_id],
    ).fetchone()


def last_submission_diagnostics(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(outcome, diagnostics) of the task's newest submission."""
    return database.execute(
        "SELECT outcome, diagnostics FROM task_submissions WHERE task_id = ? ORDER BY created_at DESC, attempt DESC LIMIT 1",
        [task_id],
    ).fetchone()


def last_attempt_diagnostics(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """Diagnostics of the last real attempt (not a release, decline or reopen)."""
    return database.execute(
        "SELECT diagnostics FROM task_submissions WHERE task_id = ? AND outcome NOT IN ('released_on_report', 'declined_cannot_complete', 'declined_not_a_paper', 'reopened') ORDER BY attempt DESC, created_at DESC LIMIT 1",
        [task_id],
    ).fetchone()


def last_rejected_content(database: Any, task_id: str) -> tuple[Any, ...] | None:
    """(content,) of the task's newest retry_required submission."""
    return database.execute(
        "SELECT content FROM task_submissions WHERE task_id = ? AND outcome = 'retry_required' ORDER BY attempt DESC, created_at DESC LIMIT 1",
        [task_id],
    ).fetchone()


def submission_diagnostics_of_task(database: Any, task_id: str) -> list[tuple[Any, ...]]:
    """(diagnostics,) of every submission of the task, in no guaranteed order."""
    return database.execute(
        "SELECT diagnostics FROM task_submissions WHERE task_id = ?",
        [task_id],
    ).fetchall()


def not_a_paper_reason_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(content,) of the revision's newest declined_not_a_paper submission (the decline reason)."""
    return database.execute(
        """SELECT s.content FROM task_submissions s
           JOIN tasks t ON t.task_id = s.task_id
           WHERE t.revision_id = ? AND s.outcome = 'declined_not_a_paper'
           ORDER BY s.created_at DESC, s.attempt DESC LIMIT 1""",
        [revision_id],
    ).fetchone()

# --- imports -----------------------------------------------------------------


def count_queued_imports(database: Any) -> int:
    return database.execute(
        "SELECT count(*) FROM run_imports WHERE state = 'queued'"
    ).fetchone()[0]


def count_queued_imports_of_run(database: Any, run_id: str) -> int:
    return database.execute(
        "SELECT count(*) FROM run_imports WHERE run_id = ? AND state = 'queued'",
        [run_id],
    ).fetchone()[0]


def delete_failed_imports(database: Any, run_id: str) -> None:
    database.execute(
        "DELETE FROM run_imports WHERE run_id = ? AND state = 'failed'",
        [run_id],
    )


def active_import_hashes(database: Any, run_id: str) -> set[str]:
    return {
        row[0]
        for row in database.execute(
            "SELECT sha256 FROM run_imports WHERE run_id = ? AND state IN ('queued', 'converting')",
            [run_id],
        ).fetchall()
    }


def insert_import(
    database: Any,
    import_id: str,
    run_id: str,
    name: str,
    digest: str,
    size: int,
    mtime_ns: int,
) -> None:
    database.execute(
        "INSERT INTO run_imports(import_id, run_id, source_name, sha256, byte_count, mtime_ns) VALUES (?, ?, ?, ?, ?, ?)",
        [import_id, run_id, name, digest, size, mtime_ns],
    )


def import_counts(database: Any, run_id: str) -> tuple[int, int]:
    """(queued or converting, failed) import rows of the run."""
    return database.execute(
        """SELECT count(*) FILTER (WHERE state IN ('queued', 'converting')),
                  count(*) FILTER (WHERE state = 'failed')
           FROM run_imports WHERE run_id = ?""",
        [run_id],
    ).fetchone()


def first_failed_import_error(database: Any, run_id: str) -> str:
    return database.execute(
        "SELECT error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY updated_at, import_id LIMIT 1",
        [run_id],
    ).fetchone()[0]


def next_queued_import(database: Any, run_id: str | None) -> tuple[Any, ...] | None:
    """(import_id, run_id, source_name, sha256, isolation_waiver) of the oldest queued file."""
    return database.execute(
        """SELECT i.import_id, i.run_id, i.source_name, i.sha256, r.isolation_waiver
           FROM run_imports i JOIN ingest_runs r ON r.run_id = i.run_id
           WHERE i.state = 'queued' AND (? IS NULL OR i.run_id = ?)
           ORDER BY i.created_at, i.source_name, i.import_id LIMIT 1""",
        [run_id, run_id],
    ).fetchone()


def mark_import_converting(
    database: Any, owner: str, claimed_at: Any, import_id: str
) -> None:
    database.execute(
        "UPDATE run_imports SET state = 'converting', claimed_by = ?, claimed_at = ?, updated_at = current_timestamp WHERE import_id = ?",
        [owner, claimed_at, import_id],
    )


def mark_import_skipped(database: Any, import_id: str) -> None:
    database.execute(
        "UPDATE run_imports SET state = 'skipped', updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
        [import_id],
    )


def mark_import_failed(database: Any, error: str, import_id: str) -> None:
    database.execute(
        "UPDATE run_imports SET state = 'failed', error = ?, updated_at = current_timestamp WHERE import_id = ?",
        [error, import_id],
    )


def mark_import_imported(database: Any, revision_id: str, import_id: str) -> None:
    database.execute(
        "UPDATE run_imports SET state = 'imported', revision_id = ?, updated_at = current_timestamp WHERE import_id = ?",
        [revision_id, import_id],
    )


def delete_queued_imports(database: Any, run_id: str) -> None:
    database.execute(
        "DELETE FROM run_imports WHERE run_id = ? AND state = 'queued'",
        [run_id],
    )


def converting_imports(database: Any, run_id: str | None) -> list[tuple[Any, ...]]:
    """(import_id, claimed_by, claimed_at) of converting rows, one run or all."""
    query = "SELECT import_id, claimed_by, claimed_at FROM run_imports WHERE state = 'converting'"
    params: list[Any] = []
    if run_id is not None:
        query += " AND run_id = ?"
        params.append(run_id)
    return database.execute(query, params).fetchall()


def requeue_import(database: Any, import_id: str) -> None:
    database.execute(
        "UPDATE run_imports SET state = 'queued', claimed_by = NULL, claimed_at = NULL, updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
        [import_id],
    )


def import_state_counts(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(state, count) of the run's import rows, unordered."""
    return database.execute(
        "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state",
        [run_id],
    ).fetchall()


def import_state_counts_sorted(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(state, count) of the run's import rows, ordered by state."""
    return database.execute(
        "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state ORDER BY state",
        [run_id],
    ).fetchall()


def failed_import_files(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(source_name, error) of the run's failed imports."""
    return database.execute(
        "SELECT source_name, error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY source_name",
        [run_id],
    ).fetchall()

# --- comments and review -----------------------------------------------------


def ensure_comments_table(database: Any) -> None:
    database.execute(
        """CREATE TABLE IF NOT EXISTS revision_comments (
               comment_id VARCHAR PRIMARY KEY,
               revision_id VARCHAR NOT NULL,
               task_id VARCHAR,
               kind VARCHAR NOT NULL,
               comment VARCHAR NOT NULL,
               created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
           )"""
    )


def insert_comment(
    database: Any,
    comment_id: str,
    revision_id: str,
    task_id: str | None,
    kind: str,
    comment: str,
) -> None:
    database.execute(
        "INSERT INTO revision_comments(comment_id, revision_id, task_id, kind, comment) VALUES (?, ?, ?, ?, ?)",
        [comment_id, revision_id, task_id, kind, comment],
    )


def comment_rows_of_revisions(
    database: Any, revision_ids: list[str]
) -> list[tuple[Any, ...]]:
    """(revision_id, task_id, kind, comment) of several revisions, oldest first."""
    marks = ", ".join("?" * len(revision_ids))
    return database.execute(
        f"""SELECT revision_id, task_id, kind, comment FROM revision_comments
            WHERE revision_id IN ({marks}) ORDER BY created_at, comment_id""",
        revision_ids,
    ).fetchall()


def recent_finalize_deferrals(
    database: Any, revision_id: str, within_seconds: float
) -> int:
    """Open finalize_deferred comments younger than `within_seconds`."""
    return database.execute(
        "SELECT count(*) FROM revision_comments WHERE revision_id = ? AND kind = 'finalize_deferred' "
        "AND created_at > current_timestamp::TIMESTAMP - to_seconds(CAST(? AS DOUBLE))",
        [revision_id, within_seconds],
    ).fetchone()[0]


def finalize_deferral_count(database: Any, revision_id: str) -> int:
    return database.execute(
        "SELECT count(*) FROM revision_comments WHERE revision_id = ? AND kind = 'finalize_deferred'",
        [revision_id],
    ).fetchone()[0]


def close_finalize_deferrals(database: Any, revision_id: str) -> None:
    database.execute(
        "UPDATE revision_comments SET kind = 'finalize_deferred_closed' "
        "WHERE revision_id = ? AND kind = 'finalize_deferred'", [revision_id],
    )


def open_revision_escalations(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(escalation_id,) of the revision's unresolved revision-scope escalations."""
    return database.execute(
        "SELECT escalation_id FROM run_escalations WHERE revision_id = ? AND scope = 'revision' AND resolved_at IS NULL",
        [revision_id],
    ).fetchall()


def resolve_revision_escalations(
    database: Any, resolved_at: Any, revision_id: str
) -> None:
    database.execute(
        "UPDATE run_escalations SET resolved_at = ?, resolution = 'finalized_manually' "
        "WHERE revision_id = ? AND scope = 'revision' AND resolved_at IS NULL",
        [resolved_at, revision_id],
    )


def ensure_review_fingerprints_table(database: Any) -> None:
    database.execute(
        """CREATE TABLE IF NOT EXISTS run_review_fingerprints (
               run_id VARCHAR NOT NULL,
               revision_id VARCHAR NOT NULL,
               fingerprint VARCHAR NOT NULL,
               PRIMARY KEY (run_id, revision_id)
           )"""
    )


def review_fingerprints(database: Any, run_id: str) -> dict[str, str]:
    """revision_id -> fingerprint of what the previous reply showed."""
    return {
        row[0]: row[1]
        for row in database.execute(
            "SELECT revision_id, fingerprint FROM run_review_fingerprints WHERE run_id = ?",
            [run_id],
        ).fetchall()
    }


def delete_review_fingerprints(database: Any, run_id: str) -> None:
    database.execute(
        "DELETE FROM run_review_fingerprints WHERE run_id = ?", [run_id]
    )


def insert_review_fingerprints(database: Any, rows: list[list[Any]]) -> None:
    database.executemany(
        "INSERT INTO run_review_fingerprints VALUES (?, ?, ?)",
        rows,
    )

# --- matching ----------------------------------------------------------------


def self_decision_exists(database: Any, revision_id: str) -> bool:
    return (
        database.execute(
            "SELECT 1 FROM match_decisions WHERE revision_id = ? AND direction = 'self'",
            [revision_id],
        ).fetchone()
        is not None
    )


def insert_no_self_decision(database: Any, revision_id: str) -> None:
    database.execute(
        """INSERT INTO match_decisions(revision_id, direction, item_id,
               decision, origin, score, signals)
           VALUES (?, 'self', 'self', 'none', 'auto', 0, CAST('{}' AS JSON))""",
        [revision_id],
    )


def insert_match_candidate(
    database: Any,
    revision_id: str,
    direction: str,
    item_id: str,
    target_id: str,
    score: float,
    signals_json: str,
    target_json: str,
    rank: int,
) -> None:
    database.execute(
        """INSERT INTO match_candidates(revision_id, direction,
               item_id, target_id, score, signals, target, rank)
           VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?)""",
        [
            revision_id,
            direction,
            item_id,
            target_id,
            score,
            signals_json,
            target_json,
            rank,
        ],
    )


def insert_auto_match_decision(
    database: Any,
    revision_id: str,
    direction: str,
    item_id: str,
    decision: str,
    target_id: str | None,
    confidence: str | None,
    score: float,
    signals_json: str,
) -> None:
    database.execute(
        """INSERT INTO match_decisions(revision_id, direction, item_id,
               decision, target_id, origin, confidence, score, signals)
           VALUES (?, ?, ?, ?, ?, 'auto', ?, ?, CAST(? AS JSON))""",
        [
            revision_id,
            direction,
            item_id,
            decision,
            target_id,
            confidence,
            score,
            signals_json,
        ],
    )


def insert_match_decision_once(
    database: Any,
    revision_id: str,
    direction: str,
    item_id: str,
    decision: str,
    target_id: str | None,
    origin: str,
    confidence: str | None,
    score: float,
    signals_json: str,
) -> None:
    """Insert a decision unless the item already has one."""
    database.execute(
        """INSERT INTO match_decisions(revision_id, direction, item_id,
               decision, target_id, origin, confidence, score, signals)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))
           ON CONFLICT DO NOTHING""",
        [
            revision_id,
            direction,
            item_id,
            decision,
            target_id,
            origin,
            confidence,
            score,
            signals_json,
        ],
    )


def insert_matching_task(
    database: Any,
    task_id: str,
    revision_id: str,
    stage: str,
    dependency_task_id: str,
    max_attempts: int,
    scope_start: int | None,
    scope_end: int | None,
    scope_ranges_json: str,
    prompt_sha256: str,
) -> None:
    database.execute(
        """INSERT INTO tasks(
               task_id, revision_id, stage, state, dependency_task_id,
               max_attempts, phase, scope_start, scope_end, scope_ranges,
               input_artifact, output_artifact, prompt_sha256
           ) VALUES (
               ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
               'normalized.bibliography.txt', 'matches.json', ?
           )""",
        [
            task_id,
            revision_id,
            stage,
            dependency_task_id,
            max_attempts,
            scope_start,
            scope_end,
            scope_ranges_json,
            prompt_sha256,
        ],
    )


def insert_match_assignment(
    database: Any,
    revision_id: str,
    stage: str,
    direction: str,
    item_id: str,
    handle: str,
    ordinal: int,
) -> None:
    database.execute(
        """INSERT INTO match_assignments(revision_id, stage,
               direction, item_id, handle, ordinal)
           VALUES (?, ?, ?, ?, ?, ?)""",
        [revision_id, stage, direction, item_id, handle, ordinal],
    )


def match_assignment_rows(
    database: Any, revision_id: str, stage: str
) -> list[tuple[Any, ...]]:
    """(direction, item_id, handle) assigned to the matching task, in order."""
    return database.execute(
        """SELECT direction, item_id, handle FROM match_assignments
           WHERE revision_id = ? AND stage = ? ORDER BY ordinal""",
        [revision_id, stage],
    ).fetchall()


def match_candidate_rows(
    database: Any, revision_id: str, direction: str, item_id: str
) -> list[tuple[Any, ...]]:
    """(target_id, score, signals, target, rank) of one item's frozen offers, best first."""
    return database.execute(
        """SELECT target_id, score, signals, target, rank
           FROM match_candidates
           WHERE revision_id = ? AND direction = ? AND item_id = ?
           ORDER BY rank""",
        [revision_id, direction, item_id],
    ).fetchall()


def undecided_match_item_exists(database: Any, revision_id: str) -> bool:
    """True while an assigned item has no decision yet."""
    return (
        database.execute(
            """SELECT 1 FROM match_assignments a
               WHERE a.revision_id = ? AND NOT EXISTS (
                   SELECT 1 FROM match_decisions d
                   WHERE d.revision_id = a.revision_id
                     AND d.direction = a.direction AND d.item_id = a.item_id)""",
            [revision_id],
        ).fetchone()
        is not None
    )


def match_decision_rows(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(direction, item_id, decision, target_id, origin, confidence, score, signals) of the
    revision's stored matching decisions, unordered."""
    return database.execute(
        """SELECT direction, item_id, decision, target_id, origin,
                  confidence, score, signals
           FROM match_decisions WHERE revision_id = ?""",
        [revision_id],
    ).fetchall()


def match_review_rows(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """(direction, item_id, decision, target_id, origin, confidence, score) of the revision's
    matching decisions, ordered by direction and item_id (no signals)."""
    return database.execute(
        """SELECT direction, item_id, decision, target_id, origin, confidence, score
           FROM match_decisions WHERE revision_id = ? ORDER BY direction, item_id""",
        [revision_id],
    ).fetchall()

# --- identity review ---------------------------------------------------------


def insert_identity_candidate(database: Any, values: list[Any]) -> None:
    """values: revision_id, pair_id, a, b, route, band, queue, features, flags, sides,
    high_impact (the four JSON ones as text), escalate_if_not_same."""
    database.execute(
        """INSERT INTO identity_candidates(revision_id, pair_id, a, b, route,
               band, queue, features, flags, sides, high_impact, escalate_if_not_same)
           VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON),
                   CAST(? AS JSON), CAST(? AS JSON), ?)""",
        values,
    )


def insert_identity_task(
    database: Any,
    task_id: str,
    revision_id: str,
    stage: str,
    max_attempts: int,
    prompt_sha256: str,
) -> None:
    database.execute(
        """INSERT INTO tasks(task_id, revision_id, stage, state, max_attempts,
               phase, prompt_sha256)
           VALUES (?, ?, ?, 'pending', ?, 'main', ?)""",
        [task_id, revision_id, stage, max_attempts, prompt_sha256],
    )


def insert_identity_assignment(
    database: Any, revision_id: str, stage: str, pair_id: str, handle: str, ordinal: int
) -> None:
    database.execute(
        """INSERT INTO identity_assignments(revision_id, stage, pair_id, handle, ordinal)
           VALUES (?, ?, ?, ?, ?)""",
        [revision_id, stage, pair_id, handle, ordinal],
    )


def store_identity_decision(
    database: Any, revision_id: str, pair_id: str, decision: str,
    confidence: str | None, reason: str | None, origin: str, *, protect_manual: bool = False,
) -> None:
    """Insert or replace a pair's decision; `protect_manual` leaves a manual one alone."""
    database.execute(
        """INSERT INTO identity_decisions(revision_id, pair_id, decision, confidence,
               reason, origin) VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT (revision_id, pair_id) DO UPDATE SET decision = excluded.decision,
               confidence = excluded.confidence, reason = excluded.reason,
               origin = excluded.origin, created_at = now()"""
        + (" WHERE identity_decisions.origin <> 'manual'" if protect_manual else ""),
        [revision_id, pair_id, decision, confidence, reason, origin],
    )


def identity_decisions(database: Any, revision_id: str) -> dict[str, tuple[Any, ...]]:
    """pair_id -> (decision, confidence, reason, origin) of the stored decisions."""
    return {
        row[0]: row[1:]
        for row in database.execute(
            "SELECT pair_id, decision, confidence, reason, origin FROM identity_decisions WHERE revision_id = ?",
            [revision_id],
        ).fetchall()
    }


def identity_candidate_rows(database: Any, revision_id: str) -> list[tuple[Any, ...]]:
    """Every stored candidate pair of the revision, ordered by pair_id: (pair_id, a, b, route,
    band, queue, features, flags, sides, high_impact, escalate_if_not_same, handle); the
    last column (handle) is NULL."""
    return database.execute(
        """SELECT pair_id, a, b, route, band, queue, features, flags, sides,
                  high_impact, escalate_if_not_same, NULL
           FROM identity_candidates WHERE revision_id = ? ORDER BY pair_id""",
        [revision_id],
    ).fetchall()


def identity_shard_rows(
    database: Any, revision_id: str, stage: str
) -> list[tuple[Any, ...]]:
    """The candidate pairs assigned to one identity task, in handle order: the same columns as
    identity_candidate_rows, with the assigned handle last."""
    return database.execute(
        """SELECT c.pair_id, c.a, c.b, c.route, c.band, c.queue, c.features, c.flags,
                  c.sides, c.high_impact, c.escalate_if_not_same, s.handle
           FROM identity_assignments s JOIN identity_candidates c
             ON c.revision_id = s.revision_id AND c.pair_id = s.pair_id
           WHERE s.revision_id = ? AND s.stage = ? ORDER BY s.ordinal""",
        [revision_id, stage],
    ).fetchall()


def record_identity_retry(
    database: Any, attempts: int, content: str, offered_marker_value: Any, task_id: str
) -> None:
    database.execute(
        """UPDATE tasks SET attempts = ?, state = 'running', accepted_content = ?,
               last_error_key = 'identity_decisions', offered_at = ? WHERE task_id = ?""",
        [attempts, content, offered_marker_value, task_id],
    )


def accept_identity_task(
    database: Any,
    attempts: int,
    state: str,
    content: str,
    warning_count: int,
    task_id: str,
) -> None:
    database.execute(
        """UPDATE tasks SET attempts = ?, state = ?, accepted_at = current_timestamp,
               accepted_content = ?, warning_count = ?, claim_token = NULL,
               claimed_at = NULL, lease_expires_at = NULL WHERE task_id = ?""",
        [attempts, state, content, warning_count, task_id],
    )


def identity_revision_of_pair(
    database: Any, pair_id: str, run_id: str | None
) -> list[tuple[Any, ...]]:
    """(revision_id,) of the newest revision holding the pair (of the run, when given), as a 0 or 1
    row list."""
    return database.execute(
        """SELECT c.revision_id FROM identity_candidates c
           JOIN revisions r ON r.revision_id = c.revision_id
           WHERE c.pair_id = ? AND (? IS NULL OR r.ingest_id = ?)
           ORDER BY r.created_at DESC, r.revision_id DESC LIMIT 1""",
        [pair_id, run_id, run_id],
    ).fetchall()


def delete_identity_batch(database: Any, batch_id: str) -> None:
    database.execute("DELETE FROM identity_batches WHERE batch_id = ?", [batch_id])


def insert_applied_identity_batch(
    database: Any, batch_id: str, run_id: str, revision_id: str, result_json: str
) -> None:
    database.execute(
        "INSERT INTO identity_batches(batch_id, run_id, revision_id, state, result) VALUES (?, ?, ?, 'applied', CAST(? AS JSON))",
        [batch_id, run_id, revision_id, result_json],
    )


def mark_identity_batch_undone(database: Any, batch_id: str) -> None:
    database.execute(
        "UPDATE identity_batches SET state = 'undone' WHERE batch_id = ?", [batch_id]
    )

# --- debug / trace -----------------------------------------------------------


def trace_run_by_id(database: Any, run_id: str) -> list[tuple[Any, ...]]:
    """(run_id, debug) of the run, as a 0 or 1 row list."""
    return database.execute(
        "SELECT run_id, debug FROM ingest_runs WHERE run_id = ?",
        [run_id],
    ).fetchall()


def trace_runs_of_task(database: Any, task_id: str) -> list[tuple[Any, ...]]:
    """(run_id, debug) of the runs that contain the task."""
    return database.execute(
        "SELECT r.run_id, r.debug FROM ingest_runs r JOIN run_tasks rt ON rt.run_id = r.run_id WHERE rt.task_id = ?",
        [task_id],
    ).fetchall()


def trace_runs_open(database: Any) -> list[tuple[Any, ...]]:
    """(run_id, debug) of every run that is not completed."""
    return database.execute(
        "SELECT run_id, debug FROM ingest_runs WHERE state <> 'completed'"
    ).fetchall()


# ---- archive: a finished paper leaves the ingestion database --------------------------------

# Tables that hold rows of one revision, in the order they can be inserted again.
# (table, WHERE clause over :rev) ; task-scoped tables go through the revision's tasks.
_TASKS_OF = "task_id IN (SELECT task_id FROM tasks WHERE revision_id = ?)"
_REVISION_TABLES: tuple[tuple[str, str], ...] = (
    ("sources", "source_id IN (SELECT source_id FROM revisions WHERE revision_id = ?)"),
    ("revisions", "revision_id = ?"),
    ("tasks", "revision_id = ?"),
    ("task_submissions", _TASKS_OF),
    ("run_tasks", _TASKS_OF),
    ("run_workers", _TASKS_OF),
    ("match_candidates", "revision_id = ?"),
    ("match_assignments", "revision_id = ?"),
    ("match_decisions", "revision_id = ?"),
    ("revision_comments", "revision_id = ?"),
    ("run_escalations", "revision_id = ?"),
    ("finalize_outcomes", "revision_id = ?"),
    ("run_imports", "revision_id = ?"),
)
_OPEN_TASK_STATES = "('pending', 'running', 'retry_required', 'blocked')"
_DEAD_REVISION_STATES = "('removed', 'not_a_paper', 'superseded')"


def _tables(database: Any) -> set[str]:
    return {r[0] for r in database.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}


def ensure_archive_ledger(database: Any) -> None:
    database.execute(
        """CREATE TABLE IF NOT EXISTS archived_revisions (
               revision_id VARCHAR PRIMARY KEY,
               run_id VARCHAR,
               outcome VARCHAR NOT NULL,
               publication_id VARCHAR,
               source_name VARCHAR,
               sha256 VARCHAR,
               archived_at TIMESTAMP NOT NULL DEFAULT current_timestamp
           )"""
    )


def archive_candidates(database: Any) -> list[tuple[Any, ...]]:
    """(revision_id, status) of revisions none of whose runs is still working, oldest first.

    A run is still working while it has an open task of a live revision, a queued or converting
    import, or, for an autopilot run, no open 'done' report. Identity-review revisions
    ('maintenance') are never candidates. Whether a ready revision is published is the caller's
    question to the corpus."""
    have = _tables(database)
    busy = [
        f"""SELECT rt.run_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
            JOIN revisions r ON r.revision_id = t.revision_id
            WHERE t.state IN {_OPEN_TASK_STATES} AND r.status NOT IN {_DEAD_REVISION_STATES}""",
        "SELECT run_id FROM run_imports WHERE state IN ('queued', 'converting')",
    ]
    if {"run_policy", "run_escalations"} <= have:
        busy.append(
            """SELECT p.run_id FROM run_policy p WHERE NOT EXISTS (
                   SELECT 1 FROM run_escalations e WHERE e.run_id = p.run_id AND e.scope = 'run'
                     AND e.kind = 'done' AND e.resolved_at IS NULL)"""
        )
    return database.execute(
        f"""WITH busy AS ({' UNION '.join(busy)})
            SELECT r.revision_id, r.status FROM revisions r
            WHERE r.status <> 'maintenance' AND NOT EXISTS (
                SELECT 1 FROM tasks t JOIN run_tasks rt ON rt.task_id = t.task_id
                WHERE t.revision_id = r.revision_id AND rt.run_id IN (SELECT run_id FROM busy))
            ORDER BY r.created_at, r.revision_id"""
    ).fetchall()


def revision_state_dump(database: Any, revision_id: str) -> dict[str, dict[str, Any]]:
    """Every row of the revision, per table as {"columns": [...], "rows": [[...]]} with values as
    text, numbers, booleans or None, so the result can be written as JSON and inserted again."""
    have = _tables(database)
    dump: dict[str, dict[str, Any]] = {}
    for table, where in _REVISION_TABLES:
        if table not in have:
            continue
        cursor = database.execute(f'SELECT * FROM "{table}" WHERE {where}', [revision_id])
        columns = [d[0] for d in cursor.description]
        rows = [
            [v if v is None or isinstance(v, (str, int, float, bool)) else str(v) for v in row]
            for row in cursor.fetchall()
        ]
        if rows:
            dump[table] = {"columns": columns, "rows": rows}
    return dump


def revision_state_restore(database: Any, dump: dict[str, dict[str, Any]], tables: tuple[str, ...]) -> None:
    """Insert dumped rows of the named tables again; rows that are already there are left alone."""
    for table in tables:
        part = dump.get(table)
        if not part:
            continue
        columns = ", ".join(f'"{c}"' for c in part["columns"])
        marks = ", ".join("?" * len(part["columns"]))
        database.executemany(
            f'INSERT INTO "{table}"({columns}) VALUES ({marks}) ON CONFLICT DO NOTHING', part["rows"]
        )


# DuckDB checks a foreign key against rows deleted earlier in the same transaction, so a
# revision leaves in three transactions: rows that point at tasks, the tasks, the revision.
RESTORE_STEPS: tuple[tuple[str, ...], ...] = (
    ("sources",), ("revisions",), ("tasks",),
    tuple(t for t, _ in _REVISION_TABLES if t not in {"sources", "revisions", "tasks"}),
)


def delete_revision_leaves(database: Any, revision_id: str) -> None:
    """Step 1 of 3: rows that hang off the revision or its tasks. Matches that wait for a revision
    which is not published yet (`rev:` targets) stay; `delete_stale_rev_matches` drops them later."""
    have = _tables(database)
    for table, where in _REVISION_TABLES:
        if table in {"sources", "revisions", "tasks", "match_decisions"} or table not in have:
            continue
        database.execute(f'DELETE FROM "{table}" WHERE {where}', [revision_id])
    database.execute(
        """DELETE FROM match_decisions WHERE revision_id = ?
             AND NOT (direction = 'forward' AND decision = 'match' AND target_id LIKE 'rev:%'
                      AND substr(target_id, 5) IN (SELECT revision_id FROM revisions))""",
        [revision_id],
    )


def delete_revision_tasks(database: Any, revision_id: str) -> None:
    """Step 2 of 3."""
    database.execute("DELETE FROM tasks WHERE revision_id = ?", [revision_id])


def delete_revision_row(database: Any, revision_id: str) -> str | None:
    """Step 3 of 3: the revision row; returns its source id when no other revision uses it."""
    row = database.execute("SELECT source_id FROM revisions WHERE revision_id = ?", [revision_id]).fetchone()
    database.execute("DELETE FROM revisions WHERE revision_id = ?", [revision_id])
    if row is None:
        return None
    shared = database.execute("SELECT 1 FROM revisions WHERE source_id = ?", [row[0]]).fetchone()
    return None if shared else row[0]


def delete_source(database: Any, source_id: str) -> None:
    database.execute(
        "DELETE FROM sources WHERE source_id = ? AND source_id NOT IN (SELECT source_id FROM revisions)",
        [source_id],
    )


def delete_stale_rev_matches(database: Any) -> int:
    """Waiting `rev:` matches whose revision and target revision have both left."""
    return database.execute(
        """DELETE FROM match_decisions
           WHERE target_id LIKE 'rev:%'
             AND revision_id NOT IN (SELECT revision_id FROM revisions)
             AND substr(target_id, 5) NOT IN (SELECT revision_id FROM revisions)"""
    ).fetchone()[0]


def record_archived(
    database: Any, revision_id: str, run_id: str | None, outcome: str, publication_id: str | None,
    source_name: str | None, digest: str | None,
) -> None:
    ensure_archive_ledger(database)
    database.execute(
        """INSERT INTO archived_revisions(revision_id, run_id, outcome, publication_id, source_name, sha256)
           VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (revision_id) DO NOTHING""",
        [revision_id, run_id, outcome, publication_id, source_name, digest],
    )


def archived_row(database: Any, revision_id: str) -> tuple[Any, ...] | None:
    """(outcome, publication_id, run_id) of an archived revision, else None."""
    if "archived_revisions" not in _tables(database):
        return None
    return database.execute(
        "SELECT outcome, publication_id, run_id FROM archived_revisions WHERE revision_id = ?", [revision_id]
    ).fetchone()


def archived_hash_known(database: Any, digest: str) -> bool:
    if "archived_revisions" not in _tables(database):
        return False
    return database.execute(
        "SELECT 1 FROM archived_revisions WHERE sha256 = ?", [digest]).fetchone() is not None


def archived_counts(database: Any, run_id: str) -> dict[str, int]:
    """Archived revisions of the run by outcome."""
    if "archived_revisions" not in _tables(database):
        return {}
    return dict(database.execute(
        "SELECT outcome, count(*) FROM archived_revisions WHERE run_id = ? GROUP BY 1 ORDER BY 1", [run_id]
    ).fetchall())


def restore_cleared_text(database: Any, dump: dict[str, dict[str, Any]]) -> None:
    """Put back the submission and accepted texts that finalize cleared, from a dump made before."""
    for table, key, column in (("task_submissions", "submission_id", "content"), ("tasks", "task_id", "accepted_content")):
        part = dump.get(table)
        if not part:
            continue
        k, c = part["columns"].index(key), part["columns"].index(column)
        rows = [[row[c], row[k]] for row in part["rows"] if row[c]]
        if rows:
            database.executemany(
                f'UPDATE "{table}" SET "{column}" = ? WHERE "{key}" = ? AND "{column}" = \'\'', rows
            )


def forget_archived(database: Any, revision_id: str) -> None:
    if "archived_revisions" in _tables(database):
        database.execute("DELETE FROM archived_revisions WHERE revision_id = ?", [revision_id])

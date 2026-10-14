import json
from pathlib import Path

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

_REMOVED = {
    "cookbook", "tasks", "worker_outcomes", "created_at", "debug", "imported",
    "open_tasks",
}
_ALWAYS = {
    "run_id", "state", "scan_complete", "isolation_waiver", "task_counts",
    "attention", "ready_tasks", "blockers", "review", "next",
}
_VERBOSE_ALWAYS = (_ALWAYS - {"attention"}) | {"open_tasks"}
_READY_KEYS = {"task_id", "worker_agent", "worker_instruction"}


def _check_compact(snapshot: dict) -> None:
    assert _ALWAYS <= set(snapshot)
    assert not _REMOVED & set(snapshot)
    assert snapshot["next"]["instruction"]
    assert all(set(item) == _READY_KEYS for item in snapshot["ready_tasks"])
    assert "offered_unclaimed" in snapshot["task_counts"]
    for item in snapshot["attention"]:
        assert set(item) == {"task_id", "stage", "state", "attempts"}


def test_default_snapshots_are_compact_and_policy_follows_action(
    ingest_service: IngestService,
) -> None:
    ingest_service.offer_seconds = 600
    run = ingest_service.ingest()
    assert run["imported"] and "enabled" in run["debug"]
    assert run["next"]["action"] == "delegate_ready_tasks"
    assert "dispatch_policy" in run["next"]
    assert "terminal_meaning" not in run["next"]
    assert "worker_outcomes_rule" in run["next"]
    run_id = run["run_id"]
    ready = run["ready_tasks"][0]
    assert set(ready) == _READY_KEYS
    assert run["task_counts"]["offered_unclaimed"] == 0
    assert "open_tasks" not in run and set(run["task_counts"]) >= {"pending"}

    # Tasks are listed once: later calls see them as offered, not as new.
    for snapshot in (
        ingest_service.ingest_status(run_id),
        ingest_service.ingest_continue(run_id, []),
    ):
        _check_compact(snapshot)
        assert "imported" not in snapshot
        assert snapshot["ready_tasks"] == []
        assert snapshot["task_counts"]["offered_unclaimed"] == 1
        assert snapshot["next"]["action"] == "wait_for_workers"
        assert "dispatch_policy" not in snapshot["next"]
    # ingest_resume re-offers what the coordinator may have lost.
    resumed = ingest_service.ingest_resume(run_id)
    _check_compact(resumed)
    assert [item["task_id"] for item in resumed["ready_tasks"]] == [ready["task_id"]]
    assert resumed["next"]["action"] == "delegate_ready_tasks"
    assert "dispatch_policy" in resumed["next"]
    assert "recovered_task_ids" not in ingest_service.ingest_continue(run_id, [])

    # Once a worker holds a lease the run is waiting: no dispatch policy.
    ingest_service.get_task(ready["task_id"])
    waiting = ingest_service.ingest_status(run_id)
    assert waiting["state"] == "waiting"
    assert waiting["next"]["action"] == "wait_for_workers"
    assert "dispatch_policy" not in waiting["next"]
    assert "worker_outcomes_rule" in waiting["next"]
    assert "open_tasks" not in waiting
    verbose_waiting = ingest_service.ingest_status(run_id, verbose=True)
    assert any(task["state"] == "running" and "lease_expires_at" in task for task in verbose_waiting["open_tasks"])


def test_continue_returns_only_this_calls_outcomes(ingest_service: IngestService) -> None:
    run = ingest_service.ingest()
    run_id, task_id = run["run_id"], run["ready_tasks"][0]["task_id"]
    first = ingest_service.ingest_continue(
        run_id, [{"task_id": task_id, "worker_id": "w1", "outcome": "failed"}]
    )
    assert first["recorded_outcomes"] == [
        {"task_id": task_id, "worker_id": "w1", "outcome": "failed"}
    ]
    assert first["worker_outcome_count"] == 1
    second = ingest_service.ingest_continue(
        run_id, [{"task_id": task_id, "worker_id": "w2", "outcome": "lost"}]
    )
    assert second["recorded_outcomes"] == [
        {"task_id": task_id, "worker_id": "w2", "outcome": "lost"}
    ]
    assert second["worker_outcome_count"] == 2
    empty = ingest_service.ingest_continue(run_id, [])
    assert empty["recorded_outcomes"] == []
    assert empty["worker_outcome_count"] == 2
    verbose = ingest_service.ingest_status(run_id, verbose=True)
    assert [row["worker_id"] for row in verbose["worker_outcomes"]] == ["w1", "w2"]


def test_verbose_and_no_run_id_keep_the_full_reference(ingest_service: IngestService) -> None:
    ingest_service.offer_seconds = 600
    run = ingest_service.ingest()
    verbose = ingest_service.ingest_status(run["run_id"], verbose=True)
    assert (_REMOVED - {"open_tasks"}) <= set(verbose)
    assert _VERBOSE_ALWAYS <= set(verbose)
    assert verbose["tasks"] and verbose["created_at"]
    # The task was offered by ingest, so this run now waits for its worker.
    assert verbose["next"]["action"] == "wait_for_workers"
    assert verbose["cookbook"]["waiting"] == verbose["next"]["instruction"]
    assert "dispatch_policy" in verbose["next"]
    assert any("phase" in item for item in verbose["ready_tasks"])
    assert all(item["offered"] is True for item in verbose["ready_tasks"])
    assert verbose["task_counts"] == {**run["task_counts"], "offered_unclaimed": 1}

    overview = ingest_service.ingest_status()
    assert {"retry_required", "completed", "blocked", "waiting", "runnable"} <= set(
        overview["cookbook"]
    )
    assert overview["unfinished_runs"]
    for snapshot in overview["unfinished_runs"]:
        _check_compact(snapshot)
    assert overview["next"]["action"] == "select_run_to_resume"


def test_completed_run_is_terminal_without_dispatch_policy(tmp_path: Path) -> None:
    service = IngestService(Settings(tmp_path))
    run = service.ingest()
    assert run["state"] == "completed"
    assert run["next"]["terminal"] is True
    assert run["next"]["next_call"] is None
    assert run["next"]["terminal_meaning"]
    assert "dispatch_policy" not in run["next"]
    assert "worker_outcomes_rule" not in run["next"]
    assert run["ready_tasks"] == [] and run["attention"] == []
    assert run["blockers"] == [] and run["review"] == []
    status = service.ingest_status(run["run_id"])
    assert status["next"]["instruction"].startswith("Report that")
    assert "imported" not in status
    assert len(json.dumps(status)) < len(json.dumps(service.ingest_status(run["run_id"], verbose=True)))

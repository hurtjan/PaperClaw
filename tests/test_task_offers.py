"""Each ready task is handed to the coordinator once (Phase 2 contract)."""

import time

import pytest

from paperclaw_mcp.service import IngestService


@pytest.fixture
def service(ingest_service: IngestService) -> IngestService:
    ingest_service.offer_seconds = 600
    return ingest_service


def _offered_at(service: IngestService, task_id: str):
    with service._database() as database:
        return database.execute(
            "SELECT offered_at FROM tasks WHERE task_id = ?", [task_id]
        ).fetchone()[0]


def _backdate(service: IngestService, task_id: str, seconds: int) -> None:
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET offered_at = offered_at - to_seconds(?) WHERE task_id = ?",
            [seconds, task_id],
        )


def test_second_call_does_not_relist_an_offered_task(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    assert run["next"]["action"] == "delegate_ready_tasks"
    assert _offered_at(service, task_id) is not None
    for again in (service.ingest_continue(run["run_id"], []), service.ingest_status(run["run_id"])):
        assert again["ready_tasks"] == []
        assert again["task_counts"]["offered_unclaimed"] == 1
        assert again["next"]["action"] == "wait_for_workers"
        assert "dispatch_policy" not in again["next"]
    assert service.ready_tasks() == []  # the global tool honours the same marker


def test_offer_expiry_relists_the_task(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    assert service.ingest_continue(run["run_id"], [])["ready_tasks"] == []
    _backdate(service, task_id, 601)
    again = service.ingest_continue(run["run_id"], [])
    assert [item["task_id"] for item in again["ready_tasks"]] == [task_id]
    assert again["next"]["action"] == "delegate_ready_tasks"
    assert service.ingest_continue(run["run_id"], [])["ready_tasks"] == []


def test_claim_clears_the_offer_and_recovery_relists(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    service.get_task(task_id)
    assert _offered_at(service, task_id) is None
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL 1 MINUTE WHERE task_id = ?",
            [task_id],
        )
    recovered = service.ingest_continue(run["run_id"], [])
    assert recovered["recovered_task_ids"] == [task_id]
    assert [item["task_id"] for item in recovered["ready_tasks"]] == [task_id]


def test_resume_reoffers_unclaimed_tasks(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    assert service.ingest_continue(run["run_id"], [])["ready_tasks"] == []
    resumed = service.ingest_resume(run["run_id"])
    assert [item["task_id"] for item in resumed["ready_tasks"]] == [task_id]
    assert resumed["next"]["action"] == "delegate_ready_tasks"


def test_failed_outcome_for_an_unclaimed_task_reoffers_it(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    again = service.ingest_continue(
        run["run_id"], [{"task_id": task_id, "worker_id": "w", "outcome": "failed"}]
    )
    assert [item["task_id"] for item in again["ready_tasks"]] == [task_id]


def test_verbose_lists_everything_without_marking_offers(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    with service._database() as database:
        database.execute("UPDATE tasks SET offered_at = NULL WHERE task_id = ?", [task_id])
    for _ in range(2):
        verbose = service.ingest_status(run["run_id"], verbose=True)
        (entry,) = verbose["ready_tasks"]
        assert entry["task_id"] == task_id and entry["offered"] is False
        assert verbose["task_counts"]["offered_unclaimed"] == 0
        assert verbose["next"]["action"] == "collect_ready_tasks"
        assert _offered_at(service, task_id) is None
    # Compact status peeks too; only ingest_continue hands the task out.
    compact = service.ingest_status(run["run_id"])
    assert [item["task_id"] for item in compact["ready_tasks"]] == [task_id]
    assert compact["next"]["action"] == "collect_ready_tasks"
    assert _offered_at(service, task_id) is None
    handed = service.ingest_continue(run["run_id"], [])
    assert [item["task_id"] for item in handed["ready_tasks"]] == [task_id]
    (entry,) = service.ingest_status(run["run_id"], verbose=True)["ready_tasks"]
    assert entry["offered"] is True


def test_offered_only_run_waits_instead_of_delegating(service: IngestService) -> None:
    run = service.ingest()
    started = time.monotonic()
    waited = service.ingest_continue(run["run_id"], [], wait_seconds=1)
    assert time.monotonic() - started >= 0.9
    assert waited["ready_tasks"] == []
    assert waited["next"]["action"] == "wait_for_workers"


def test_attention_lists_retry_required_and_expiring_leases(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    service.get_task(task_id)
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp + INTERVAL 60 SECOND WHERE task_id = ?",
            [task_id],
        )
    (item,) = service.ingest_status(run["run_id"])["attention"]
    assert item == {"task_id": task_id, "stage": "structure", "state": "running", "attempts": 0}
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET state = 'retry_required', attempts = 1, claim_token = NULL, lease_expires_at = NULL WHERE task_id = ?",
            [task_id],
        )
    snapshot = service.ingest_status(run["run_id"])
    assert snapshot["attention"] == [
        {"task_id": task_id, "stage": "structure", "state": "retry_required", "attempts": 1}
    ]
    assert [item["task_id"] for item in snapshot["ready_tasks"]] == [task_id]


def test_status_writes_nothing(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    with service._database() as database:
        database.execute("UPDATE tasks SET offered_at = NULL WHERE task_id = ?", [task_id])
        database.execute("UPDATE ingest_runs SET state = 'blocked' WHERE run_id = ?", [run["run_id"]])

    def dump():
        with service._database() as database:
            return (
                database.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                database.execute("SELECT * FROM ingest_runs ORDER BY run_id").fetchall(),
            )

    before = dump()
    service.ingest_status(run["run_id"])
    service.ingest_status(run["run_id"], verbose=True)
    service.ingest_status()
    assert dump() == before


def test_task_unavailable_outcome_is_stored(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    result = service.ingest_continue(
        run["run_id"], [{"task_id": task_id, "worker_id": "dup", "outcome": "task_unavailable"}]
    )
    assert result["recorded_outcomes"][0]["outcome"] == "task_unavailable"
    verbose = service.ingest_status(run["run_id"], verbose=True)
    assert [row["outcome"] for row in verbose["worker_outcomes"]] == ["task_unavailable"]
    assert result["ready_tasks"] == []  # a duplicate report does not re-offer the task


def test_rejected_submission_keeps_the_claim_and_expiry_relists_once(service: IngestService) -> None:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    task = service.get_task(task_id)
    rejected = service.submit_task(task_id, "no markup at all", task["claim_token"])
    assert rejected["outcome"] == "retry_required"
    assert rejected["next"]["claim_token_invalidated"] is False
    # The worker still holds the claim, so the task is not offered again.
    assert service.ingest_continue(run["run_id"], [])["ready_tasks"] == []
    # A silent worker's lease expiry hands the task over exactly once.
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL '1 second' WHERE task_id = ?",
            [task_id],
        )
    again = service.ingest_continue(run["run_id"], [])
    assert [item["task_id"] for item in again["ready_tasks"]] == [task_id]
    for repeat in (
        service.ingest_continue(run["run_id"], []),
        service.ingest_status(run["run_id"]),
    ):
        assert repeat["ready_tasks"] == []


def test_await_change_returns_early_when_an_offer_expires(service: IngestService) -> None:
    import threading

    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    timer = threading.Timer(0.5, _backdate, args=(service, task_id, 601))
    timer.start()
    started = time.monotonic()
    try:
        waited = service.ingest_continue(run["run_id"], [], wait_seconds=20)
    finally:
        timer.join()
    assert time.monotonic() - started < 15
    assert [item["task_id"] for item in waited["ready_tasks"]] == [task_id]

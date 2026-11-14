"""A worker never holds a task needlessly: release on report, decline, attempt cap."""

from __future__ import annotations

import pytest

from paperclaw_mcp.service import IngestService, ValidationError


def _start(service: IngestService) -> tuple[str, str]:
    run = service.ingest()
    return run["run_id"], run["ready_tasks"][0]["task_id"]


def _state(service: IngestService, task_id: str) -> tuple:
    with service._database() as database:
        return database.execute(
            "SELECT state, attempts, claim_token, lease_expires_at, offered_at FROM tasks WHERE task_id = ?",
            [task_id],
        ).fetchone()


@pytest.mark.parametrize("outcome", ["completed", "failed", "interrupted", "lost"])
def test_report_frees_a_running_claim(ingest_service: IngestService, outcome: str) -> None:
    run_id, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    result = ingest_service.ingest_continue(
        run_id, [{"task_id": task_id, "worker_id": "w1", "outcome": outcome}]
    )
    assert result["released_task_ids"] == [task_id]
    assert _state(ingest_service, task_id)[:4] == ("retry_required", 1, None, None)
    assert [item["task_id"] for item in result["ready_tasks"]] == [task_id]
    assert ingest_service.submit_task(task_id, "x", claim["claim_token"])["error"] == "stale_claim"
    assert ingest_service.renew_task_lease(task_id, claim["claim_token"])["error"] == "stale_claim"
    assert ingest_service.get_task(task_id)["attempt"] == 2


def test_report_for_other_outcomes_or_unclaimed_tasks_changes_nothing(
    ingest_service: IngestService,
) -> None:
    run_id, task_id = _start(ingest_service)
    ingest_service.get_task(task_id)
    for outcome in ("task_unavailable", "capability_unavailable"):
        result = ingest_service.ingest_continue(run_id, [{"task_id": task_id, "outcome": outcome}])
        assert "released_task_ids" not in result
        assert _state(ingest_service, task_id)[0] == "running"
    ingest_service.ingest_resume(run_id)  # clear the capability block


def test_duplicate_report_from_the_same_worker_is_ignored(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    ingest_service.get_task(task_id)
    report = [{"task_id": task_id, "worker_id": "w1", "outcome": "completed"}]
    ingest_service.ingest_continue(run_id, report)
    second_claim = ingest_service.get_task(task_id)
    result = ingest_service.ingest_continue(run_id, report)
    assert "released_task_ids" not in result
    assert _state(ingest_service, task_id)[0] == "running"
    assert second_claim["attempt"] == 2


def test_release_on_last_attempt_aborts(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    ingest_service.get_task(task_id)
    with ingest_service._database() as database:
        database.execute("UPDATE tasks SET attempts = max_attempts - 1 WHERE task_id = ?", [task_id])
    result = ingest_service.ingest_continue(run_id, [{"task_id": task_id, "outcome": "lost"}])
    # Exhaustion is settled: stage accepted in degraded form, comment stored.
    assert _state(ingest_service, task_id)[0] == "accepted_with_warnings"
    assert not any(b["code"] == "attempts_exhausted" for b in result["blockers"])
    comments = [c["comment"] for r in ingest_service.ingest_status(run_id, full_review=True)["review"] for c in r.get("comments", [])]
    assert comments and comments[0].startswith("failed: released_on_report")


def test_always_stopping_worker_cannot_loop_forever(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    for _ in range(20):
        if "error" in ingest_service.get_task(task_id):
            break
        ingest_service.ingest_continue(run_id, [{"task_id": task_id, "outcome": "completed"}])
    assert _state(ingest_service, task_id)[0] == "accepted_with_warnings"


def test_cannot_complete_is_a_counted_retry(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    result = ingest_service.submit_task(
        task_id, "", claim["claim_token"], decline={"code": "cannot_complete", "reason": "tool broke"}
    )
    assert result["outcome"] == "retry_required" and result["attempt"] == 1
    assert _state(ingest_service, task_id)[:4] == ("retry_required", 1, None, None)
    assert ingest_service.submit_task(task_id, "x", claim["claim_token"])["error"] == "stale_claim"
    retry = ingest_service.get_task(task_id)
    assert retry["attempt"] == 2 and "previous_attempt" not in retry
    with ingest_service._database() as database:
        assert database.execute(
            "SELECT outcome, content FROM task_submissions WHERE task_id = ?", [task_id]
        ).fetchall() == [("declined_cannot_complete", "tool broke")]


@pytest.mark.parametrize(
    "decline",
    [
        {"code": "nope", "reason": "x"},
        {"code": "cannot_complete", "reason": ""},
        {"code": "cannot_complete"},
        {"code": "cannot_complete", "reason": "x", "extra": 1},
        "cannot_complete",
    ],
)
def test_invalid_decline_is_rejected_and_keeps_the_claim(
    ingest_service: IngestService, decline
) -> None:
    _, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    with pytest.raises(ValidationError):
        ingest_service.submit_task(task_id, "", claim["claim_token"], decline=decline)
    assert _state(ingest_service, task_id)[0] == "running"


def test_not_a_paper_is_structure_only(ingest_service: IngestService) -> None:
    _, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    ingest_service._stage_kind = lambda stage: "citations"  # type: ignore[method-assign]
    with pytest.raises(ValidationError):
        ingest_service.submit_task(
            task_id, "", claim["claim_token"], decline={"code": "not_a_paper", "reason": "x"}
        )


def test_decline_needs_a_valid_claim(ingest_service: IngestService) -> None:
    _, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    result = ingest_service.submit_task(
        task_id, "", "wrong" + claim["claim_token"], decline={"code": "cannot_complete", "reason": "x"}
    )
    assert result["error"] == "stale_claim"


def test_two_consecutive_not_a_paper_declines_exclude_the_revision(
    ingest_service: IngestService,
) -> None:
    run_id, task_id = _start(ingest_service)
    first = ingest_service.get_task(task_id)
    result = ingest_service.submit_task(
        task_id, "", first["claim_token"], decline={"code": "not_a_paper", "reason": "ids only"}
    )
    assert result["outcome"] == "retry_required"
    status = ingest_service.ingest_status(run_id)
    assert status["review"] == [] and status["state"] == "runnable"
    second = ingest_service.get_task(task_id)
    assert second["claim_token"] != first["claim_token"]
    result = ingest_service.submit_task(
        task_id, "", second["claim_token"], decline={"code": "not_a_paper", "reason": "ids only again"}
    )
    assert result["outcome"] == "excluded"
    snapshot = ingest_service.ingest_status(run_id, verbose=True, full_review=True)
    assert snapshot["tasks"] == [] and snapshot["blockers"] == []
    assert snapshot["state"] == "completed"
    assert snapshot["next"]["terminal_meaning"].startswith("Structure")
    (item,) = snapshot["review"]
    assert item["status"] == "not_a_paper" and item["reason"] == "ids only again"
    assert snapshot["attention"][0]["state"] == "not_a_paper"
    with ingest_service._database() as database:
        assert database.execute("SELECT status FROM revisions").fetchone()[0] == "not_a_paper"
    assert "error" in ingest_service.get_task(task_id)
    assert ingest_service.ready_tasks() == []


def test_a_release_between_declines_resets_the_not_a_paper_streak(
    ingest_service: IngestService,
) -> None:
    run_id, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    ingest_service.submit_task(
        task_id, "", claim["claim_token"], decline={"code": "not_a_paper", "reason": "a"}
    )
    ingest_service.get_task(task_id)
    ingest_service.ingest_continue(run_id, [{"task_id": task_id, "outcome": "lost"}])
    claim = ingest_service.get_task(task_id)
    result = ingest_service.submit_task(
        task_id, "", claim["claim_token"], decline={"code": "not_a_paper", "reason": "b"}
    )
    assert result["outcome"] == "retry_required"


def test_reopen_revision_restores_an_excluded_revision(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    for reason in ("a", "b"):
        claim = ingest_service.get_task(task_id)
        ingest_service.submit_task(
            task_id, "", claim["claim_token"], decline={"code": "not_a_paper", "reason": reason}
        )
    with pytest.raises(ValidationError):
        ingest_service.ingest_resume(run_id, reopen_revision="rev_missing")
    with ingest_service._database() as database:
        revision_id = database.execute("SELECT revision_id FROM revisions").fetchone()[0]
    resumed = ingest_service.ingest_resume(run_id, reopen_revision=revision_id)
    assert resumed["state"] == "runnable" and resumed["review"] == []
    claim = ingest_service.get_task(task_id)
    assert claim["attempt"] == 1
    # One more decline after a reopen starts a new streak.
    result = ingest_service.submit_task(
        task_id, "", claim["claim_token"], decline={"code": "not_a_paper", "reason": "c"}
    )
    assert result["outcome"] == "retry_required"


def _set_claimed_at(service: IngestService, task_id: str, seconds_ago: int) -> None:
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET claimed_at = claimed_at - to_seconds(?) WHERE task_id = ?",
            [seconds_ago, task_id],
        )


def test_renewal_is_capped_at_the_attempt_limit(ingest_service: IngestService) -> None:
    ingest_service.settings = type(ingest_service.settings)(
        ingest_service.settings.root, max_attempt_seconds=1000
    )
    run_id, task_id = _start(ingest_service)
    claim = ingest_service.get_task(task_id)
    renewed = ingest_service.renew_task_lease(task_id, claim["claim_token"])
    assert "capped_at_attempt_limit" not in renewed
    _set_claimed_at(ingest_service, task_id, 800)
    capped = ingest_service.renew_task_lease(task_id, claim["claim_token"])
    assert capped["capped_at_attempt_limit"] is True
    _set_claimed_at(ingest_service, task_id, 1100)
    refused = ingest_service.renew_task_lease(task_id, claim["claim_token"])
    assert refused["error"] == "attempt_time_limit"
    # The lease now ends at the cap; recovery frees the claim as usual.
    import time

    time.sleep(0.01)
    with ingest_service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL '1 second' WHERE task_id = ?",
            [task_id],
        )
    resumed = ingest_service.ingest_resume(run_id)
    assert task_id in resumed["recovered_task_ids"]


def test_max_attempt_seconds_setting_reads_the_environment(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from paperclaw_mcp.config import Settings

    assert Settings(tmp_path).max_attempt_seconds == 3600
    monkeypatch.setenv("PAPERCLAW_MAX_ATTEMPT_SECONDS", "120")
    assert Settings(tmp_path).max_attempt_seconds == 120
    with pytest.raises(ValueError):
        Settings(tmp_path, max_attempt_seconds=0)


def test_repeated_silent_lease_expiry_ends_degraded(ingest_service: IngestService) -> None:
    run_id, task_id = _start(ingest_service)
    for _ in range(20):
        if "error" in ingest_service.get_task(task_id):
            break
        with ingest_service._database() as database:
            database.execute(
                "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL '1 second' WHERE task_id = ?",
                [task_id],
            )
        ingest_service.ingest_resume(run_id)
    state, attempts = _state(ingest_service, task_id)[:2]
    assert (state, attempts) == ("accepted_with_warnings", 8)


def test_unclaimed_running_task_recovers_without_spending_an_attempt(
    ingest_service: IngestService,
) -> None:
    run_id, task_id = _start(ingest_service)
    with ingest_service._database() as database:
        database.execute("UPDATE tasks SET state = 'running' WHERE task_id = ?", [task_id])
    ingest_service.ingest_resume(run_id)
    assert _state(ingest_service, task_id)[:2] == ("pending", 0)

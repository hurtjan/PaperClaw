"""In-task corrections (a validation reject resubmitted under the same claim) are not failures."""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from test_autopilot import PAPERS, _kinds, _start


def _setup(tmp_path, monkeypatch, papers, policy=None):
    service, reply = _start(tmp_path, monkeypatch, papers, policy={"max_workers": 1, **(policy or {})})
    run_id = reply["run_id"]
    service.dispatcher.stop()  # the run's tasks exist; this test writes the submission history itself
    return service, run_id


_clock = [datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=5)]


def _sub(service, task_id, attempt, outcome, code="markup_invalid"):
    _clock[0] += timedelta(seconds=1)
    diag = f'[{{"code": "{code}"}}]'
    with service._database() as db:
        db.execute(
            "INSERT INTO task_submissions (submission_id, task_id, attempt, content, outcome, diagnostics, created_at) "
            "VALUES (?, ?, ?, '', ?, CAST(? AS JSON), ?)",
            [uuid.uuid4().hex, task_id, attempt, outcome, diag, _clock[0]],
        )


def _state(service, task_id, state):
    with service._database() as db:
        db.execute("UPDATE tasks SET state = ? WHERE task_id = ?", [state, task_id])


def _tasks(service, run_id):
    with service._database() as db:
        return db.execute(
            "SELECT t.task_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ? "
            "ORDER BY t.created_at, t.task_id", [run_id]).fetchall()


def _tick(service, run_id):
    service.ap_tick(run_id)
    return service.run_status(run_id)


def test_rejects_then_acceptance_are_corrections_only(tmp_path, monkeypatch) -> None:
    service, run_id = _setup(tmp_path, monkeypatch, PAPERS[:1])
    task = _tasks(service, run_id)[0][0]
    _state(service, task, "accepted")
    _sub(service, task, 1, "retry_required")
    _sub(service, task, 2, "retry_required")
    _sub(service, task, 3, "accepted")
    status = _tick(service, run_id)
    assert status["state"] != "paused" and not status.get("held")
    assert status["corrections"]["total"] == 2 and sum(status["corrections"]["by_stage"].values()) == 2
    assert not _kinds(service, run_id, "content_failures")


def test_declined_after_rejects_is_one_failure_per_attempt(tmp_path, monkeypatch) -> None:
    service, run_id = _setup(tmp_path, monkeypatch, PAPERS[:1])
    task = _tasks(service, run_id)[0][0]
    _state(service, task, "retry_required")
    _sub(service, task, 1, "retry_required")
    _sub(service, task, 2, "retry_required")
    _sub(service, task, 2, "declined_cannot_complete", "cannot_complete")
    _tick(service, run_id)
    assert not _kinds(service, run_id, "content_failures")  # rejects + decline = one failure
    _sub(service, task, 3, "retry_required")
    _sub(service, task, 3, "declined_cannot_complete", "cannot_complete")
    _tick(service, run_id)
    hold = _kinds(service, run_id, "content_failures")[0]
    assert "corrections" in hold["summary"] or hold.get("details", {}).get("corrections") is not None


def test_systemic_ratio_ignores_corrections_but_not_failures(tmp_path, monkeypatch) -> None:
    service, run_id = _setup(tmp_path, monkeypatch, PAPERS[:1], {"systemic_window_attempts": 4})
    task = _tasks(service, run_id)[0][0]
    _state(service, task, "accepted")
    for _ in range(3):
        _sub(service, task, 1, "retry_required")
    _sub(service, task, 2, "accepted")
    for _ in range(3):
        _sub(service, task, 1, "retry_required")
    _sub(service, task, 2, "accepted")
    assert _tick(service, run_id)["state"] != "paused"
    for _ in range(3):  # real failures: attempts released without a submit
        _sub(service, task, 1, "released_on_report", "worker_no_submit")
    assert _tick(service, run_id)["state"] == "paused"


def test_reject_then_infra_claim_end_counts_once_as_infra(tmp_path, monkeypatch) -> None:
    service, run_id = _setup(tmp_path, monkeypatch, PAPERS[:1])
    task = _tasks(service, run_id)[0][0]
    _state(service, task, "retry_required")
    _sub(service, task, 1, "retry_required")
    _sub(service, task, 1, "released_on_report", "lease_expired")
    with service._database() as db:
        fails, corr = service._ap_classified(db, run_id)
    assert [f["cls"] for f in fails] == ["infra"] and len(corr) == 1


def test_reject_then_aborted_counts_once(tmp_path, monkeypatch) -> None:
    service, run_id = _setup(tmp_path, monkeypatch, PAPERS[:1])
    task = _tasks(service, run_id)[0][0]
    _state(service, task, "aborted")
    _sub(service, task, 1, "retry_required")
    _sub(service, task, 2, "aborted", "markup_invalid")
    with service._database() as db:
        fails, corr = service._ap_classified(db, run_id)
    assert len(fails) == 1 and len(corr) == 1

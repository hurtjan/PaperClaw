"""Autopilot runs end to end: a server-dispatched run with a fake `claude` that
works (or deliberately fails / hangs) real tasks. Tmp roots only."""
from __future__ import annotations

import hashlib
import json
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path

import pytest

from paperclaw_mcp import dispatch
from paperclaw_mcp.autopilot import _API_RE, classify
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService, ValidationError

HERE = Path(__file__).parent
FIXTURES = HERE.parent / "fixtures" / "ingestion_examples"
PAPERS = ["01_author_year_trial", "02_numeric_warning", "03_ambiguous_author_year"]

_WRAPPER = '''
import os, sys, time
from pathlib import Path
sys.path.insert(0, {here!r})
from unittest import mock  # docling (1.7 s of import) is only for PDFs; these runs use text papers
for _name in ("docling", "docling.datamodel", "docling.datamodel.base_models",
              "docling.datamodel.pipeline_options", "docling.document_converter"):
    sys.modules[_name] = mock.MagicMock()
from paperclaw_mcp.service import IngestService

_get, _submit = IngestService.get_task, IngestService.submit_task
state = {{}}


def _take(directory):
    for name in sorted(os.listdir(directory)) if directory and os.path.isdir(directory) else []:
        try:
            os.remove(os.path.join(directory, name))
            return True
        except OSError:
            continue
    return False


def get_task(self, task_id):
    task = _get(self, task_id)
    state["stage"] = task.get("stage")
    if state["stem"] == os.environ.get("FAKE_STUCK_PAPER") and (
        not os.environ.get("FAKE_STUCK_TOKENS") or _take(os.environ["FAKE_STUCK_TOKENS"])
    ):
        print('{{"type":"assistant"}}', flush=True)
        time.sleep(600)
    return task


def submit_task(self, task_id, content, token, *args, **kwargs):
    stem = state.get("stem")
    if kwargs.get("decline") is None and not args:
        always = stem == os.environ.get("FAKE_FAIL_PAPER")
        if (always and _take(os.environ.get("FAKE_PAPER_TOKENS"))) or (
            not always and os.environ.get("FAKE_ANY_TOKENS") and _take(os.environ["FAKE_ANY_TOKENS"])
            and state.get("stage") == "structure"
        ):
            return _submit(self, task_id, "", token, decline={{"code": "cannot_complete", "reason": "fake failure"}})
    return _submit(self, task_id, content, token, *args, **kwargs)


import re
from paperclaw_mcp import dispatch
from paperclaw_mcp.autopilot import _API_RE, classify
from paperclaw_mcp.config import Settings
_instruction = sys.argv[sys.argv.index("-p") + 1]
_task_id = re.search(r"task ID (\\S+) with", _instruction).group(1)
with IngestService(Settings(Path(os.environ["PAPERCLAW_PROJECT_ROOT"])))._database() as _db:
    _name = _db.execute(
        "SELECT s.source_name FROM tasks t JOIN revisions r ON r.revision_id = t.revision_id "
        "JOIN sources s ON s.source_id = r.source_id WHERE t.task_id = ?", [_task_id]).fetchone()[0]
state["stem"] = _name.rsplit(".", 1)[0]
os.environ["FAKE_FIXTURE"] = state["stem"]
IngestService.get_task = get_task
IngestService.submit_task = submit_task
import fake_claude
fake_claude.main()
'''


def _fake_claude(tmp_path: Path) -> Path:
    wrapper = tmp_path / "fake_wrapper.py"
    wrapper.write_text(_WRAPPER.format(here=str(HERE)))
    script = tmp_path / "claude"
    script.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{wrapper}" "$@"\n')
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


def _tokens(tmp_path: Path, name: str, count: int) -> str:
    directory = tmp_path / name
    directory.mkdir()
    for i in range(count):
        (directory / f"t{i}").write_text("x")
    return str(directory)


def _start(tmp_path, monkeypatch, papers, policy=None, _plain=False, **env):
    root = tmp_path / "root"
    for key, value in {
        "PAPERCLAW_PROJECT_ROOT": str(root),
        "PAPERCLAW_CLAUDE_BIN": str(_fake_claude(tmp_path)),
        "PAPERCLAW_WORKER_STALL_SECONDS": "600",
        "PAPERCLAW_OFFER_SECONDS": "0",
        **env,
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(dispatch, "BACKOFF_SECONDS", 0.2)
    monkeypatch.setattr(dispatch, "POLL_SECONDS", 0.2)
    monkeypatch.setattr(dispatch, "MAINTAIN_SECONDS", 0.2)  # maintenance has its own thread now
    monkeypatch.setattr(dispatch, "STALL_SECONDS", 120.0)  # generous: loaded machines start workers slowly
    monkeypatch.delenv("PAPERCLAW_CORPUS_DATABASE", raising=False)
    monkeypatch.delenv("PAPERCLAW_AUTO_FINALIZE", raising=False)
    settings = Settings(root)
    service = IngestService(settings)
    for stem in papers:
        (settings.inbox / f"{stem}.txt").write_text((FIXTURES / f"{stem}.txt").read_text(encoding="utf-8"), encoding="utf-8")
    with service._corpus()._connection():  # an existing corpus to back up
        pass
    if _plain:  # a plain server-dispatch run, no autopilot
        return service, service.ingest(dispatch="server")
    reply = service.ingest(dispatch="server", autopilot=policy if policy is not None else {})
    return service, reply


def _events(service, run_id):
    path = service.settings.data / "runs" / run_id / "events.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def _wait(predicate, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.1)
    raise AssertionError("timed out")


def _kinds(service, run_id, kind):
    return [h for h in service.run_holds(run_id)["holds"] if h["kind"] == kind]


def _done_events(service, run_id):
    return [e for e in _events(service, run_id) if e["kind"] == "done"]


def test_policy_rejects_auto_finalize(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, [])
    assert "paperclaw_mcp.runwait" in reply["next"]["waiter_command"]
    assert "--since 0" in reply["next"]["waiter_command"]
    with pytest.raises(ValidationError, match="run_authorize_finalize"):
        service.ingest(dispatch="server", autopilot={"auto_finalize": True})
    with pytest.raises(ValidationError):
        service.ingest(dispatch="host", autopilot={})
    service.dispatcher.stop()


def test_batch_waits_for_authorization_then_backs_up_and_finalizes(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:2])
    run_id = reply["run_id"]
    try:
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 2 and service.run_status(run_id)["state"] == "awaiting_finalize")
        with service._database() as db:
            assert db.execute("SELECT count(*) FROM revision_comments WHERE kind = 'auto_finalize_done'").fetchone()[0] == 0
        status_a = json.loads((service.settings.data / "runs" / run_id / "status.json").read_text())
        status_b = _wait(lambda: (lambda x: x if x["tick_at"] != status_a["tick_at"] else None)(
            json.loads((service.settings.data / "runs" / run_id / "status.json").read_text())))
        assert status_b["tick_at"] > status_a["tick_at"]
        assert status_b["state"] == "awaiting_finalize"
        _wait(lambda: [e for e in _events(service, run_id) if e["kind"] == "hold" and e["scope"] == "run"])
        holds = [e for e in _events(service, run_id) if e["kind"] == "hold" and e["scope"] == "run"]
        assert len(holds) == 1 and holds[0]["options"] == ["run_authorize_finalize"]
        assert not _done_events(service, run_id)
        with pytest.raises(ValidationError):
            service.run_resolve(_kinds(service, run_id, "awaiting_finalize")[0]["escalation_id"], "set_policy", policy={"auto_finalize": True})

        result = service.run_authorize_finalize(run_id)
        backup = Path(result["backup"])
        assert backup.exists() and "before-" + run_id in backup.name
        if backup.suffix == ".zst":
            digest = backup.with_name(backup.name + ".sha256").read_text().split()[0]
            raw = subprocess.run(["zstd", "-d", "-q", "-c", str(backup)], capture_output=True, check=True).stdout
            assert hashlib.sha256(raw).hexdigest() == digest
            assert not backup.with_suffix("").exists()  # uncompressed copy removed
        _wait(lambda: len(_done_events(service, run_id)) == 1)
        with service._database() as db:
            assert db.execute("SELECT count(*) FROM revision_comments WHERE kind = 'auto_finalize_done'").fetchone()[0] == 2
        status = json.loads((service.settings.data / "runs" / run_id / "status.json").read_text())
        assert status["backup"] == result["backup"] and status["state"] == "done"
        assert status["counts"]["revisions"].get("finalized") == 2
        assert (service.settings.data / "runs" / run_id / "report.md").read_text().startswith(f"# Run {run_id}")
        last = _done_events(service, run_id)[-1]
        assert "outcomes: finalized 2" in last["report"] and len(last["report"]) <= 2500
        seqs = [e["seq"] for e in _events(service, run_id)]
        assert seqs == list(range(1, len(seqs) + 1))
        assert any(e["kind"] == "resolved" and "finalize authorized" in e["summary"] for e in _events(service, run_id))
    finally:
        service.dispatcher.stop()


def test_content_failure_twice_holds_revision_then_retry_finishes(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS, FAKE_FAIL_PAPER=PAPERS[1], FAKE_PAPER_TOKENS=_tokens(tmp_path, "tok", 2)
    )
    run_id = reply["run_id"]
    try:
        hold = _wait(lambda: (_kinds(service, run_id, "content_failures") or [None])[0])
        assert hold["scope"] == "revision" and "retry" in hold["options"]
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 2)  # the others finish
        with service._database() as db:
            strong = db.execute(
                "SELECT count(*) FROM run_workers WHERE task_id = ? AND worker_id = 'paperclaw-worker-strong'", [hold["task_id"]]
            ).fetchone()[0]
        assert strong >= 1  # attempt 2 ran on the strong profile
        assert any(e["kind"] == "hold" and e["escalation_id"] == hold["escalation_id"] for e in _events(service, run_id))
        service.run_resolve(hold["escalation_id"], "retry", note="try again")
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 3 and not _kinds(service, run_id, "content_failures"))
        assert any(e["kind"] == "resolved" for e in _events(service, run_id))
    finally:
        service.dispatcher.stop()


def test_content_failure_retries_promptly_with_default_offer_window(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], FAKE_FAIL_PAPER=PAPERS[0], FAKE_PAPER_TOKENS=_tokens(tmp_path, "tok", 1),
        PAPERCLAW_OFFER_SECONDS="600",
    )
    run_id = reply["run_id"]
    try:
        assert service.offer_seconds == 600
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 1)  # retry not hidden for 600 s
        assert not _kinds(service, run_id, "dispatcher_stalled")
        assert service.run_status(run_id)["state"] != "paused"
    finally:
        service.dispatcher.stop()


def test_api_marker_is_structured_not_free_text() -> None:
    assert _API_RE.search('{"type":"result","is_error":true,"result":"API Error: 529 overloaded"}')
    assert _API_RE.search('{"error":{"type":"rate_limit_error","message":"x"}}')
    for text in ("the authentication of users, 429 patients, 503 samples", "rate limiting of flows"):
        assert not _API_RE.search(text)
        assert classify("retry_required", [{"code": "task_failed", "reason": text}]) == ("content", "task_failed")
    assert classify("retry_required", [{"code": "task_failed", "reason": "API Error: 529"}]) == ("infra", "api_error")


def test_backup_failure_removes_partial_files(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, [])
    service.dispatcher.stop()
    corpus = Path(service.settings.corpus_database)
    before = hashlib.sha256(corpus.read_bytes()).hexdigest()
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/false")  # zstd "exists" but fails
    path, note = service._ap_make_backup(reply["run_id"])
    assert path is None and "backup failed" in note
    assert list((service.settings.data / "backups").glob("*")) == []
    assert hashlib.sha256(corpus.read_bytes()).hexdigest() == before


def test_authorize_fails_closed_when_wal_present(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, [])
    service.dispatcher.stop()
    run_id = reply["run_id"]
    corpus = Path(service.settings.corpus_database)
    Path(str(corpus) + ".wal").write_bytes(b"x")  # a WAL that survives the checkpoint
    before = hashlib.sha256(corpus.read_bytes()).hexdigest()
    with pytest.raises(ValidationError, match="corpus WAL present after CHECKPOINT; backup not taken"):
        service.run_authorize_finalize(run_id)
    assert list((service.settings.data / "backups").glob("*")) == []
    assert not service.ap_policy(run_id)["auto_finalize"]
    assert hashlib.sha256(corpus.read_bytes()).hexdigest() == before


def test_same_error_in_three_tasks_pauses_run_then_resume(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS, FAKE_ANY_TOKENS=_tokens(tmp_path, "any", 3))
    run_id = reply["run_id"]
    try:
        pause = _wait(lambda: (_kinds(service, run_id, "systemic_same_error") or [None])[0])
        assert pause["scope"] == "run" and "resume_run" in pause["options"]
        assert service.run_status(run_id)["state"] == "paused"
        assert any(e["kind"] == "pause" and e["wake"] == "now" for e in _events(service, run_id))
        service.run_resolve(pause["escalation_id"], "resume_run")
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 3)
        assert service.run_status(run_id)["state"] in {"done", "running", "awaiting_finalize"}
    finally:
        service.dispatcher.stop()


def test_stuck_revision_is_held(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], policy={"stuck_minutes": 0.1}, FAKE_STUCK_PAPER=PAPERS[0]
    )
    run_id = reply["run_id"]
    try:
        hold = _wait(lambda: (_kinds(service, run_id, "stuck") or [None])[0], timeout=120)
        assert hold["scope"] == "revision" and hold["stage"]
        event = [e for e in _events(service, run_id) if e["kind"] == "hold"][0]
        assert event["wake"] == "now"  # nothing else progresses: wake at once
        assert event["revision_id"] == hold["revision_id"]
    finally:
        service.dispatcher.stop()
    assert shutil.which("zstd") or True


def _backdate(service, run_id, *, running):
    """Stop the dispatcher, then make every task of the run look 2 h old; `running` marks them claimed."""
    service.dispatcher.stop()
    with service._database() as db:
        ids = [r[0] for r in db.execute("SELECT task_id FROM run_tasks WHERE run_id = ?", [run_id]).fetchall()]
        old = "now() - INTERVAL 2 HOUR"
        for task_id in ids:
            if running:
                db.execute(f"UPDATE tasks SET created_at = {old}, claimed_at = {old}, offered_at = NULL WHERE task_id = ?", [task_id])
            else:
                db.execute(
                    f"UPDATE tasks SET state = 'pending', created_at = {old}, claimed_at = NULL, offered_at = NULL,"
                    " accepted_at = NULL WHERE task_id = ?", [task_id])
        db.execute("DELETE FROM task_submissions WHERE task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)", [run_id])
        db.execute(f"UPDATE revisions SET created_at = {old} WHERE revision_id IN"
                   " (SELECT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?)", [run_id])
    return ids


def test_queued_never_offered_revisions_are_not_stuck(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:3], policy={"stuck_minutes": 30, "max_workers": 8})
    run_id = reply["run_id"]
    try:
        _backdate(service, run_id, running=False)
        service.ap_tick(run_id)
        assert not _kinds(service, run_id, "stuck")
    finally:
        service.dispatcher.stop()


def test_offered_ready_task_waiting_for_a_free_slot_is_not_stuck(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:2], policy={"stuck_minutes": 30, "max_workers": 1})
    run_id = reply["run_id"]
    try:
        _backdate(service, run_id, running=False)
        with service._database() as db:
            db.execute("UPDATE tasks SET claimed_at = now() - INTERVAL 2 HOUR WHERE task_id IN"
                       " (SELECT task_id FROM run_tasks WHERE run_id = ?)", [run_id])
        monkeypatch.setattr(service.dispatcher, "running", lambda _run: ["busy-elsewhere"])  # the only slot is taken
        service.ap_tick(run_id)
        assert not _kinds(service, run_id, "stuck")
    finally:
        service.dispatcher.stop()


def test_claimed_task_without_progress_is_stuck_after_backdating(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:1], policy={"stuck_minutes": 30})
    run_id = reply["run_id"]
    try:
        _backdate(service, run_id, running=True)
        with service._database() as db:
            db.execute("UPDATE tasks SET state = 'running' WHERE task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)"
                       " AND task_id = (SELECT min(task_id) FROM run_tasks WHERE run_id = ?)", [run_id, run_id])
        service.ap_tick(run_id)
        assert _kinds(service, run_id, "stuck")
    finally:
        service.dispatcher.stop()


def test_run_level_actions_accept_run_id_without_escalation(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:1], policy={"max_workers": 2})
    run_id = reply["run_id"]
    try:
        service.dispatcher.stop()
        assert service.ap_active(run_id)
        out = service.run_resolve(run_id, "pause_run", "before reconnect")
        assert out["ok"] and not service.ap_active(run_id)
        assert service.run_status(run_id)["state"] == "paused"
        out = service.run_resolve(run_id, "set_policy", None, {"max_workers": 1})
        assert out["policy"]["max_workers"] == 1 and service.ap_policy(run_id)["max_workers"] == 1
        assert service.run_resolve(run_id, "resume_run")["ok"]
        assert service.ap_active(run_id) and service.run_status(run_id)["state"] != "paused"
        assert service.run_resolve(run_id, "resume_run")["note"] == "not paused"
        with pytest.raises(Exception, match="real escalation_id"):
            service.run_resolve(run_id, "retry")
        with pytest.raises(Exception, match="real escalation_id"):
            service.run_resolve(run_id, "skip_revision")
    finally:
        service.dispatcher.stop()


# ---- session control (run_control, attempts_exhausted retry, import_failed) --------------
def _revisions(service, run_id):
    with service._database() as db:
        return [r[0] for r in db.execute(
            "SELECT DISTINCT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?", [run_id]
        ).fetchall()]


def _worker(service, run_id):
    """First server worker whose task the worker has already claimed (state running)."""
    for w in service.run_status(run_id).get("workers") or []:
        if service.task_snapshot(w["task_id"])[0] == "running":
            return w
    return None


def test_kill_task_counts_attempt_and_is_retried(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], FAKE_STUCK_PAPER=PAPERS[0], FAKE_STUCK_TOKENS=_tokens(tmp_path, "hang", 1)
    )
    run_id = reply["run_id"]
    try:
        worker = _wait(lambda: _worker(service, run_id))
        for key in ("task_id", "revision_id", "stage", "pid", "agent", "model", "age_s", "last_output_age_s", "attempt", "transcript"):
            assert worker[key] not in (None, ""), key
        assert worker["transcript"].endswith(f"{worker['task_id']}.jsonl")
        service.run_control(run_id, "kill_task", task_id=worker["task_id"])
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 1)
        with service._database() as db:
            codes = [r[0] for r in db.execute(
                "SELECT diagnostics FROM task_submissions WHERE task_id = ?", [worker["task_id"]]).fetchall()]
        assert any("killed_by_session" in str(c) for c in codes)
        assert any(e["kind"] == "task_killed" and e["wake"] == "none" for e in _events(service, run_id))
        assert not [h for h in service.run_holds(run_id)["holds"] if h["kind"] in {"infra_failures", "content_failures"}]
        with pytest.raises(ValidationError, match="not run by the server"):
            service.run_control(run_id, "kill_task", task_id=worker["task_id"])
    finally:
        service.dispatcher.stop()


def test_kill_task_on_plain_server_run(tmp_path, monkeypatch) -> None:
    """A stuck worker of a non-autopilot server run can be killed and its task is re-run."""
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], _plain=True, FAKE_STUCK_PAPER=PAPERS[0], FAKE_STUCK_TOKENS=_tokens(tmp_path, "hang", 1)
    )
    run_id = reply["run_id"]
    try:
        def claimed():
            for w in service.dispatcher.snapshot(run_id):
                if service.task_snapshot(w["task_id"])[0] == "running":
                    return w
            return None
        worker = _wait(claimed)
        with pytest.raises(ValidationError, match="only kill_task"):
            service.run_control(run_id, "kill_task", task_id=worker["task_id"], then="hold")
        with pytest.raises(ValidationError, match="only kill_task"):
            service.run_control(run_id, "hold_revision", revision_id=worker["revision_id"])
        attempts0 = service.task_snapshot(worker["task_id"])[1]
        service.run_control(run_id, "kill_task", task_id=worker["task_id"])
        _wait(lambda: service.task_snapshot(worker["task_id"])[0] == "accepted")
        assert service.task_snapshot(worker["task_id"])[1] > attempts0  # the kill used an attempt, a new worker finished it
    finally:
        service.dispatcher.stop()


def test_kill_task_then_hold_and_release(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], FAKE_STUCK_PAPER=PAPERS[0], FAKE_STUCK_TOKENS=_tokens(tmp_path, "hang", 1)
    )
    run_id = reply["run_id"]
    try:
        worker = _wait(lambda: _worker(service, run_id))
        service.run_control(run_id, "kill_task", task_id=worker["task_id"], then="hold", note="inspect")
        hold = _wait(lambda: (_kinds(service, run_id, "manual_hold") or [None])[0])
        assert hold["options"] == ["release_revision", "skip_revision"]
        time.sleep(1.5)
        assert not service.run_status(run_id).get("workers")
        assert not _kinds(service, run_id, "awaiting_finalize")
        service.run_control(run_id, "release_revision", revision_id=hold["revision_id"])
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 1)
        assert not _kinds(service, run_id, "manual_hold")
    finally:
        service.dispatcher.stop()


def test_hold_revision_keeps_it_out_while_others_finish(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS)
    run_id = reply["run_id"]
    try:
        revs = _wait(lambda: len(_revisions(service, run_id)) == 3 and _revisions(service, run_id))
        target = revs[0]
        service.run_control(run_id, "hold_revision", revision_id=target, kill=True, note="later")
        service.run_control(run_id, "hold_revision", revision_id=target)  # idempotent
        assert len(_kinds(service, run_id, "manual_hold")) == 1
        _wait(lambda: len([h for h in _kinds(service, run_id, "awaiting_finalize")]) == 2)
        assert target not in {h["revision_id"] for h in _kinds(service, run_id, "awaiting_finalize")}
        service.run_control(run_id, "release_revision", revision_id=target)
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 3)
        with pytest.raises(ValidationError, match="no open manual_hold"):
            service.run_control(run_id, "release_revision", revision_id=target)
    finally:
        service.dispatcher.stop()


def test_run_control_rejects_non_autopilot_run(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, [])
    try:
        with pytest.raises(ValidationError, match="not an autopilot run"):
            service.run_control("run_missing", "hold_revision", revision_id="x")
    finally:
        service.dispatcher.stop()


def _add_failed_import(service, run_id, n):
    with service._database() as db:
        db.execute(
            "INSERT INTO run_imports(import_id, run_id, source_name, sha256, byte_count, mtime_ns, state, error) "
            "VALUES (?, ?, ?, 'x', 1, 1, 'failed', 'conversion timed out')", [f"imp_bad{n}", run_id, f"bad{n}.pdf"])


def test_failed_imports_coalesce_while_work_runs(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], policy={"wake_hold_count": 2},
        FAKE_STUCK_PAPER=PAPERS[0], FAKE_STUCK_TOKENS=_tokens(tmp_path, "hang", 1),
    )
    run_id = reply["run_id"]
    try:
        worker = _worker_wait(service, run_id)  # other work is running
        _add_failed_import(service, run_id, 1)
        _wait(lambda: [e for e in _events(service, run_id) if e["kind"] == "import_failed"])
        time.sleep(1)
        assert service.run_status(run_id).get("wake_seq", 0) == 0  # one failure: coalesced, no wake yet
        _add_failed_import(service, run_id, 2)
        seqs = _wait(lambda: (lambda e: e if len(e) == 2 else None)([x for x in _events(service, run_id) if x["kind"] == "import_failed"]))
        assert all(e["wake"] == "coalesce" and e["scope"] == "run" for e in seqs)
        wake = _wait(lambda: service.run_status(run_id).get("wake_seq"))
        assert wake == max(e["seq"] for e in seqs)  # a single wake covers both
        time.sleep(1)
        assert len([e for e in _events(service, run_id) if e["kind"] == "import_failed"]) == 2  # once per import
        service.run_control(run_id, "kill_task", task_id=worker["task_id"])
    finally:
        service.dispatcher.stop()


def _worker_wait(service, run_id):
    return _wait(lambda: _worker(service, run_id))


def test_failed_import_wakes_at_once_when_nothing_runs(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, [])
    run_id = reply["run_id"]
    try:
        _add_failed_import(service, run_id, 1)
        ev = _wait(lambda: [e for e in _events(service, run_id) if e["kind"] == "import_failed"])
        assert "bad1.pdf" in ev[0]["summary"]
        wake = _wait(lambda: service.run_status(run_id).get("wake_seq"))
        assert wake >= ev[0]["seq"]
    finally:
        service.dispatcher.stop()


def test_attempts_exhausted_accepts_retry(tmp_path, monkeypatch) -> None:
    from paperclaw_mcp.autopilot import options_for

    assert "retry" in options_for("revision", "attempts_exhausted")
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:1])
    run_id = reply["run_id"]
    try:
        _wait(lambda: len(_kinds(service, run_id, "awaiting_finalize")) == 1)
        row = service._ap_escalate(run_id, "revision", "attempts_exhausted", "x", _revisions(service, run_id)[0])
        service.run_resolve(row["escalation_id"], "retry")
        assert not _kinds(service, run_id, "attempts_exhausted")
    finally:
        service.dispatcher.stop()


def _awaiting_events(service, run_id):
    return [e for e in _events(service, run_id) if e["kind"] == "hold" and e["scope"] == "run" and "awaiting" in e["summary"]]


def test_rerun_on_finished_run_reports_again_and_shows_superseded(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:1])
    run_id = reply["run_id"]
    try:
        _wait(lambda: service.run_status(run_id)["state"] == "awaiting_finalize")
        (r1,) = _revisions(service, run_id)
        first = len(_awaiting_events(service, run_id))
        result = service.rerun_stage(run_id, r1, "enrichment")
        r2 = result["new_revision_id"]
        _wait(lambda: len(_awaiting_events(service, run_id)) > first and service.run_status(run_id)["state"] == "awaiting_finalize")
        counts = service.run_status(run_id)["counts"]["revisions"]
        assert counts.get("superseded") == 1
        assert {h["revision_id"] for h in _kinds(service, run_id, "awaiting_finalize")} == {r2}
    finally:
        service.dispatcher.stop()


def test_pending_import_failure_survives_restart(tmp_path, monkeypatch) -> None:
    service, reply = _start(
        tmp_path, monkeypatch, PAPERS[:1], policy={"wake_hold_count": 2},
        FAKE_STUCK_PAPER=PAPERS[0], FAKE_STUCK_TOKENS=_tokens(tmp_path, "hang", 1),
    )
    run_id = reply["run_id"]
    try:
        worker = _worker_wait(service, run_id)
        _add_failed_import(service, run_id, 1)
        _wait(lambda: [e for e in _events(service, run_id) if e["kind"] == "import_failed"])
        service.dispatcher.stop()
        # restart: a fresh service on the same root has lost its in-memory pending list
        service2 = IngestService(Settings(service.settings.root))
        assert service2.ap_policy(run_id) is not None
        service2.ap_tick(run_id)
        pend = service2._ap_imp_pending[run_id]
        assert len(pend["items"]) == 1 and pend["fired_seq"] == 0
        assert len([e for e in _events(service2, run_id) if e["kind"] == "import_failed"]) == 1  # not re-emitted
        _add_failed_import(service2, run_id, 2)
        service2.ap_tick(run_id)  # count 2 reaches wake_hold_count with the rebuilt item
        events = [e for e in _events(service2, run_id) if e["kind"] == "import_failed"]
        assert len(events) == 2 and service2._ap_imp_pending[run_id]["fired_seq"] == max(e["seq"] for e in events)
    finally:
        service.dispatcher.stop()


def test_max_workers_policy_is_read_each_tick_and_overrides_server_setting(tmp_path, monkeypatch) -> None:
    from types import SimpleNamespace

    from paperclaw_mcp.autopilot import normalize_policy

    inbox = tmp_path / "root" / "inbox"
    inbox.mkdir(parents=True)
    for i in range(4):  # more papers than the limits: front_matter/structure tasks ready for each
        (inbox / f"extra{i}.txt").write_text((FIXTURES / f"{PAPERS[i % 3]}.txt").read_text(encoding="utf-8") + f"\nVariant {i}\n", encoding="utf-8")
    service, reply = _start(tmp_path, monkeypatch, PAPERS, policy={"max_workers": 2}, PAPERCLAW_MAX_WORKERS="2")
    run_id = reply["run_id"]
    d = service.dispatcher
    d.stop()
    d._workers.clear()
    killed: list[str] = []
    monkeypatch.setattr(d, "kill_run", lambda *a, **k: killed.append("x"))

    def fake_start(item):  # a worker that never finishes
        d._workers[item["task_id"]] = SimpleNamespace(run_id=item["run_id"], task_id=item["task_id"])
        with service._database() as db:  # a real worker claims it, so it is no longer ready
            db.execute("UPDATE tasks SET offered_at = now() + INTERVAL 1 DAY WHERE task_id = ?", [item["task_id"]])

    monkeypatch.setattr(d, "_start", fake_start)

    def set_workers(n: int) -> None:  # what run_resolve(set_policy) stores (needs an escalation row; store directly)
        with service._database() as db:
            service.ap_store_policy(db, run_id, {**service.ap_policy(run_id), "max_workers": normalize_policy({"max_workers": n})["max_workers"]})

    def tick() -> int:
        d._launch()
        return len(d._workers)

    assert tick() == 2 and tick() == 2
    set_workers(4)
    assert tick() == 4  # above settings.max_workers=2, next tick, no restart
    held = set(d._workers)
    set_workers(1)
    assert tick() == 4 and set(d._workers) == held and not killed  # in-flight kept, nothing new
    for task_id in list(held)[:3]:
        d._workers.pop(task_id)
    assert tick() == 1  # 1 in flight = the new limit: nothing new starts
    d._workers.clear()
    assert tick() == 1  # below the limit: exactly one new worker
    d._workers.clear()
    service._ap_escalate_done(run_id, "done")  # a done run in dispatcher.runs adds no slots
    assert not service.ap_active(run_id) and tick() == 0
    for bad in (0, 2.5, True):
        with pytest.raises(Exception):
            normalize_policy({"max_workers": bad})

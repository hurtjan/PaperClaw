"""Server-side headless dispatch: the coordinator service launches a (fake)
`claude -p` per ready task, supervises it and reports digests."""
from __future__ import annotations

import json
import re
import stat
import sys
import time
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

HERE = Path(__file__).parent
FIXTURE = HERE.parent / "fixtures" / "ingestion_examples" / "01_author_year_trial.txt"


def _next(text: str) -> str:
    assert isinstance(text, str), text
    return text.rsplit("next: ", 1)[-1].strip()


def _fake_claude(tmp_path: Path) -> Path:
    script = tmp_path / "claude"
    script.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{HERE / "fake_claude.py"}" "$@"\n')
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


def test_server_dispatch_run_with_watchdog_and_auto_finalize(tmp_path, monkeypatch) -> None:
    root = tmp_path / "root"
    hang = tmp_path / "hang-once"
    hang.write_text("x")
    for key, value in {
        "PAPERCLAW_PROJECT_ROOT": str(root),
        "PAPERCLAW_CLAUDE_BIN": str(_fake_claude(tmp_path)),
        "PAPERCLAW_WORKER_STALL_SECONDS": "4",
        "PAPERCLAW_AUTO_FINALIZE": "1",
        "FAKE_FIXTURE": "01_author_year_trial",
        "FAKE_HANG_FLAG": str(hang),
        "FAKE_DECLINE_FRONT": "1",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("PAPERCLAW_CORPUS_DATABASE", raising=False)
    settings = Settings(root)
    assert settings.claude_bin and settings.auto_finalize
    service = IngestService(settings)
    (settings.inbox / "paper.txt").write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")

    run = service.ingest(dispatch="server")
    run_id = run["run_id"]
    assert run["ready_tasks"] == [] and run["next"]["action"] == "poll"

    texts, last = [], ""
    deadline = time.monotonic() + 240
    try:
        while time.monotonic() < deadline:
            last = service.ingest_continue(run_id, [], wait_seconds=5)
            texts.append(last)
            if _next(last) != "poll":
                break
    finally:
        service.dispatcher.stop()

    everything = "\n".join(texts)
    assert _next(last) == "done", last
    assert "+" not in last.split("\n")[0] or "more" not in last  # terminal reply is never capped
    assert len(re.findall(r"^p1 done$|\bp1 done\b", everything, re.M)) == 1, everything
    assert "front_matter skipped" in everything, everything
    assert "stalled" in everything, everything
    assert not hang.exists()
    with service._database() as database:
        states = {r[0] for r in database.execute("SELECT state FROM tasks").fetchall()}
    assert states <= {"accepted", "accepted_with_warnings"}, states
    logs = list((root / "data" / "debug" / run_id).glob("*.jsonl"))
    assert logs and any(p.stat().st_size for p in logs)


def test_lease_auto_renews_and_reports_lease_left(tmp_path) -> None:
    service = IngestService(Settings(tmp_path / "root", task_lease_seconds=300))
    service.offer_seconds = 0
    (service.settings.inbox / "paper.txt").write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    service.ingest()
    task = service.get_task(service.ready_tasks()[0]["task_id"])
    assert 0 < task["lease_left"] <= 300
    reply = service.read_task_lines(task["task_id"], 1, 2, task["claim_token"])
    assert " lease_left=" in reply.split("\n", 1)[0]
    reply = service.submit_task(task["task_id"], "", task["claim_token"])
    assert reply["lease_left"] > 0


def _server_run(tmp_path, monkeypatch, claude_bin: Path, **env):
    root = tmp_path / "root"
    for key, value in {
        "PAPERCLAW_PROJECT_ROOT": str(root),
        "PAPERCLAW_CLAUDE_BIN": str(claude_bin),
        "PAPERCLAW_WORKER_STALL_SECONDS": "3",
        "FAKE_FIXTURE": "01_author_year_trial",
        **env,
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("PAPERCLAW_CORPUS_DATABASE", raising=False)
    monkeypatch.setattr("paperclaw_mcp.dispatch.BACKOFF_SECONDS", 0.05)
    settings = Settings(root)
    service = IngestService(settings)
    (settings.inbox / "paper.txt").write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    return service, service.ingest(dispatch="server")["run_id"]


def test_worker_that_never_claims_is_failed_after_three_launches(tmp_path, monkeypatch) -> None:
    bad = tmp_path / "claude"
    bad.write_text("#!/bin/sh\necho boom-auth-failure\nexit 1\n")
    bad.chmod(bad.stat().st_mode | stat.S_IEXEC)
    service, run_id = _server_run(tmp_path, monkeypatch, bad)
    seen, deadline = "", time.monotonic() + 60
    try:
        while time.monotonic() < deadline and "never claimed" not in seen:
            seen += service.ingest_continue(run_id, [], wait_seconds=2) + "\n"
    finally:
        service.dispatcher.stop()
    assert "never claimed" in seen and "exit code 1" in seen and "boom-auth-failure" in seen, seen
    with service._database() as database:
        launches = database.execute("SELECT count(*) FROM run_workers").fetchone()[0]
    assert launches == 3, launches


def test_rejected_submission_then_killed_counts_one_attempt(tmp_path, monkeypatch) -> None:
    service, run_id = _server_run(tmp_path, monkeypatch, _fake_claude(tmp_path), FAKE_BAD_SUBMIT="1")
    deadline, attempts = time.monotonic() + 60, None
    try:
        while time.monotonic() < deadline and attempts is None:
            time.sleep(0.1)
            with service._maintain_lock, service._database() as database:
                # a worker killed before its bad submit was recorded (slow start) proves nothing
                row = database.execute(
                    """SELECT t.attempts FROM tasks t WHERE EXISTS (SELECT 1 FROM task_submissions s WHERE s.task_id = t.task_id)
                       AND EXISTS (SELECT 1 FROM run_workers w WHERE w.task_id = t.task_id AND w.outcome = 'interrupted')
                       LIMIT 1"""
                ).fetchone()
            attempts = row[0] if row else None
    finally:
        service.dispatcher.stop()
    assert attempts == 1, attempts


def test_resumed_server_run_gets_workers_and_compact_digest(tmp_path, monkeypatch) -> None:
    import asyncio

    from paperclaw_mcp import server as srv

    monkeypatch.setenv("PAPERCLAW_AUTO_FINALIZE", "1")
    service, run_id = _server_run(tmp_path, monkeypatch, _fake_claude(tmp_path))
    service.dispatcher.stop()  # simulate the MCP server restarting
    (service.settings.data / "debug" / run_id / "task-mcp.json").unlink(missing_ok=True)
    fresh = IngestService(Settings(service.settings.root))
    assert run_id not in fresh.server_runs
    reply = fresh.ingest_resume(run_id)  # no dispatch: the persisted mode applies
    assert reply["dispatch"] == "server" and reply["ready_tasks"] == []
    assert "coordinator_instructions" not in reply
    assert "coordinator_instructions" in fresh.ingest_resume(run_id, instructions=True)
    monkeypatch.setattr(srv, "_service", lambda: fresh)
    tool = srv.coordinator_server()
    try:
        deadline, text = time.monotonic() + 120, ""
        while time.monotonic() < deadline:
            out = asyncio.run(tool.call_tool("ingest_continue", {"run_id": run_id, "worker_outcomes": [], "wait_seconds": 3}))
            text = out[0][0].text if isinstance(out, tuple) else out[0].text
            assert isinstance(text, str) and "\n  " not in text
            if "next: done" in text or "next: poll" in text:
                break
        with fresh._database() as database:
            launched = database.execute("SELECT count(*) FROM run_workers").fetchone()[0]
        assert launched >= 1
        assert (fresh.settings.data / "debug" / run_id / "task-mcp.json").exists()
        config = json.loads((fresh.settings.data / "debug" / run_id / "task-mcp.json").read_text(encoding="utf-8"))
        env = config["mcpServers"]["paperclaw-task"]["env"]
        paths = {k: v for k, v in env.items() if k.endswith(("_ROOT", "_DATABASE"))}
        assert paths and all(Path(v).is_absolute() for v in paths.values()), paths
    finally:
        fresh.dispatcher.stop()


def test_switch_to_host_stops_dispatcher_and_stall_is_reported(tmp_path, monkeypatch) -> None:
    service, run_id = _server_run(tmp_path, monkeypatch, tmp_path / "missing-claude")
    try:
        service.dispatcher.stop()
        digest = service.ingest_continue(run_id, [], wait_seconds=0)
        assert _next(digest) == "dispatcher_stalled" and "stalled: " in digest, digest
        service.ingest_resume(run_id, dispatch="host")
        assert run_id not in service.server_runs and run_id not in service.dispatcher.runs
        assert service.run_mode(run_id) == "host"
    finally:
        service.dispatcher.stop()


def test_server_replies_are_step_deltas_with_heartbeats(tmp_path, monkeypatch) -> None:
    from paperclaw_mcp.dispatch import HEARTBEAT_MAX
    service, run_id = _server_run(
        tmp_path, monkeypatch, _fake_claude(tmp_path), PAPERCLAW_AUTO_FINALIZE="0"
    )
    replies: list[str] = []
    try:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            replies.append(service.ingest_continue(run_id, [], wait_seconds=0.3))
            if _next(replies[-1]) == "decide":
                break
        status_before = service.ingest_status(run_id)
        assert service.ingest_status(run_id) == status_before  # a pure peek
        service.dispatcher.stop()
        idle = dict(service._idle_since)
        service.ingest_status(run_id)  # a peek must not restart the dispatcher or touch timers
        assert not service.dispatcher.alive() and service._idle_since == idle
    finally:
        service.dispatcher.stop()
    assert _next(replies[-1]) == "decide", replies[-1]
    for r in replies:
        assert "scan_incomplete" not in r and "{" not in r, r
    assert all(re.match(r"\d+/\d+ tasks · \d+ workers?( · |\n|$)", r) for r in replies)
    first, last = replies[0], replies[-1]
    assert first.count("p1 = ") == 1 and "→" in first or "p1" in first
    assert " decide: " in last and "(rev_" in last  # full revision id only on actionable lines
    beats = [r for r in replies[1:-1] if len(r.splitlines()) == 2]  # header + next: poll
    for r in replies[1:-1]:  # every other reply has a real trigger line
        if r not in beats:
            assert any(k in r for k in ("decide", "failed", "blocked:", "stalled:", " = ", "note:", "done")), r
    assert len(beats) >= 2, replies  # progress happened across heartbeats without waking
    assert all(_next(b) == "poll" for b in beats)
    assert all(len(b) <= HEARTBEAT_MAX and "decide" not in b and "failed" not in b for b in beats)
    assert all("rev_" not in b and "p1 = " not in b for b in beats)
    # steps are monotonic per paper and each handle is introduced once
    steps = [int(m) for r in replies for m in re.findall(r"p1→(\d)", r)]
    assert steps == sorted(steps) and len(set(steps)) == len(steps), steps
    assert sum(r.count("p1 = ") for r in replies) == 1
    print("FIRST:", repr(first), len(first), "\nBEAT:", repr(beats[0]), len(beats[0]), "\nLAST:", repr(last), len(last), "\nSTATUS:", repr(status_before), len(status_before))
    assert "p1 = " in status_before and "tasks" in status_before.split("\n")[0]
    assert status_before.rstrip().endswith("next: decide"), status_before
    for r in replies:
        assert not r.lstrip().startswith("{")


def test_steps_constant_matches_coordinator_table() -> None:
    from paperclaw_mcp import service as service_module
    from paperclaw_mcp.dispatch import STEPS, STAGE_STEP
    section = service_module._coordinator_sections()["steps"]
    rows = re.findall(r"^\| (\d) \| (\w+) \|", section, re.M)
    assert [(int(n), name) for n, name in rows] == list(STEPS)
    assert set(STAGE_STEP.values()) <= {n for n, _ in STEPS}


def test_exited_workers_whose_grandchildren_hold_the_pipe_are_reaped_at_once(tmp_path, monkeypatch) -> None:
    import os
    import signal
    import subprocess
    import threading
    from types import SimpleNamespace

    from paperclaw_mcp import dispatch

    monkeypatch.setattr(dispatch, "REAP_GRACE_SECONDS", 2.0)
    ended: list[str] = []
    service = SimpleNamespace(
        settings=SimpleNamespace(worker_stall_seconds=600.0, data=tmp_path),
        ap_policy=lambda run_id: None,
        task_snapshot=lambda task_id: ("running", 1),
        submission_count=lambda task_id: 0,
        worker_ended=lambda run_id, task_id, outcome, agent, code=None: ended.append(task_id) or "accepted",
    )
    disp = dispatch.Dispatcher(service)
    pids: list[int] = []
    for i in range(24):
        # the parent exits at once; its grandchild keeps the inherited stdout open for 30 s
        proc = subprocess.Popen(
            ["sh", "-c", "(sleep 30) & echo hi"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, start_new_session=True,
        )
        pids.append(proc.pid)
        worker = dispatch._Worker(f"t{i}", "r", "a", proc, None)  # type: ignore[arg-type]
        log = (tmp_path / f"t{i}.jsonl").open("a")
        worker.reader = threading.Thread(target=disp._pump, args=(worker, log), daemon=True)
        disp._workers[worker.task_id] = worker
        worker.reader.start()
    try:
        time.sleep(0.3)  # every parent has exited; the pipes stay open
        started = time.monotonic()
        disp._reap()
        assert time.monotonic() - started < 1.0
        assert disp._workers == {}  # slots freed within the one pass
        deadline = time.monotonic() + 7  # outcomes wait up to 5 s for the reader tail
        while (disp._finishing or len(ended) < 24) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert len(ended) == 24 and not disp._finishing
        # after the grace period the lingering grandchildren are killed and the readers end
        deadline = time.monotonic() + dispatch.REAP_GRACE_SECONDS + 5
        while time.monotonic() < deadline and any(t.is_alive() for t in threading.enumerate() if t.name.startswith("Thread") and t._target == disp._pump):  # type: ignore[attr-defined]
            time.sleep(0.1)
        assert not any(t._target == disp._pump and t.is_alive() for t in threading.enumerate())  # type: ignore[attr-defined]
    finally:
        for pid in pids:
            try:
                os.killpg(pid, signal.SIGKILL)
            except OSError:
                pass


def _stub_dispatcher(tmp_path, ended, **service_extra):
    from types import SimpleNamespace

    from paperclaw_mcp import dispatch

    settings = SimpleNamespace(
        worker_stall_seconds=600.0, data=tmp_path, root=tmp_path, max_workers=50, claude_bin="/usr/bin/true",
        corpus_database=tmp_path / "c.duckdb", task_lease_seconds=60,
    )
    service = SimpleNamespace(
        settings=settings, ap_policy=lambda run_id: {"max_workers": 50}, ap_active=lambda run_id: True,
        task_snapshot=lambda task_id: ("running", 1), submission_count=lambda task_id: 0,
        worker_ended=lambda run_id, task_id, outcome, agent, code=None: ended.append((task_id, outcome)) or "accepted",
        **service_extra,
    )
    return dispatch.Dispatcher(service)


def test_launch_makes_no_per_item_database_calls(tmp_path) -> None:
    ended: list = []
    calls: list = []

    def forbidden(name):
        def fail(*args, **kwargs):
            raise AssertionError(f"per-item DB call: {name}")
        return fail

    items = [
        {"run_id": "r", "task_id": f"t{i}", "revision_id": "v", "stage": "summaries", "phase": "",
         "worker_agent": "paperclaw-worker-mini", "worker_instruction": "x", "attempts0": 0, "subs0": 0}
        for i in range(12)
    ]
    disp = _stub_dispatcher(
        tmp_path, ended,
        ready_tasks=lambda run_ids, limit, with_counts=False: items,
        ap_unoffer=forbidden("ap_unoffer"),
        ap_unoffer_many=lambda ids: calls.append(list(ids)),
    )
    disp.service.task_snapshot = forbidden("task_snapshot")
    disp.service.submission_count = forbidden("submission_count")
    disp.runs = {"r"}
    disp._not_before["t0"] = time.monotonic() + 100  # skipped items are un-offered in ONE batch
    disp._not_before["t1"] = time.monotonic() + 100
    try:
        disp._launch()
        assert len(disp._workers) == 10
        assert calls == [["t0", "t1"]]
    finally:
        for worker in list(disp._workers.values()):
            worker.proc.wait(timeout=5)


def test_stop_racing_reap_records_one_outcome_per_worker(tmp_path) -> None:
    import subprocess
    import threading

    from paperclaw_mcp import dispatch

    for round_no in range(10):
        ended: list = []
        disp = _stub_dispatcher(tmp_path, ended)
        for i in range(6):
            proc = subprocess.Popen(["sh", "-c", "exit 0"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, start_new_session=True)
            worker = dispatch._Worker(f"t{round_no}-{i}", "r", "a", proc, None)  # type: ignore[arg-type]
            worker.reader = threading.Thread(target=disp._pump, args=(worker, (tmp_path / f"{worker.task_id}.log").open("a")), daemon=True)
            disp._workers[worker.task_id] = worker
            worker.reader.start()
            proc.wait()
        racer = threading.Thread(target=disp._reap)
        racer.start()
        disp.stop()
        racer.join()
        deadline = time.monotonic() + 10
        while len(ended) < 6 and time.monotonic() < deadline:
            time.sleep(0.05)
        time.sleep(0.3)
        assert sorted(t for t, _ in ended) == sorted(f"t{round_no}-{i}" for i in range(6)), ended


def test_stall_limit_scales_with_task_lines(tmp_path, monkeypatch) -> None:
    """Scoped tasks get min(MAX, BASE + PER_LINE * lines); the unscoped structure task keeps BASE."""
    service, run_id = _server_run(
        tmp_path, monkeypatch, _fake_claude(tmp_path),
        PAPERCLAW_WORKER_STALL_PER_LINE="1000", PAPERCLAW_WORKER_STALL_MAX="777",
    )
    limits: dict[str, int] = {}
    deadline = time.monotonic() + 90
    try:
        while time.monotonic() < deadline and not ({"structure"} < set(limits)):
            for w in service.dispatcher.snapshot(run_id):
                limits.setdefault(w["stage"], w["stall_limit_s"])
            time.sleep(0.05)
    finally:
        service.dispatcher.stop()
    assert limits.get("structure") == 3, limits
    assert {v for k, v in limits.items() if k != "structure"} == {777}, limits

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from paperclaw_mcp import runwait

RUN = "run_test"
RUNWAIT_FILE = Path(runwait.__file__).resolve()


def _iso(moment: datetime) -> str:
    return moment.isoformat()


def _run_dir(root: Path) -> Path:
    path = root / "data" / "runs" / RUN
    path.mkdir(parents=True, exist_ok=True)
    return path


def _event(seq: int, **fields) -> dict:
    base = {
        "seq": seq,
        "at": _iso(datetime.now(timezone.utc)),
        "run_id": RUN,
        "kind": "hold",
        "scope": "revision",
        "escalation_id": f"esc_{seq}",
        "revision_id": f"rev_{seq}",
        "publication_id": "legacy_pub_1",
        "task_id": "t_1",
        "stage": "citations",
        "summary": f"attempt {seq} failed with the same error",
        "options": ["retry", "retry_strong", "skip_revision"],
        "wake": "now",
    }
    base.update(fields)
    return base


def _append(path: Path, obj: dict) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(obj) + "\n")
        handle.flush()


def _write_status(run_dir: Path, tick: datetime | None = None, **fields) -> None:
    now = datetime.now(timezone.utc)
    payload = {
        "run_id": RUN,
        "tick_at": _iso(tick or now),
        "state": "running",
        "counts": {"revisions": {"finalized": 3, "running": 2}, "tasks": {"running": 4}},
        "running": 4,
        "ready": 0,
        "held": ["rev_9"],
        "last_progress_at": _iso(now),
        "oldest_running": None,
        "cost_usd": None,
        "unreported_holds": 0,
        "first_unreported_at": None,
        "wake_seq": 0,
        "last_seq": 0,
        "backup": None,
    }
    payload.update(fields)
    tmp = run_dir / "status.json.tmp"
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    os.replace(tmp, run_dir / "status.json")


def _run(root: Path, *extra: str) -> tuple[int, str]:
    """Run the waiter in-process; return (exit code, stdout)."""
    argv = ["--root", str(root), "--run", RUN, "--poll-seconds", "0.05", *extra]
    import contextlib
    import io

    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        code = runwait.main(argv)
    return code, buffer.getvalue()


def test_run_level_wake_exits_at_once_with_block_and_cursor(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    _append(run_dir / "events.jsonl", _event(1, kind="pause", scope="run", revision_id=None,
                                             publication_id=None, task_id=None, stage=None,
                                             summary="same error in 3 tasks: validation:x",
                                             options=["resume_run", "stop_run"]))
    started = time.monotonic()
    code, out = _run(tmp_path, "--coalesce-seconds", "30", "--timeout", "10")
    assert code == 0
    assert time.monotonic() - started < 5, "run-level events must not wait for coalescing"
    assert out.startswith(f"PAUSE run {RUN}\n")
    assert "what: same error in 3 tasks" in out
    assert "options: resume_run | stop_run" in out
    assert "cursor: 1\n" in out
    assert "--since 1" in out


def test_revision_events_are_coalesced_into_one_output(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    events = run_dir / "events.jsonl"
    _append(events, _event(1))
    _append(events, _event(2))

    def late() -> None:
        time.sleep(0.15)
        _append(events, _event(3))

    thread = threading.Thread(target=late)
    thread.start()
    started = time.monotonic()
    code, out = _run(tmp_path, "--coalesce-seconds", "0.5", "--timeout", "10")
    thread.join()
    assert code == 0
    assert time.monotonic() - started >= 0.4, "revision-level events wait the coalesce window"
    assert out.count("HOLD revision") == 3
    assert "cursor: 3\n" in out


def test_since_skips_older_events(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    events = run_dir / "events.jsonl"
    for seq in (1, 2, 3):
        _append(events, _event(seq))
    _append(events, _event(4, kind="pause", scope="run", revision_id=None, publication_id=None,
                           task_id=None, stage=None, summary="paused", options=["resume_run"]))
    code, out = _run(tmp_path, "--since", "3", "--timeout", "10")
    assert code == 0
    assert "HOLD" not in out
    assert out.startswith(f"PAUSE run {RUN}\n")
    assert "cursor: 4\n" in out


def test_frozen_tick_reports_stale_after_grace(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    old = datetime.now(timezone.utc) - timedelta(hours=1)
    _write_status(run_dir, tick=old)
    started = time.monotonic()
    code, out = _run(tmp_path, "--stale-seconds", "0.3", "--timeout", "10")
    assert code == 0
    assert time.monotonic() - started < 5
    assert out.startswith(f"STALE run {RUN}")
    assert "fallback: check run_status / ingest_status; fallback ingest_continue or host dispatch" in out
    assert "cursor: 0\n" in out


def test_quiet_run_times_out_with_status_line(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    code, out = _run(tmp_path, "--timeout", "0.3")
    assert code == 0
    status_lines = [line for line in out.splitlines() if line.startswith("status: ")]
    assert len(status_lines) == 1
    assert "running" in status_lines[0]
    assert "4 running" in status_lines[0]
    assert "1 held" in status_lines[0]
    assert "last progress" in status_lines[0]
    assert "cursor: 0\n" in out
    assert "next: " in out and "--since 0" in out


def test_half_written_last_line_is_tolerated(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    events = run_dir / "events.jsonl"
    _append(events, _event(1))
    full = json.dumps(_event(2, kind="done", scope="run", revision_id=None, publication_id=None,
                             task_id=None, stage=None, summary="all finalized",
                             options=[], report="papers 2 · finalized 2")) + "\n"
    with events.open("a", encoding="utf-8") as handle:
        handle.write(full[:25])
        handle.flush()

    def finish() -> None:
        time.sleep(0.2)
        with events.open("a", encoding="utf-8") as handle:
            handle.write(full[25:])
            handle.flush()

    thread = threading.Thread(target=finish)
    thread.start()
    code, out = _run(tmp_path, "--timeout", "10")
    thread.join()
    assert code == 0
    assert "DONE run" in out
    assert "report:\npapers 2 · finalized 2" in out
    assert "cursor: 2\n" in out


def test_wake_seq_above_cursor_wakes_and_flat_counts_read_as_n_a(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    # wake_seq 5 > --since 3: the coalesced wake fired, no new event rows needed.
    _write_status(run_dir, wake_seq=5, counts={"finalized": 9, "running": 1})
    code, out = _run(tmp_path, "--since", "3", "--timeout", "10")
    assert code == 0
    assert out.startswith(f"status: running · counts n/a")
    assert "cursor: 3\n" in out
    # wake_seq at or below the cursor does not wake; the run times out instead.
    _write_status(run_dir, wake_seq=3, counts={"revisions": {"finalized": 2}, "tasks": {}})
    code, out = _run(tmp_path, "--since", "3", "--timeout", "0.3")
    assert code == 0
    assert "2/2 finalized" in out
    assert "cursor: 3\n" in out


def test_done_state_with_nothing_new_exits_once_without_next(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir, state="done")
    _append(run_dir / "events.jsonl", _event(2, kind="done", scope="run", revision_id=None,
                                             publication_id=None, task_id=None, stage=None,
                                             summary="all finalized", options=[]))
    code, out = _run(tmp_path, "--since", "2", "--timeout", "30")
    assert code == 0
    assert out.startswith("run already done, nothing new") and "next:" not in out and "cursor: 2\n" in out
    code, out = _run(tmp_path, "--since", "1", "--timeout", "30")  # an unseen done event is still reported
    assert "DONE run" in out and "cursor: 2\n" in out


def test_awaiting_finalize_status_line(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir, state="awaiting_finalize")
    code, out = _run(tmp_path, "--timeout", "0.3")
    assert "status: awaiting_finalize" in out and "next:" in out


def test_file_path_invocation_and_argument_error(tmp_path: Path) -> None:
    run_dir = _run_dir(tmp_path)
    _write_status(run_dir)
    _append(run_dir / "events.jsonl", _event(1, kind="pause", scope="run", revision_id=None,
                                             publication_id=None, task_id=None, stage=None,
                                             summary="paused", options=["resume_run"]))
    ok = subprocess.run(
        [sys.executable, str(RUNWAIT_FILE), "--root", str(tmp_path), "--run", RUN],
        capture_output=True, text=True, timeout=60,
    )
    assert ok.returncode == 0, ok.stderr
    assert "cursor: 1" in ok.stdout
    bad = subprocess.run(
        [sys.executable, str(RUNWAIT_FILE), "--root", str(tmp_path)],
        capture_output=True, text=True, timeout=60,
    )
    assert bad.returncode == 2


def test_module_imports_only_stdlib_and_no_relative_imports() -> None:
    import ast

    allowed = {"__future__", "argparse", "json", "os", "shlex", "sys", "time", "datetime", "pathlib", "typing"}
    tree = ast.parse(RUNWAIT_FILE.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert node.level == 0, "no relative imports: the file must run by path"
            assert node.module in allowed, node.module
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] in allowed, alias.name

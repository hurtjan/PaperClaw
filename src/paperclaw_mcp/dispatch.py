"""Server-side worker dispatch: the coordinator server launches headless
`claude -p` workers itself, supervises them and reports collective digests.

Two parts: `Dispatcher` (a daemon thread: launch, watchdog, reap) and
`ServerModeMixin` (service methods for server runs: outcome handling,
maintenance, the `ingest_continue` digest). Host dispatch is unchanged.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .autopilot import _API_RE as _API_ERROR
from .autopilot import AutopilotMixin

MAX_TURNS = "30"
POLL_SECONDS = 1.0
MAINTAIN_SECONDS = 5.0  # pause between maintenance passes (separate thread)
REAP_GRACE_SECONDS = 30.0  # after the worker exits, before killing grandchildren that hold its pipe
MAX_UNCLAIMED_LAUNCHES = 3
BACKOFF_SECONDS = 5.0  # doubled per unclaimed launch
HEARTBEAT_MAX = 200  # hard cap (chars) of a reply with nothing for the coordinator to act on

# Pipeline steps, in dependency order; coordinator.md `## steps` lists the same table.
# Stage kinds map onto steps via STAGE_STEP. front_matter is a side step ("fm"): it
# defines a paper's step only when it is the only open task.
STEPS = (
    (1, "import"), (2, "structure"), (3, "bibliography"), (4, "citations"),
    (5, "enrichment"), (6, "matching"), (7, "finalize"), (8, "identity"),
)
STAGE_STEP = {
    "structure": 2, "bibliography": 3, "citations": 4,
    "citation_contexts": 5, "summaries": 5, "matching": 6, "identity_review": 8,
}
SIDE_STEP = "fm"
OTHER_STEP = "other"  # a stage kind missing from STAGE_STEP; must not crash the digest


def _one_line(text: Any) -> str:
    """Reply-safe reason text: single line, no raw JSON braces (the reply grammar is plain text)."""
    return " ".join(str(text).split()).translate({ord("{"): "(", ord("}"): ")"})


def _blocked_lines(blockers: list[dict[str, Any]]) -> list[str]:
    out = []
    for b in blockers:
        error = b.get("error") or b.get("error_type")
        out.append(f"blocked: {b.get('code', '?')}" + (f": {_one_line(error)[:100]}" if error else ""))
    return out


def paper_step(tasks: list[tuple[str, str, str]], ready: bool) -> int | str:
    """Lowest pipeline step with an unaccepted task; `fm` if only front matter is open."""
    if not tasks:
        return 1
    open_ = [t for t in tasks if t[2] not in {"accepted", "accepted_with_warnings"}]
    if open_:
        main = [STAGE_STEP.get(t[1].split(":", 1)[0]) for t in open_ if t[1] != "front_matter"]
        known = [k for k in main if k]
        if known:
            return min(known)
        return OTHER_STEP if main else SIDE_STEP  # unknown stage kind: add it to STEPS
    return 7 if ready else 6


STALL_SECONDS = 30.0  # ready tasks with no worker this long: dispatcher_stalled
_PROGRESS_TYPES = ('"type":"assistant"', '"type": "assistant"', '"type":"user"', '"type": "user"')
_FALLBACK_PROMPT = (
    "You are a PaperClaw task agent. Use only get_task, read_task_lines, "
    "submit_task and renew_task_lease of the paperclaw-task MCP, for exactly one "
    "task. Call renew_task_lease before any long writing step. Always end by "
    "calling submit_task (an answer, or a decline with a short reason)."
)


def read_profile(agent: str, root: Path) -> tuple[dict[str, str], str]:
    """Frontmatter keys and prompt body of .claude/agents/<agent>.md (checkout
    first, then the project root); a built-in prompt when no file exists."""
    for base in (Path(__file__).resolve().parents[2], Path(root)):
        path = base / ".claude" / "agents" / f"{agent}.md"
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            continue
        head, _, rest = text.removeprefix("---\n").partition("\n---\n")
        meta: dict[str, str] = {}
        for line in head.splitlines():
            key, sep, value = line.partition(":")
            if sep and not line.startswith((" ", "-")):
                meta[key.strip()] = value.strip()
        return meta, rest.strip()
    return {}, _FALLBACK_PROMPT


@dataclass
class _Worker:
    task_id: str
    run_id: str
    agent: str
    proc: subprocess.Popen
    reader: threading.Thread
    last_output: float = field(default_factory=time.monotonic)
    started: float = field(default_factory=time.monotonic)
    claimed: bool = False
    attempts0: int = 0
    subs0: int = 0
    tail: str = ""
    killed: str | None = None
    revision_id: str = ""
    stage: str = ""
    model: str = ""
    effort: str = ""
    ended: bool = False  # outcome recorded (set once, under Dispatcher._lock)
    stall_limit: float = 0.0  # seconds without progress before the kill (0: settings base)


class Dispatcher:
    """Launches, watches and reaps the headless worker processes of server-dispatched runs."""

    def __init__(self, service: Any) -> None:
        self.service = service
        self.settings = service.settings
        self.runs: set[str] = set()
        self._workers: dict[str, _Worker] = {}
        self._events: dict[str, list[dict[str, Any]]] = {}
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self.last_error: str | None = None
        self._finish_threads: set[threading.Thread] = set()
        self._profiles: dict[str, tuple[dict[str, str], str]] = {}
        self._mcp_config: dict[str, Path] = {}
        self._maint_thread: threading.Thread | None = None
        self._finishing: set[str] = set()  # exited workers whose outcome is not yet recorded
        self._unclaimed: dict[str, int] = {}
        self._not_before: dict[str, float] = {}
        self._workdir = Path(tempfile.mkdtemp(prefix="paperclaw-worker-"))

    # ---- public ---------------------------------------------------------
    def add_run(self, run_id: str) -> None:
        """Put a run under this dispatcher and start the launch loop and maintenance threads if needed."""
        with self._lock:
            self.runs.add(run_id)
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._loop, name="paperclaw-dispatcher", daemon=True
                )
                self._thread.start()
            if self._maint_thread is None or not self._maint_thread.is_alive():
                self._maint_thread = threading.Thread(
                    target=self._maintain_loop, name="paperclaw-maintain", daemon=True
                )
                self._maint_thread.start()

    def remove_run(self, run_id: str) -> None:
        with self._lock:
            self.runs.discard(run_id)

    def alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def stop(self) -> None:
        """Shut down: stop the threads, kill every remaining worker and record those outcomes as interrupted."""
        self._stop.set()
        thread, maint = self._thread, self._maint_thread  # the loop thread outlives a running maintenance pass
        for t in (thread, maint):
            if t is not None and t is not threading.current_thread():
                t.join(timeout=10)
        with self._lock:
            pending = list(self._finish_threads)
        deadline = time.monotonic() + 10  # outcomes of already-exited workers are recorded once, by their own thread
        for t in pending:
            t.join(timeout=max(deadline - time.monotonic(), 0.0))
        for worker in list(self._workers.values()):
            self._kill(worker, "stopped")
        for worker in list(self._workers.values()):
            try:
                worker.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
            worker.reader.join(timeout=5)
            with self._lock:
                self._workers.pop(worker.task_id, None)
            if not self._claim_end(worker):
                continue  # _finish already recorded it
            try:
                self.service.worker_ended(worker.run_id, worker.task_id, "interrupted", worker.agent)
            except Exception:
                pass

    def kill_run(self, run_id: str) -> None:
        """Kill every running worker of the run."""
        with self._lock:
            workers = [w for w in self._workers.values() if w.run_id == run_id]
            for worker in workers:
                self._kill(worker, "stopped by the coordinator")

    def kill_task(self, task_id: str, reason: str) -> bool:
        """Kill the server worker running `task_id`; False if no such worker."""
        with self._lock:
            worker = self._workers.get(task_id)
            if worker is None or worker.proc.poll() is not None:
                return False
            if worker.killed is None:
                self._kill(worker, reason)  # an already-killed worker keeps its first reason
            return True

    def snapshot(self, run_id: str) -> list[dict[str, Any]]:
        """Running server workers of a run. last_output/started are floats written by the
        reader thread; reading them without extra locking is fine (atomic in CPython)."""
        now = time.monotonic()
        with self._lock:
            workers = [w for w in self._workers.values() if w.run_id == run_id]
        out = []
        for w in workers:
            out.append({
                "task_id": w.task_id, "revision_id": w.revision_id, "stage": w.stage,
                "pid": w.proc.pid, "agent": w.agent, "model": w.model, "effort": w.effort,
                "age_s": int(now - w.started), "last_output_age_s": int(now - w.last_output),
                "claimed": w.claimed, "attempt": w.attempts0 + 1,
                "transcript": f"data/debug/{w.run_id}/{w.task_id}.jsonl", "killed": w.killed, "stall_limit_s": int(w.stall_limit),
            })
        return out

    def running(self, run_id: str) -> list[str]:
        with self._lock:
            return [w.task_id for w in self._workers.values() if w.run_id == run_id]

    def drain_events(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return self._events.pop(run_id, [])

    # ---- loop -------------------------------------------------------------
    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._reap()
                self._launch()
            except Exception:  # keep supervising; the next pass retries
                import logging

                self.last_error = "dispatcher pass failed (see server log)"
                logging.getLogger(__name__).exception("dispatcher pass failed")
            self._stop.wait(POLL_SECONDS)
        # stay "alive" until a maintenance pass in flight ends: its ap_tick reads alive() and
        # must not see a half-stopped dispatcher as a dead one
        maint = self._maint_thread
        if maint is not None and maint is not threading.current_thread():
            maint.join(timeout=30)

    def _maintain_loop(self) -> None:
        # DB-heavy bookkeeping (recover, settle, ap_tick incl. the status.json write) on its own thread,
        # one pass at a time, so a slow pass never delays reap + launch. maintain/ap_tick already
        # serialize through the service's own locks (the digest calls them from other threads too).
        while not self._stop.is_set():
            try:
                for run_id in list(self.runs):
                    self.service.maintain(run_id)
                    self.service.ap_tick(run_id)
            except Exception:
                import logging

                self.last_error = "dispatcher maintenance failed (see server log)"
                logging.getLogger(__name__).exception("dispatcher maintenance failed")
            self._stop.wait(MAINTAIN_SECONDS)

    def _launch(self) -> None:
        # no global ceiling: the total is the sum of each active run's CURRENT policy max_workers (read
        # fresh each tick); non-autopilot runs keep the server setting (PAPERCLAW_MAX_WORKERS)
        limits = []
        for run_id in self.runs:
            policy = self.service.ap_policy(run_id)
            if policy and not self.service.ap_active(run_id):
                continue  # paused/done runs (run_escalations: open pause or done row) add no slots
            limits.append(int(policy["max_workers"]) if policy else self.settings.max_workers)
        slots = sum(limits) - len(self._workers)
        if slots <= 0 or not self.runs:
            return
        skipped: list[str] = []
        items = self.service.ready_tasks(sorted(self.runs), slots, with_counts=True)
        for item in items:
            if item["task_id"] in self._workers or item["task_id"] in self._finishing or time.monotonic() < self._not_before.get(item["task_id"], 0.0):
                # ready_tasks stamped it offered; the dispatcher owns launching, so undo that
                skipped.append(item["task_id"])
                continue
            try:
                self._start(item)
            except Exception as exc:  # e.g. the binary vanished
                self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                self.service.worker_ended(
                    item["run_id"], item["task_id"], "failed", item["worker_agent"]
                )
                self._event(item["run_id"], item["task_id"], item["worker_agent"],
                            f"launch failed: {type(exc).__name__}")
        if skipped:
            self.service.ap_unoffer_many(skipped)

    def _task_mcp_config(self, run_id: str) -> Path:
        # Absolute: the worker runs with another cwd and must find this file.
        cached = self._mcp_config.get(run_id)
        if cached is not None and cached.exists():
            return cached
        directory = (self.settings.data / "debug" / run_id).resolve()
        directory.mkdir(parents=True, exist_ok=True)
        server = Path(sys.executable).with_name("paperclaw-task")
        env = {k: v for k, v in os.environ.items() if k.startswith("PAPERCLAW_")}
        env["PAPERCLAW_PROJECT_ROOT"] = str(self.settings.root.resolve())
        env["PAPERCLAW_CORPUS_DATABASE"] = str(Path(self.settings.corpus_database).resolve())
        env["PAPERCLAW_SERVER_DISPATCHED"] = "1"
        env["PAPERCLAW_LEASE_SECONDS"] = str(self.settings.task_lease_seconds)
        path = directory / "task-mcp.json"
        path.write_text(
            json.dumps({"mcpServers": {"paperclaw-task": {
                "type": "stdio", "command": str(server), "args": [], "env": env,
            }}}),
            encoding="utf-8",
        )
        self._mcp_config[run_id] = path
        return path

    def _start(self, item: dict[str, Any]) -> None:
        """Launch one headless worker process for a ready task (restricted to the task MCP tools)
        and start the thread that reads its output."""
        run_id, task_id, agent = item["run_id"], item["task_id"], item["worker_agent"]
        if agent not in self._profiles:
            self._profiles[agent] = read_profile(agent, self.settings.root)
        meta, prompt = self._profiles[agent]
        command = [
            self.settings.claude_bin or "claude", "-p", item["worker_instruction"],
            "--model", meta.get("model", "haiku"),
        ]
        if meta.get("effort"):
            command += ["--effort", meta["effort"]]
        command += [
            "--max-turns", MAX_TURNS,
            "--mcp-config", str(self._task_mcp_config(run_id)), "--strict-mcp-config",
            "--tools", "", "--allowedTools", "mcp__paperclaw-task__*",
            "--permission-mode", "dontAsk",
            "--output-format", "stream-json", "--verbose",
            "--no-session-persistence", "--setting-sources", "project",
            "--system-prompt", prompt,
        ]
        log = (self.settings.data / "debug" / run_id / f"{task_id}.jsonl").resolve().open(
            "a", encoding="utf-8"
        )
        proc = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, cwd=self._workdir, text=True,
            env={**os.environ, "MAX_MCP_OUTPUT_TOKENS": "200000", "PAPERCLAW_SERVER_DISPATCHED": "1",
                 "MCP_TIMEOUT": os.environ.get("MCP_TIMEOUT", "120000")},  # task-server startup
            start_new_session=True,
        )
        worker = _Worker(task_id, run_id, agent, proc, None)  # type: ignore[arg-type]
        worker.revision_id = str(item.get("revision_id") or "")
        worker.stage = str(item.get("stage") or "")
        worker.model = meta.get("model", "haiku")
        worker.effort = meta.get("effort", "")
        worker.stall_limit = self._stall_limit(item.get("task_lines"))
        if "attempts0" in item:  # counted by ready_tasks in its own connection: no DB access here
            worker.attempts0, worker.subs0 = int(item["attempts0"]), int(item["subs0"])
        else:
            worker.attempts0 = self.service.task_snapshot(task_id)[1]
            worker.subs0 = self.service.submission_count(task_id)
        worker.reader = threading.Thread(
            target=self._pump, args=(worker, log), daemon=True
        )
        with self._lock:
            self._workers[task_id] = worker
        worker.reader.start()

    def _stall_limit(self, task_lines: Any) -> float:
        """min(MAX, BASE + PER_LINE * lines); BASE without a line count."""
        base = float(self.settings.worker_stall_seconds)
        try:
            lines = int(task_lines or 0)
        except (TypeError, ValueError):
            lines = 0
        if lines <= 0:
            return base
        per_line = float(getattr(self.settings, "worker_stall_per_line", 0.0))
        top = float(getattr(self.settings, "worker_stall_max", base))
        return max(base, min(top, base + per_line * lines))

    @staticmethod
    def _pump(worker: _Worker, log: Any) -> None:
        try:
            for line in worker.proc.stdout:  # type: ignore[union-attr]
                if line.strip():
                    worker.tail = line.strip()[-200:]
                # Only model/tool traffic is progress; api_retry and other
                # system events keep flowing while the API is unreachable.
                if any(mark in line for mark in _PROGRESS_TYPES) or not line.lstrip().startswith("{"):
                    worker.last_output = time.monotonic()
                log.write(line)
                log.flush()
        finally:
            log.close()

    def _kill(self, worker: _Worker, reason: str) -> None:
        worker.killed = reason
        try:
            os.killpg(worker.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            worker.proc.kill()

    def _kill_once(self, worker: _Worker, reason: str) -> None:
        with self._lock:
            if worker.killed is None:
                self._kill(worker, reason)

    def _reap(self) -> None:
        now = time.monotonic()
        with self._lock:
            current = list(self._workers.items())
        for task_id, worker in current:
            code = worker.proc.poll()
            if code is None:
                limit = worker.stall_limit or self.settings.worker_stall_seconds
                if worker.killed is None:
                    if not worker.claimed and now - worker.started > limit:
                        worker.claimed = self.service.task_snapshot(task_id)[0] == "running"
                        if not worker.claimed:
                            self._kill_once(worker, f"stalled: task not claimed within {int(limit)} s")
                    elif now - worker.last_output > limit:
                        self._kill_once(worker, f"stalled: no progress for {int(limit)} s")
                continue
            # exited (poll() reaped the zombie): free the slot now; everything that waits (reader
            # drain, grace, killpg of grandchildren holding the pipe) runs in a per-worker thread
            thread = threading.Thread(target=self._finish_thread, args=(worker, code), daemon=True)
            with self._lock:
                if self._workers.pop(task_id, None) is None:
                    continue  # stop() took it
                self._finishing.add(task_id)
                self._finish_threads.add(thread)
                thread.start()  # started under the lock: stop() only ever joins started threads

    def _finish_thread(self, worker: _Worker, code: int) -> None:
        try:
            worker.reader.join(timeout=5)  # tail for the failure classifier
            try:
                self._finish(worker, code)
            except Exception:
                import logging

                self.last_error = "worker cleanup failed (see server log)"
                logging.getLogger(__name__).exception("worker cleanup failed")
        finally:
            with self._lock:
                self._finishing.discard(worker.task_id)
                self._finish_threads.discard(threading.current_thread())
        # lingering grandchildren (the task MCP server) keep the pipe open; after a grace period
        # kill the process group so the reader sees EOF and closes its log
        worker.reader.join(timeout=REAP_GRACE_SECONDS)
        if worker.reader.is_alive():
            import logging

            logging.getLogger(__name__).info(
                "killing lingering process group of exited worker for task %s", worker.task_id
            )
            try:
                os.killpg(worker.proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass

    def _claim_end(self, worker: _Worker) -> bool:
        """True for the one path (_finish or stop) that records this worker's outcome."""
        with self._lock:
            if worker.ended:
                return False
            worker.ended = True
            return True

    def _finish(self, worker: _Worker, code: int) -> None:
        """Record the outcome of an exited worker (completed, failed or interrupted, with an autopilot
        failure code), back off relaunches of unclaimed tasks and abort a task never claimed."""
        task_id = worker.task_id
        if not self._claim_end(worker):
            return
        if True:
            if worker.killed:
                outcome, reason = "interrupted", worker.killed
            elif code == 0:
                outcome, reason = "completed", None
            else:
                outcome, reason = "failed", f"exit code {code}"
            autopilot = self.service.ap_policy(worker.run_id) is not None
            fail_code = None
            if autopilot:  # failure class for the autopilot ladder (see autopilot.classify)
                if _API_ERROR.search(worker.tail or ""):
                    fail_code = "api_error"
                elif worker.killed == "killed_by_session":
                    fail_code = "killed_by_session"
                elif worker.killed:
                    fail_code = "worker_stalled"
                elif "error_max_turns" in (worker.tail or "") or outcome == "completed":
                    fail_code = "worker_no_submit"
                else:
                    fail_code = "worker_crashed"
            before = self.service.task_snapshot(task_id)
            claimed = worker.claimed or before[0] not in {"pending", "retry_required"} or before[1] != worker.attempts0
            if autopilot and not claimed and self.service.submission_count(task_id) != worker.subs0:
                claimed = True  # a phase hand-off (continue) changes nothing else
            state = self.service.worker_ended(worker.run_id, task_id, outcome, worker.agent, fail_code)
            if autopilot and not claimed and state in {"pending", "retry_required"} and not (worker.killed and ("stopped" in worker.killed or worker.killed == "killed_by_session")):
                # infra failure: one record per launch, the ladder holds the revision at 3
                n = self._unclaimed[task_id] = self._unclaimed.get(task_id, 0) + 1
                self._not_before[task_id] = time.monotonic() + min(BACKOFF_SECONDS * 2 ** (n - 1), 120.0)
                why = f"worker never claimed: {reason or 'exit code ' + str(code)}; last output: {worker.tail or 'none'}"
                self.last_error = why[:200]
                self.service.ap_record_infra(worker.run_id, task_id, "worker_never_claimed", why)
                self._event(worker.run_id, task_id, worker.agent, why)
                return
            if autopilot and claimed and fail_code in {"worker_crashed", "worker_stalled", "api_error"} and state in {"pending", "retry_required"}:
                n = self._unclaimed[task_id] = self._unclaimed.get(task_id, 0) + 1
                self._not_before[task_id] = time.monotonic() + min(BACKOFF_SECONDS * 2 ** (n - 1), 120.0)
            if not claimed and state in {"pending", "retry_required"}:
                n = self._unclaimed[task_id] = self._unclaimed.get(task_id, 0) + 1
                self._not_before[task_id] = time.monotonic() + min(BACKOFF_SECONDS * 2 ** (n - 1), 120.0)
                if n >= MAX_UNCLAIMED_LAUNCHES:
                    why = f"worker never claimed: {reason or 'exit code ' + str(code)}; last output: {worker.tail or 'none'}"
                    self.last_error = why[:200]
                    self.service.abort_unclaimed(worker.run_id, task_id, why)
                    self._event(worker.run_id, task_id, worker.agent, why)
                    return
            elif claimed and not (autopilot and fail_code in {"worker_crashed", "worker_stalled", "api_error"}):
                self._unclaimed.pop(task_id, None)
            if reason and state in {"retry_required", "aborted", "pending"}:
                self._event(worker.run_id, task_id, worker.agent, reason)

    def _event(self, run_id: str, task_id: str, agent: str, reason: str) -> None:
        with self._lock:
            self._events.setdefault(run_id, []).append(
                {"task_id": task_id, "agent": agent, "reason": reason}
            )


class ServerModeMixin(AutopilotMixin):
    """IngestService methods for runs dispatched by the server."""

    _TERMINAL = {"completed", "blocked"}

    def _server_init(self) -> None:
        self.server_runs: set[str] = set()
        self.dispatcher: Dispatcher | None = None
        self._maintain_lock = threading.RLock()
        self._digest_seen: dict[str, set[str]] = {}
        self._digest_state: dict[str, dict[str, Any]] = {}
        self._digest_locks: dict[str, threading.RLock] = {}
        self._digest_locks_guard = threading.Lock()
        self._idle_since: dict[str, float] = {}
        self._ap_init()

    def _mode_table(self, database: Any) -> None:
        database.execute(
            "CREATE TABLE IF NOT EXISTS run_dispatch (run_id VARCHAR PRIMARY KEY, mode VARCHAR, host_gets INTEGER DEFAULT 0)"
        )

    def set_run_mode(self, run_id: str, mode: str) -> None:
        """Persist how the run is dispatched ("server" or "host")."""
        with self._database() as database:  # type: ignore[attr-defined]
            self._mode_table(database)
            database.execute(
                "INSERT INTO run_dispatch(run_id, mode) VALUES (?, ?) ON CONFLICT (run_id) DO UPDATE SET mode = excluded.mode",
                [run_id, mode],
            )

    def run_mode(self, run_id: str) -> str | None:
        """The persisted dispatch mode of the run, or None if none was recorded."""
        with self._database() as database:  # type: ignore[attr-defined]
            self._mode_table(database)
            row = database.execute("SELECT mode FROM run_dispatch WHERE run_id = ?", [run_id]).fetchone()
        return row[0] if row else None

    def _is_server_run(self, run_id: str) -> bool:
        """True for a server-dispatched run; restores one persisted by an earlier
        server process (dispatcher included) on first use."""
        if run_id in self.server_runs:
            return True
        if self.run_mode(run_id) == "server":
            self.register_server_run(run_id)
            return True
        return False

    def register_server_run(self, run_id: str) -> None:
        """Mark the run as server-dispatched, persist that, and hand it to the dispatcher (created on demand)."""
        self.server_runs.add(run_id)
        self.set_run_mode(run_id, "server")
        self._digest_state.pop(run_id, None)
        if self.dispatcher is None:
            self.dispatcher = Dispatcher(self)  # type: ignore[arg-type]
        self.dispatcher.add_run(run_id)

    def unregister_server_run(self, run_id: str) -> None:
        """Switch a run to host dispatch: the server dispatcher stops launching for it."""
        self.server_runs.discard(run_id)
        self.set_run_mode(run_id, "host")
        if self.dispatcher is not None:
            self.dispatcher.remove_run(run_id)

    def note_host_get_task(self, database: Any, task_id: str) -> None:
        """A host (not server-launched) worker claimed a task of a server run."""
        if os.environ.get("PAPERCLAW_SERVER_DISPATCHED"):
            return
        if True:
            self._mode_table(database)
            database.execute(
                """UPDATE run_dispatch SET host_gets = host_gets + 1
                   WHERE mode = 'server' AND run_id IN (SELECT run_id FROM run_tasks WHERE task_id = ?)""",
                [task_id],
            )

    def _stall_reason(self, run_id: str, ready: int, running: int, peek: bool = False) -> str | None:
        """`peek` only reads: no timer is written and a dead dispatcher is not restarted."""
        d = self.dispatcher
        if not ready or running:
            if not peek:
                self._idle_since.pop(run_id, None)
            return None
        since = self._idle_since.get(run_id, time.monotonic()) if peek else self._idle_since.setdefault(run_id, time.monotonic())
        reason = None
        if d is None or not d.alive():
            reason = "dispatcher thread not alive" + ("" if peek else " (restarted)")
            if not peek:
                self.register_server_run(run_id)
        elif not self.settings.claude_bin:
            reason = "claude binary not found (set PAPERCLAW_CLAUDE_BIN or PATH of the MCP server)"
        elif time.monotonic() - since > STALL_SECONDS:
            reason = "ready tasks but no worker started"
        if reason and d is not None and d.last_error:
            reason += f"; last launch error: {d.last_error}"
        return reason

    def worker_ended(
        self, run_id: str, task_id: str, outcome: str, worker_id: str | None = None, code: str | None = None
    ) -> str:
        """Record a finished worker process; free a claim it left behind (this
        counts as a used attempt) and re-offer the task. Returns the task state."""
        with self._database() as database:  # type: ignore[attr-defined]
            if database.execute("SELECT 1 FROM tasks WHERE task_id = ?", [task_id]).fetchone() is None:
                return "unknown"  # the paper was archived; nothing to record against
            database.execute(
                "INSERT INTO run_workers(association_id, run_id, task_id, worker_id, outcome) VALUES (?, ?, ?, ?, ?)",
                [self._identifier("worker"), run_id, task_id, worker_id, outcome],  # type: ignore[attr-defined]
            )
            held = database.execute(
                "SELECT state, attempts, max_attempts FROM tasks WHERE task_id = ?",
                [task_id],
            ).fetchone()
            if held is None:
                return "unknown"
            state = held[0]
            if state == "running":
                state, _ = self._end_attempt(  # type: ignore[attr-defined]
                    database, task_id, held[1], held[2], "released_on_report",
                    code or "released_on_report", f"worker {outcome} without submitting",
                )
            elif state in {"pending", "retry_required"}:
                database.execute(
                    "UPDATE tasks SET offered_at = NULL WHERE task_id = ?", [task_id]
                )
            return state

    def task_snapshot(self, task_id: str) -> tuple[str, int]:
        """(state, attempts) of a task; used to tell whether a worker claimed it."""
        with self._database() as database:  # type: ignore[attr-defined]
            row = database.execute(
                "SELECT state, attempts FROM tasks WHERE task_id = ?", [task_id]
            ).fetchone()
        return (row[0], row[1]) if row else ("unknown", 0)

    def submission_count(self, task_id: str) -> int:
        """How many submissions the task has received so far."""
        with self._database() as database:  # type: ignore[attr-defined]
            return database.execute(
                "SELECT count(*) FROM task_submissions WHERE task_id = ?", [task_id]
            ).fetchone()[0]

    def abort_unclaimed(self, run_id: str, task_id: str, reason: str) -> None:
        """Give up on a task whose workers never claimed it; the settle pass
        then closes it as failed with this reason."""
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute(
                "UPDATE tasks SET state = 'aborted', attempts = max_attempts, claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL, offered_at = NULL WHERE task_id = ?",
                [task_id],
            )
            self._record_submission(  # type: ignore[attr-defined]
                database, task_id, self._attempts(database, task_id),  # type: ignore[attr-defined]
                reason, "worker_never_claimed", [{"code": "worker_never_claimed", "reason": reason}],
            )

    def maintain(self, run_id: str) -> None:
        """Recover expired claims, plan matching, settle exhausted tasks, auto-finalize."""
        with self._maintain_lock:
            with self._database() as database:  # type: ignore[attr-defined]
                self._recover(database, run_id)  # type: ignore[attr-defined]
                self._plan_pending_matching(  # type: ignore[attr-defined]
                    database, run_id, only_run=True, force=False
                )
            self._settle_pass(run_id)  # type: ignore[attr-defined]

    def server_digest(self, run_id: str, wait_seconds: float = 0) -> str:
        """Server-run reply as short text (grammar: coordinator.md `## steps`).
        Returns early only when the coordinator must act (decide/done/nothing_to_do/
        dispatcher_stalled, new blocker, revision failure, first call); otherwise
        after `wait_seconds` (clamped to 90) a heartbeat of at most HEARTBEAT_MAX chars."""
        self._revive_converter(run_id)  # type: ignore[attr-defined]
        with self._database() as database:  # type: ignore[attr-defined]
            self._require_run(database, run_id)  # type: ignore[attr-defined]
        deadline = time.monotonic() + min(max(float(wait_seconds), 0.0), 90.0)
        with self._digest_lock(run_id):  # concurrent calls on one run must not interleave
            st = self._digest_state.setdefault(run_id, {
                "steps": {}, "announced": set(), "notes": [], "failed_at": {}, "stall": None,
                "blockers": None, "first": True,
            })
            urgent = False
            while True:
                with self._maintain_lock:  # corpus connections must not overlap
                    self.maintain(run_id)
                    view = self._collect(run_id, consume=True)
                st["notes"].extend(view["notes"])
                for item in view["failures"]:
                    st.setdefault("fail_lines", []).append(item)
                    urgent = True
                if view["decide"]:
                    st.setdefault("decide_lines", []).extend(view["decide"])
                    urgent = True
                blockers_fp = json.dumps(view["blockers"], sort_keys=True, default=str)
                if (
                    urgent or st["first"] or st["blockers"] != blockers_fp
                    or view["action"] in {"decide", "done", "nothing_to_do", "dispatcher_stalled"}
                ):
                    reply = self._render_reply(run_id, st, view, blockers_fp, actionable=True)
                    st["first"] = False
                    return reply
                if deadline - time.monotonic() <= 0:
                    return self._render_reply(run_id, st, view, blockers_fp, actionable=False)
                time.sleep(min(1.0, deadline - time.monotonic()))

    def _digest_lock(self, run_id: str) -> Any:
        with self._digest_locks_guard:
            return self._digest_locks.setdefault(run_id, threading.RLock())

    @staticmethod
    def _step_label(step: Any) -> str:
        if isinstance(step, int):
            return f"{step} {dict(STEPS).get(step, '?')}"
        return str(step)

    def _render_reply(
        self, run_id: str, st: dict[str, Any], view: dict[str, Any], blockers_fp: str, actionable: bool
    ) -> str:
        """Render the digest text: a progress header, step moves since the last reply with a handle
        legend, failures, decisions, blockers and notes (actionable replies only), then `next:`.
        Non-actionable heartbeats are kept within HEARTBEAT_MAX."""
        handles, names, steps = view["handles"], view["names"], view["steps"]
        announced: set[str] = st["announced"]
        last: dict[str, Any] = st["steps"]
        head = f"{view['accepted']}/{view['total']} tasks · {len(view['running'])} worker{'s' if len(view['running']) != 1 else ''}"
        nxt = f"next: {view['action']}"
        extra: list[str] = []  # lines after the header, before next
        if actionable:
            for line in st.pop("decide_lines", []):
                extra.append(f"{handles.get(line['revision_id'], line['revision_id'])} decide: {_one_line(line['reason'])[:60]} ({line['revision_id']})")
            fails = {(i["revision_id"], i["reason"]): i for i in st.pop("fail_lines", [])}
            for item in fails.values():
                rid = item["revision_id"]
                at = st["failed_at"].setdefault(rid, last.get(rid) if isinstance(last.get(rid), int) else steps.get(rid))
                where = f" at {self._step_label(at)}" if isinstance(at, int) else ""
                extra.append(f"{handles.get(rid, rid)} failed{where}: {_one_line(item['reason'])[:80]} ({rid})")
            if st["blockers"] != blockers_fp and view["blockers"]:
                extra.extend(_blocked_lines(view["blockers"]))
            st["blockers"] = blockers_fp
            if view["stall"] and view["stall"] != st["stall"]:
                extra.append(f"stalled: {_one_line(view['stall'])[:150]}")
            st["stall"] = view["stall"]
            counted: dict[str, int] = {}
            for note in st["notes"]:
                key = _one_line(note)[:100]
                counted[key] = counted.get(key, 0) + 1
            for note, n in list(counted.items())[:5]:
                extra.append(f"note: {note}" + (f" x{n}" if n > 1 else ""))
            if len(counted) > 5:
                extra.append(f"note: +{len(counted) - 5} more kinds")
            st["notes"] = []
        mentioned = {line.split(" ", 1)[0] for line in extra}
        # Step changes since the last reply, oldest handle first; overflow stays pending.
        moves = [(rid, steps[rid]) for rid in handles if steps[rid] != last.get(rid)
                 and steps[rid] != "failed"]
        legend: list[str] = []
        parts: list[str] = []
        budget = None if actionable else HEARTBEAT_MAX - len(head) - len(nxt) - 4
        used = 0
        shown = 0
        for rid, step in moves:
            h = handles[rid]
            token = f"{h}→{step}" if isinstance(step, int) else f"{h} {step}"
            cost = len(token) + 1
            leg = f"{h} = {names[rid]}" if rid not in announced and h not in mentioned else None
            if leg:
                cost += len(leg) + 1
            if budget is not None and used + cost + 8 > budget:
                break
            if budget is None and shown >= 8 and view["action"] not in {"done", "nothing_to_do"}:
                break
            parts.append(token)
            if leg:
                legend.append(leg)
            used += cost
            shown += 1
            last[rid] = step
            announced.add(rid)
        for rid, step in steps.items():  # failed papers: no move token, remember them
            if step == "failed":
                last[rid] = step
        if len(moves) > shown:
            parts.append(f"+{len(moves) - shown} more")
        for rid in handles:
            if f"{handles[rid]} " in " ".join(extra) + " " and rid not in announced:
                legend.append(f"{handles[rid]} = {names[rid]}")
                announced.add(rid)
        lines = [head + (" · " + " ".join(parts) if parts else "")] + legend + extra + [nxt]
        return "\n".join(lines)

    def server_status(self, run_id: str) -> str:
        """Full snapshot in the reply vocabulary; a pure peek (no tracker is touched)."""
        self._revive_converter(run_id)  # type: ignore[attr-defined]
        with self._database() as database:  # type: ignore[attr-defined]
            self._require_run(database, run_id)  # type: ignore[attr-defined]
        view = self._collect(run_id, consume=False)
        lines = [f"{view['accepted']}/{view['total']} tasks · {len(view['running'])} worker{'s' if len(view['running']) != 1 else ''}"]
        for rid, h in view["handles"].items():
            step = view["steps"][rid]
            open_n = view["open_tasks"].get(rid, 0)
            lines.append(f"{h} = {view['names'][rid]}: {self._step_label(step)}" + (f" ({open_n} open tasks)" if open_n else ""))
        for rid, reason in view["held"].items():
            lines.append(f"{view['handles'].get(rid, rid)} decide: {_one_line(reason)[:60]} ({rid})")
        if view["blockers"]:
            lines.extend(_blocked_lines(view["blockers"]))
        if view["stall"]:
            lines.append(f"stalled: {_one_line(view['stall'])[:150]}")
        lines.append(f"next: {view['action']}")
        return "\n".join(lines)

    def _collect(self, run_id: str, consume: bool) -> dict[str, Any]:
        """Read the run once. `consume` marks fresh comments seen and drains
        dispatcher events; without it nothing is changed."""
        seen = self._digest_seen.setdefault(run_id, set())
        with self._database() as database:  # type: ignore[attr-defined]
            self._ensure_comments(database)  # type: ignore[attr-defined]
            snap = self._snapshot(database, run_id, peek=True)  # type: ignore[attr-defined]
            revisions = database.execute(
                """SELECT DISTINCT r.revision_id, r.status, r.created_at, s.source_name FROM run_tasks rt
                   JOIN tasks t ON t.task_id = rt.task_id
                   JOIN revisions r ON r.revision_id = t.revision_id
                   JOIN sources s ON s.source_id = r.source_id
                   WHERE rt.run_id = ? ORDER BY r.created_at, r.revision_id""",
                [run_id],
            ).fetchall()
            tasks = database.execute(
                """SELECT t.revision_id, t.stage, t.state FROM run_tasks rt
                   JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?""",
                [run_id],
            ).fetchall()
            comments = database.execute(
                """SELECT c.comment_id, c.revision_id, c.kind, c.comment
                   FROM revision_comments c WHERE c.revision_id IN (
                       SELECT t.revision_id FROM run_tasks rt JOIN tasks t
                       ON t.task_id = rt.task_id WHERE rt.run_id = ?)
                   ORDER BY c.created_at, c.comment_id""",
                [run_id],
            ).fetchall()
        handles = {r[0]: f"p{i}" for i, r in enumerate(revisions, 1)}
        names = {r[0]: (r[3] or "?")[:40] for r in revisions}
        done = {c[1] for c in comments if c[2] == "auto_finalize_done"}
        failed = {c[1] for c in comments if c[2] in {"failed", "auto_finalize_failed"}}
        held_reason = {c[1]: c[3].removeprefix("needs_review: ") for c in comments if c[2] == "needs_review"}
        notes: list[str] = []
        failures: list[dict[str, str]] = []
        decide: list[dict[str, str]] = []
        fresh_seen: list[str] = []
        for comment_id, revision_id, kind, text in comments:
            if comment_id in seen:
                continue
            if kind in {"failed", "auto_finalize_failed"}:
                failures.append({"revision_id": revision_id, "reason": " ".join(text.removeprefix("failed: ").split())})
            elif kind == "note":
                notes.append(f"{handles.get(revision_id, revision_id)} {text.removeprefix('note: ')}")
            elif kind == "needs_review":
                decide.append({"revision_id": revision_id, "reason": text.removeprefix("needs_review: ")})
            elif kind == "auto_finalize_done":
                pass
            else:
                continue
            fresh_seen.append(comment_id)
        if consume:
            seen.update(fresh_seen)
            for event in (self.dispatcher.drain_events(run_id) if self.dispatcher else []):
                notes.append(f"{event.get('agent', 'worker')}: {event.get('reason', '')}")
        else:
            failures, decide, notes = [], [], []
        ready = {"ready_to_finalize", "ready_to_finalize_with_warnings"}
        accepted_states = {"accepted", "accepted_with_warnings"}
        held = {
            r[0]: held_reason[r[0]] for r in revisions
            if r[0] in held_reason and r[1] in ready  # a manually finalized paper is no longer held
        }
        for revision_id, status, _c, _n in revisions:
            if status in ready and not self.settings.auto_finalize and revision_id not in held:
                held[revision_id] = "ready_to_finalize"
                key = f"ready:{revision_id}"
                if consume and key not in seen:
                    seen.add(key)
                    decide.append({"revision_id": revision_id, "reason": "ready_to_finalize"})
        steps: dict[str, Any] = {}
        open_tasks: dict[str, int] = {}
        in_progress = 0
        for revision_id, status, _c, _n in revisions:
            own = [t for t in tasks if t[0] == revision_id]
            open_ = [t for t in own if t[2] not in accepted_states]
            open_tasks[revision_id] = len(open_)
            if revision_id in done:
                steps[revision_id] = "done"
            elif revision_id in held:
                steps[revision_id] = "held"
            elif revision_id in failed:
                steps[revision_id] = "failed"
            elif status in {"not_a_paper", "removed"}:
                steps[revision_id] = "excluded"
            elif status == "maintenance" and not open_:
                steps[revision_id] = "done"  # identity review pseudo-revision: never finalized
            else:
                steps[revision_id] = paper_step(own, status in ready)
                in_progress += 1
        running = self.dispatcher.running(run_id) if self.dispatcher else []
        stall = self._stall_reason(run_id, self._ready_count(run_id), len(running), peek=not consume)  # type: ignore[attr-defined]
        accepted_all = sum(1 for t in tasks if t[2] in accepted_states)
        state = snap["state"]
        blockers = snap.get("blockers") or []
        with self._database() as database:  # type: ignore[attr-defined]
            importing = database.execute(
                "SELECT count(*) FROM run_imports WHERE run_id = ? AND state IN ('queued', 'converting')", [run_id]
            ).fetchone()[0]
        if importing:  # scanning/converting still under way: transient, not a blocker
            blockers = [b for b in blockers if b.get("code") != "scan_incomplete"]
        over = not running and not in_progress and state in self._TERMINAL
        empty = not running and not tasks and state == "completed"
        if decide or (held and not consume):
            action = "decide"
        elif stall:
            action = "dispatcher_stalled"
        elif empty:
            action = "nothing_to_do"
        elif over:
            action = "done"
        else:
            action = "poll"
        return {
            "handles": handles, "names": names, "steps": steps, "open_tasks": open_tasks,
            "notes": notes, "failures": failures, "decide": decide, "held": held,
            "running": running, "accepted": accepted_all, "total": len(tasks),
            "blockers": blockers, "stall": stall, "action": action,
        }

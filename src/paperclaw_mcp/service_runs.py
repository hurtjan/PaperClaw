"""Coordinator entry points: ingest, resume, continue, status, ready tasks."""
from __future__ import annotations

from datetime import timedelta
from typing import Any


from . import ingest_store
from .debug import append_trace
from .task_rules import (
    ValidationError,
    _worker_agent_for,
)
from .service_common import (
    _ISOLATION_WAIVER_SENTENCE,
    _RELEASING_OUTCOMES,
    _WORKER_OUTCOMES,
    _cookbook,
    _coordinator_section,
    _coordinator_text,
    _traced,
    _utcnow,
)


class RunFlowMixin:
    """IngestService part with the coordinator tools that start, report on and drive a run."""

    def ingest(
        self,
        debug: bool = True,
        isolation_waiver: bool = False,
        dispatch: str = "host",
        autopilot: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Tool: start a run over the inbox. Imports the files, plans matching, and returns the
        snapshot with the coordinator instructions; a server run is registered with the dispatcher
        (and autopilot reply added), a host run is left for the host to dispatch."""
        if dispatch not in {"host", "server"}:
            raise ValidationError('dispatch must be "server" or "host"')
        policy = self._ap_policy_arg(autopilot, dispatch)
        arguments = {"debug": debug, "isolation_waiver": isolation_waiver, "dispatch": dispatch}
        if autopilot is not None:
            arguments["autopilot"] = autopilot
        rejection = self._waiver_rejection() if isolation_waiver else None
        if rejection is not None:
            # Reject before any run row exists or the inbox is imported; only the
            # process-level trace, when enabled, records the refusal.
            def reject() -> dict[str, Any]:
                raise ValidationError(rejection)

            process_trace = self.settings.debug_trace
            return self._execute(
                "ingest",
                arguments,
                [] if process_trace is None else [(None, process_trace)],
                reject,
            )
        run_id = self._identifier("run")
        enabled = debug or self.settings.debug
        targets = [(run_id, self.settings.run_debug_trace(run_id))] if enabled else []

        def start() -> dict[str, Any]:
            self._archive_quietly()  # papers of finished runs leave the ingestion database first
            with self._database() as database:
                ingest_store.insert_run(database, run_id, enabled, isolation_waiver)
                if policy is not None:
                    self.ap_store_policy(database, run_id, policy)
            try:
                self._enqueue_imports(run_id)
                self._start_imports(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
            with self._database() as database:
                # Ready revisions from before the matching stage, and revisions
                # deferred while the corpus was locked, plan matching here.
                self._plan_pending_matching(database, run_id, only_run=False)
                full = self._full_snapshot(
                    database, run_id, offer=dispatch == "host", peek=dispatch == "server"
                )
                reply = {
                    **self._compact_snapshot(full),
                    "imported": full["imported"],
                    "debug": full["debug"],
                    "coordinator_instructions": _coordinator_text(),
                }
            if dispatch == "server":
                self.register_server_run(run_id)
                reply = self._server_reply(reply, run_id)
                if policy is not None:
                    reply = self.ap_reply(reply, run_id)
            else:
                self.set_run_mode(run_id, "host")
            return reply

        return self._execute("ingest", arguments, targets, start)

    def _ap_policy_arg(self, autopilot: dict[str, Any] | None, dispatch: str) -> dict[str, Any] | None:
        if autopilot is None:
            return None
        if dispatch != "server":
            raise ValidationError("autopilot requires dispatch=server")
        from .autopilot import normalize_policy

        return normalize_policy(autopilot)

    @staticmethod
    def _server_reply(reply: dict[str, Any], run_id: str) -> dict[str, Any]:
        """Server dispatch: the host hands out nothing and only polls."""
        reply["ready_tasks"] = []
        reply["dispatch"] = "server"
        reply["next"] = {
            "action": "poll",
            "next_call": {"tool": "ingest_continue", "arguments": {"run_id": run_id, "worker_outcomes": [], "wait_seconds": 90}},
            "terminal": False,
            "instruction": "Server dispatch: do not dispatch workers. Poll ingest_continue(run_id, [], wait_seconds=90); handle needs_review.",
        }
        reply.pop("dispatch_policy", None)
        return reply

    def _record_run_error(self, run_id: str, error: Exception) -> None:
        with self._database() as database:
            ingest_store.block_run(database, run_id, type(error).__name__)

    @_traced
    def inbox_scan(self) -> list[dict[str, str]]:
        """Compatibility import entry point; each scan still creates a resumable run."""
        return self.ingest()["imported"]

    @staticmethod
    def _require_run(database: Any, run_id: str) -> tuple[Any, ...]:
        row = ingest_store.run_row(database, run_id)
        if row is None:
            raise ValidationError("unknown run_id")
        return row

    @_traced
    def ingest_status(
        self,
        run_id: str | None = None,
        verbose: bool = False,
        wait_seconds: float = 0,
        full_review: bool = False,
    ) -> dict[str, Any]:
        """Tool: read-only status of one run (the digest text for a server run), or the list of
        unfinished runs when run_id is None."""
        if run_id is not None and self._is_server_run(run_id):
            return self.server_status(run_id)  # text; a pure peek
        result = self._ingest_status(run_id, verbose, wait_seconds)
        if run_id is None:
            result["coordinator_instructions"] = _coordinator_text()
        for snap in result.get("unfinished_runs", [result]):
            if isinstance(snap.get("review"), list) and snap["review"]:
                snap["review"] = self._review_view(snap["review"], full_review)
        return result

    def _ingest_status(
        self, run_id: str | None, verbose: bool, wait_seconds: float
    ) -> dict[str, Any]:
        """Snapshot of one run (optionally waiting up to wait_seconds for a change), or of every
        unfinished run with the next action when run_id is None."""
        if run_id is not None:
            self._revive_converter(run_id)
        if run_id is not None and wait_seconds > 0:
            with self._database() as database:
                snapshot = self._snapshot(database, run_id, verbose, peek=True)
            if self._should_wait(snapshot):
                self._await_change(run_id, wait_seconds)
                with self._database() as database:
                    return self._snapshot(database, run_id, verbose, peek=True)
            return snapshot
        with self._database() as database:
            if run_id is not None:
                return self._snapshot(database, run_id, verbose, peek=True)
            run_ids = ingest_store.unfinished_run_ids(database)
            snapshots = [
                self._snapshot(database, item, peek=True) for item in run_ids
            ]
            completed = ingest_store.completed_run_count(database)
            return {
                "unfinished_runs": [
                    item for item in snapshots if item["state"] != "completed"
                ],
                "completed_run_count": completed,
                "next": {
                    "action": "select_run_to_resume"
                    if any(item["state"] != "completed" for item in snapshots)
                    else "ingest_new_work",
                    "tool": "ingest_resume"
                    if any(item["state"] != "completed" for item in snapshots)
                    else "ingest",
                    "instruction": _coordinator_section(
                        "select_run_to_resume"
                        if any(item["state"] != "completed" for item in snapshots)
                        else "ingest_new_work"
                    ),
                },
                "cookbook": _cookbook(False),
            }

    def s2_fetch(
        self, mode: str, ids: list[str] | None = None, force: bool = False, limit: int | None = None,
        all: bool = False,
    ) -> dict[str, Any]:
        """Run one explicit Semantic Scholar pull (see ``s2.S2Service``); the only network path besides the script."""
        from .s2 import S2Service

        return S2Service(self.settings).run(mode, ids, force, limit, all)

    def arxiv_fetch(self, ids: list[str], prefer: str = "source", force: bool = False) -> dict[str, Any]:
        """Download arXiv LaTeX source (or PDF) into the inbox; explicit user action, the only arXiv network path besides the script."""
        from .arxiv import ArxivService

        return ArxivService(self.settings).fetch(ids, prefer, force)

    @_traced
    def ingest_resume(
        self,
        run_id: str,
        reopen_revision: str | None = None,
        full_review: bool = False,
        dispatch: str | None = None,
        instructions: bool = False,
    ) -> dict[str, Any]:
        """Tool: pick up an existing run: optionally reopen a revision, recover stale claims, re-plan,
        re-offer open tasks and restart imports; returns the snapshot. Keeps the run's persisted
        dispatch mode unless dispatch is given."""
        if dispatch not in {None, "host", "server"}:
            raise ValidationError('dispatch must be "server" or "host"')
        if dispatch is None:  # keep the run's persisted mode
            dispatch = self.run_mode(run_id) or "host"
        if dispatch == "host":
            self.unregister_server_run(run_id)
        with self._database() as database:
            run = self._require_run(database, run_id)
            if reopen_revision is not None:
                self._reopen_revision(database, run_id, reopen_revision)
            recovered = self._recover_and_plan(database, run_id, force_matching=True)
            # The coordinator may have lost what it was shown: re-offer.
            ingest_store.reoffer_open_tasks(database, run_id)
            ingest_store.clear_run_block(database, run_id)
        if not run[2]:
            try:
                self._recover_imports(run_id)
                self._enqueue_imports(run_id)
                self._start_imports(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
        # A server run must not mark its ready tasks offered: the dispatcher
        # would then skip them for the whole offer window.
        result = self._settle_and_snapshot(run_id, peek=dispatch == "server")
        if recovered:
            result["recovered_task_ids"] = recovered
        # A resume shows the whole review once; continues then send deltas.
        self._apply_review_delta(run_id, result, full_review, reset=True)
        if instructions:
            result["coordinator_instructions"] = _coordinator_text()
        if dispatch == "server":
            self.register_server_run(run_id)
            result = self._server_reply(result, run_id)
        return result

    def _record_worker_outcomes(
        self, database: Any, run_id: str, worker_outcomes: list[dict]
    ) -> tuple[list[dict[str, Any]], list[str]]:
        """Validate and store the coordinator's worker reports; (recorded, released task ids)."""
        recorded: list[dict[str, Any]] = []
        released: list[str] = []
        for item in worker_outcomes:
            if not isinstance(item, dict) or set(item) - {
                "task_id",
                "worker_id",
                "outcome",
            }:
                raise ValidationError(
                    "worker outcomes permit only task_id, worker_id and outcome; never forward source evidence or tokens"
                )
            task_id, outcome, worker_id = (
                item.get("task_id"),
                item.get("outcome"),
                item.get("worker_id"),
            )
            if (
                not isinstance(task_id, str)
                or not isinstance(outcome, str)
                or outcome not in _WORKER_OUTCOMES
                or (worker_id is not None and not isinstance(worker_id, str))
            ):
                raise ValidationError(
                    "invalid worker outcome: expected task_id, optional worker_id, and completed/failed/interrupted/lost/capability_unavailable/task_unavailable"
                )
            if not ingest_store.task_in_run(database, run_id, task_id):
                raise ValidationError("worker task does not belong to this run")
            duplicate = (
                worker_id is not None
                and ingest_store.worker_reported(database, run_id, task_id, worker_id)
            )
            ingest_store.insert_worker_outcome(
                database, self._identifier("worker"), run_id, task_id, worker_id, outcome
            )
            if outcome in _RELEASING_OUTCOMES and not duplicate:
                # The coordinator reports a worker only after the host says
                # it ended, so a task still `running` here was left without
                # a submit (this holds for `completed` too: a worker that
                # submitted would have moved the task out of `running`).
                # Free the claim now instead of waiting out the lease.
                # Choice: the report cannot name which claim it covers, so
                # a still-running task is released (a repeated report from
                # the same worker_id is ignored). The release counts as a
                # used attempt so a worker that always stops cannot loop.
                held = ingest_store.task_attempt_row(database, task_id)
                if held is not None and held[0] == "running":
                    self._end_attempt(
                        database,
                        task_id,
                        held[1],
                        held[2],
                        "released_on_report",
                        "released_on_report",
                        f"worker reported {outcome} without submitting",
                    )
                    released.append(task_id)
            recorded.append(
                {"task_id": task_id, "worker_id": worker_id, "outcome": outcome}
            )
            if outcome in {"failed", "interrupted", "lost"}:
                # The worker never claimed it: offer it again at once.
                ingest_store.reoffer_task(database, task_id)
            if outcome == "capability_unavailable":
                ingest_store.block_run_on_capability(database, run_id)
        return recorded, released

    def _recover_and_plan(
        self, database: Any, run_id: str, force_matching: bool
    ) -> list[str]:
        """Release dead claims of the run, then plan matching for its pending revisions."""
        recovered = self._recover(database, run_id)
        self._plan_pending_matching(
            database, run_id, only_run=True, force=force_matching
        )
        return recovered

    def _settle_and_snapshot(self, run_id: str, peek: bool = False) -> dict[str, Any]:
        """Settle and auto-finalize, then take the compact snapshot of the result."""
        self._settle_pass(run_id)
        with self._database() as database:
            return self._snapshot(database, run_id, peek=peek)

    @_traced
    def ingest_continue(
        self,
        run_id: str,
        worker_outcomes: list[dict],
        wait_seconds: float = 0,
        full_review: bool = False,
    ) -> dict[str, Any]:
        """Tool: advance a run. A server run returns its digest; for a host run, record the
        host's worker outcomes, recover and plan, settle, optionally wait for a change, and
        return the new snapshot."""
        if self._is_server_run(run_id):
            return self.server_digest(run_id, wait_seconds)
        self._revive_converter(run_id)
        with self._database() as database:
            self._require_run(database, run_id)
            recorded, released = self._record_worker_outcomes(
                database, run_id, worker_outcomes
            )
            recovered = self._recover_and_plan(database, run_id, force_matching=False)
            total = ingest_store.worker_report_count(database, run_id)
        result = self._settle_and_snapshot(run_id)
        if wait_seconds > 0 and self._should_wait(result):
            self._await_change(run_id, wait_seconds)
            with self._database() as database:
                recovered += self._recover_and_plan(
                    database, run_id, force_matching=False
                )
            result = self._settle_and_snapshot(run_id)
        self._apply_review_delta(run_id, result, full_review)
        result["recorded_outcomes"] = recorded
        result["worker_outcome_count"] = total
        if released:
            result["released_task_ids"] = released
        if recovered:
            result["recovered_task_ids"] = recovered
        return result

    @_traced
    def record_run_event(
        self, run_id: str, event: str, payload: dict
    ) -> dict[str, Any]:
        """Tool: write a host-reported event to the run's debug trace (only when tracing is on)."""
        if not event or len(event) > 120 or not isinstance(payload, dict):
            raise ValidationError(
                "event must be a nonempty name of at most 120 characters and payload must be an object"
            )
        with self._database() as database:
            run = self._require_run(database, run_id)
        if run[1]:
            append_trace(
                self.settings.run_debug_trace(run_id),
                "host." + event,
                payload,
                run_id=run_id,
            )
        return {
            "run_id": run_id,
            "recorded": bool(run[1]),
            "debug_enabled": bool(run[1]),
        }

    @_traced
    def ready_tasks(
        self, run_ids: list[str] | None = None, limit: int | None = None, with_counts: bool = False
    ) -> list[dict[str, Any]]:
        """Ready tasks not offered recently, paper by paper (oldest revision first); marks the returned ones offered.
        `run_ids` restricts to those runs, `limit` caps (and marks) the first n."""
        with self._database() as database:
            now = _utcnow()
            rows = ingest_store.ready_tasks_not_offered_since(
                database, now - timedelta(seconds=self.offer_seconds)
            )
            if run_ids is not None:
                rows = [row for row in rows if row[0] in run_ids]
            rows, profiles = self.ap_filter_ready(database, rows)  # autopilot: holds, pause, caps
            if limit is not None:
                rows = rows[: max(limit, 0)]
            agents = {
                row[1]: profiles.get(row[1])
                or _worker_agent_for(self._stage_kind(row[3]), row[6], row[7])
                for row in rows
            }
            for row in rows:
                ingest_store.mark_offered(database, now, row[1], agents[row[1]])
            subs: dict[str, int] = {}
            lines: dict[str, int] = {}
            if with_counts and rows:  # the dispatcher's launch-time counters, in this same connection
                subs = ingest_store.submission_counts(database, [row[1] for row in rows])
                ids = [row[1] for row in rows]
                lines = dict(database.execute(  # task size for the worker stall limit
                    f"SELECT task_id, scope_end - scope_start + 1 FROM tasks WHERE task_id IN ({','.join('?' * len(ids))}) "
                    "AND scope_start IS NOT NULL AND scope_end IS NOT NULL", ids,
                ).fetchall())
        return [
            {
                **({"attempts0": row[6], "subs0": subs.get(row[1], 0), "task_lines": lines.get(row[1])}
                   if with_counts else {}),
                "run_id": row[0],
                "task_id": row[1],
                "revision_id": row[2],
                "stage": self._stage_kind(row[3]),
                "phase": row[4],
                "worker_agent": agents[row[1]],
                "worker_instruction": self._worker_instruction(
                    row[1], row[0], bool(row[5])
                ),
            }
            for row in rows
        ]

    def _ready_count(self, run_id: str) -> int:
        if self.ap_policy(run_id) is not None:
            return self.ap_ready_count(run_id)
        with self._database() as database:
            return ingest_store.count_ready_tasks(database, run_id)

    @staticmethod
    def _worker_instruction(
        task_id: str, run_id: str, isolation_waiver: bool = False
    ) -> str:
        instruction = (
            "You are a PaperClaw task agent. For run ID "
            f"{run_id}, pull assigned task ID {task_id} with get_task and execute "
            "that task. Do nothing else."
        )
        if isolation_waiver:
            instruction += " " + _ISOLATION_WAIVER_SENTENCE
        return instruction

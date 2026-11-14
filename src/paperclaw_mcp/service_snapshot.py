"""Run snapshots and the review views built from them."""
from __future__ import annotations

from datetime import timedelta
import hashlib
import json
import re
import time
from typing import Any


from . import ingest_store, matching
from .task_rules import (
    ValidationError,
    _worker_agent_for,
)
from .service_common import (
    _LEASE_ATTENTION_SECONDS,
    _MAX_WAIT_SECONDS,
    _REQUIRED_TOOLS,
    _TASK_STATES,
    _cookbook,
    _coordinator_section,
    _timestamp,
    _traced,
    _utcnow,
)


class SnapshotMixin:
    """IngestService part that builds a run's status snapshot, next action and review views."""

    def _snapshot(
        self,
        database: Any,
        run_id: str,
        verbose: bool = False,
        peek: bool = False,
    ) -> dict[str, Any]:
        # The compact reply lists only newly offered tasks and marks them
        # offered; the verbose reply lists every ready task and marks nothing.
        full = self._full_snapshot(
            database, run_id, offer=not verbose and not peek, peek=peek
        )
        return full if verbose else self._compact_snapshot(full)

    @staticmethod
    def _compact_snapshot(full: dict[str, Any]) -> dict[str, Any]:
        """Derive the default compact snapshot from the full one."""
        nxt = full["next"]
        compact_next: dict[str, Any] = {
            "action": nxt["action"],
            "next_call": nxt["next_call"],
            "terminal": nxt["terminal"],
            "instruction": nxt["instruction"],
        }
        if nxt["action"] in {"delegate_ready_tasks", "collect_ready_tasks"}:
            compact_next["dispatch_policy"] = nxt["dispatch_policy"]
        if nxt["terminal"]:
            compact_next["terminal_meaning"] = nxt["terminal_meaning"]
        else:
            compact_next["worker_outcomes_rule"] = nxt["worker_outcomes_rule"]
        return {
            "run_id": full["run_id"],
            "state": full["state"],
            "scan_complete": full["scan_complete"],
            "imports": full["imports"],
            "isolation_waiver": full["isolation_waiver"],
            "task_counts": full["task_counts"],
            "attention": full["attention"],
            "ready_tasks": [
                {
                    "task_id": item["task_id"],
                    "worker_agent": item["worker_agent"],
                    "worker_instruction": item["worker_instruction"],
                }
                for item in full["ready_tasks"]
                if not item["offered"]
            ],
            "blockers": full["blockers"],
            "review": full["review"],
            "next": compact_next,
        }

    def _revision_issues_comments(
        self, database: Any, revision_id: str
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        return self._revisions_issues_comments(database, [revision_id])[revision_id]

    def _revisions_issues_comments(
        self, database: Any, revision_ids: list[str]
    ) -> dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
        """Issues and comments of several revisions in two queries."""
        found: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = {
            revision_id: ([], []) for revision_id in revision_ids
        }
        if not revision_ids:
            return found
        for revision_id, task_id, value in ingest_store.issue_rows_of_revisions(
            database, revision_ids
        ):
            found[revision_id][0].extend(
                {"task_id": task_id, **issue} for issue in json.loads(value)
            )
        self._ensure_comments(database)
        for revision_id, task_id, kind, comment in ingest_store.comment_rows_of_revisions(
            database, revision_ids
        ):
            found[revision_id][1].append(
                {"task_id": task_id, "kind": kind, "comment": comment}
            )
        return found

    def _full_snapshot(
        self,
        database: Any,
        run_id: str,
        offer: bool = False,
        peek: bool = False,
    ) -> dict[str, Any]:
        """The complete status of a run: loads its rows, derives counts, ready tasks, blockers and
        state, persists the run state (and offers ready tasks when `offer`), and renders the dict
        including the next action. `peek` skips storing the derived run state."""
        run = self._require_run(database, run_id)
        waiver = bool(run[6])
        now = _utcnow()
        # Load: the only reads; derive and render below work on these values.
        rows = self._snapshot_task_rows(database, run_id)
        revisions = ingest_store.live_revisions_of_run(database, run_id)
        imports, failed_files = self._load_imports(database, run_id)
        review_inputs = self._load_review_inputs(database, revisions)
        worker_rows = ingest_store.worker_outcomes_of_run(database, run_id)
        superseded = self._superseded_view(database, run_id)
        # Derive: plain data only, no database handle.
        counts, ready, tasks, recoverable, attention_tasks = self._scan_tasks(
            rows, run_id, waiver, now
        )
        matching_pending = [
            revision_id
            for _, _, revision_id, status in revisions
            if status == "matching_pending"
        ]
        pending = imports["queued"] + imports["converting"]
        blockers = self._run_blockers(
            run, rows, recoverable, matching_pending, imports, failed_files
        )
        state = self._derive_state(
            run, rows, revisions, counts, ready, recoverable, pending,
            imports["failed"], blockers,
        )
        new_ready = [item for item in ready if not item["offered"]]
        # Persist: the only writes of a snapshot (run state; offers when asked).
        self._persist_snapshot(database, run_id, run, state, new_ready, now, offer, peek)
        # Render.
        action, next_call = self._next_action(
            run_id, run, state, new_ready, pending, counts, recoverable,
            matching_pending, peek,
        )
        review = self._snapshot_review(revisions, review_inputs, attention_tasks)
        instruction = _coordinator_section(
            "delegate_ready_tasks_waiver"
            if waiver and action == "delegate_ready_tasks"
            else action
        )
        return {
            "run_id": run_id,
            "state": state,
            "scan_complete": run[2],
            "imports": imports,
            "isolation_waiver": waiver,
            "open_tasks": self._open_tasks(tasks),
            "created_at": _timestamp(run[5]),
            "imported": [
                {"source_id": row[0], "ingest_id": row[1], "revision_id": row[2]}
                for row in revisions
            ],
            "ready_tasks": ready,
            "tasks": tasks,
            "task_counts": {**counts, "offered_unclaimed": len(ready) - len(new_ready)},
            "attention": attention_tasks,
            "worker_outcomes": [
                {"task_id": row[0], "worker_id": row[1], "outcome": row[2]}
                for row in worker_rows
            ],
            "blockers": blockers,
            "review": review,
            **({"superseded": superseded} if superseded else {}),
            "debug": {
                "enabled": run[1],
                "trace_path": str(self.settings.run_debug_trace(run_id))
                if run[1]
                else None,
                "host_events": "explicit record_run_event only",
            },
            "next": {
                "action": action,
                "next_call": next_call,
                "dispatch_policy": self._dispatch_policy(waiver),
                "terminal": state == "completed",
                "instruction": instruction,
                "terminal_meaning": _coordinator_section(
                    "terminal_completed"
                    if state == "completed"
                    and (
                        rows
                        or any(item[3] == "not_a_paper" for item in revisions)
                    )
                    else "terminal_empty"
                    if state == "completed"
                    else "terminal_incomplete"
                ),
                "worker_outcomes_rule": _coordinator_section(
                    "worker_outcomes_rule"
                ),
            },
            "cookbook": _cookbook(waiver),
        }

    @staticmethod
    def _snapshot_task_rows(database: Any, run_id: str) -> list[tuple[Any, ...]]:
        """Task rows of the run's live revisions; the last column is the ready rule."""
        return ingest_store.snapshot_task_rows(database, run_id)

    def _scan_tasks(
        self, rows: list[tuple[Any, ...]], run_id: str, waiver: bool, now: Any
    ) -> tuple[dict[str, int], list[dict[str, Any]], list[dict[str, Any]], list[str], list[dict[str, Any]]]:
        """(state counts, ready tasks, task list, recoverable task ids, attention entries)."""
        counts = dict.fromkeys(_TASK_STATES, 0)
        ready: list[dict[str, Any]] = []
        tasks: list[dict[str, Any]] = []
        recoverable: list[str] = []
        attention_tasks: list[dict[str, Any]] = []
        offer_cutoff = now - timedelta(seconds=self.offer_seconds)
        for (
            task_id,
            revision_id,
            stage,
            state,
            attempts,
            maximum,
            expires,
            claimed,
            phase,
            scope_start,
            scope_end,
            warning_count,
            offered_at,
            is_ready,
        ) in rows:
            counts[state] = counts.get(state, 0) + 1
            kind = self._stage_kind(stage)
            task = {
                "task_id": task_id,
                "revision_id": revision_id,
                "stage": kind,
                "phase": phase,
                "state": state,
                "attempts": attempts,
                "max_attempts": maximum,
                "warning_count": warning_count,
                "lease_expires_at": _timestamp(expires),
            }
            if scope_start is not None:
                task["scope"] = {
                    "start_line": scope_start,
                    "end_line": scope_end,
                }
            tasks.append(task)
            if state in {"retry_required", "aborted", "blocked"} or (
                state == "running"
                and expires is not None
                and (expires - now).total_seconds() < _LEASE_ATTENTION_SECONDS
            ):
                attention_tasks.append(
                    {
                        "task_id": task_id,
                        "stage": kind,
                        "state": state,
                        "attempts": attempts,
                    }
                )
            if is_ready:
                ready.append(
                    {
                        "task_id": task_id,
                        "revision_id": revision_id,
                        "stage": kind,
                        "phase": phase,
                        "offered": offered_at is not None
                        and offered_at > offer_cutoff,
                        "worker_agent": _worker_agent_for(kind, attempts, maximum),
                        "worker_instruction": self._worker_instruction(
                            task_id, run_id, waiver
                        ),
                    }
                )
            if state == "running" and (
                not claimed or expires is None or expires <= now
            ):
                recoverable.append(task_id)
        return counts, ready, tasks, recoverable, attention_tasks

    @staticmethod
    def _load_imports(
        database: Any, run_id: str
    ) -> tuple[dict[str, int], list[tuple[str, str]]]:
        """(import counts by state, failed (source_name, error) rows)."""
        imports = dict.fromkeys(("queued", "converting", "imported", "failed"), 0)
        for import_state, import_count in ingest_store.import_state_counts(database, run_id):
            if import_state in imports:
                imports[import_state] = import_count
        failed_files = (
            ingest_store.failed_import_files(database, run_id)
            if imports["failed"]
            else []
        )
        return imports, failed_files

    def _load_review_inputs(
        self, database: Any, revisions: list[tuple[Any, ...]]
    ) -> dict[str, dict[str, Any]]:
        """Per revision: the not_a_paper reason, or its issues, comments and match review."""
        live = [rid for _, _, rid, status in revisions if status != "not_a_paper"]
        issues_comments = self._revisions_issues_comments(database, live)
        loaded: dict[str, dict[str, Any]] = {}
        for _, _, revision_id, status in revisions:
            if status == "not_a_paper":
                loaded[revision_id] = {
                    "reason": self._not_a_paper_reason(database, revision_id)
                }
                continue
            issues, comments = issues_comments[revision_id]
            loaded[revision_id] = {
                "issues": issues,
                "comments": comments,
                "matches": self._match_review(database, revision_id),
            }
        return loaded

    @staticmethod
    def _run_blockers(
        run: tuple[Any, ...],
        rows: list[tuple[Any, ...]],
        recoverable: list[str],
        matching_pending: list[str],
        imports: dict[str, int],
        failed_files: list[tuple[str, str]],
    ) -> list[dict[str, Any]]:
        """The conditions that stop a run from progressing on its own: incomplete scan, recorded run
        block, expired claims, matching deferred by a locked corpus, tasks out of attempts, failed imports."""
        blockers: list[dict[str, Any]] = []
        if not run[2]:
            blockers.append({"code": "scan_incomplete", "error_type": run[4]})
        if run[3]:
            blockers.append({"code": run[3]})
        if recoverable:
            blockers.append(
                {"code": "expired_or_unleased_tasks", "task_ids": recoverable}
            )
        if matching_pending:
            blockers.append(
                {
                    "code": "matching_pending",
                    "revision_ids": matching_pending,
                    "detail": "The corpus could not be opened read-only; call ingest_resume to retry matching.",
                }
            )
        successful = {"accepted", "accepted_with_warnings"}
        exhausted = [
            row[0]
            for row in rows
            if row[3] == "aborted"
            or (row[3] not in successful and row[4] >= row[5])
        ]
        if exhausted:
            blockers.append({"code": "attempts_exhausted", "task_ids": exhausted})
        if imports["failed"]:
            blockers.append(
                {
                    "code": "import_failed",
                    "files": [
                        {"source_name": name, "error": error}
                        for name, error in failed_files
                    ],
                }
            )
        return blockers

    @staticmethod
    def _derive_state(
        run: tuple[Any, ...],
        rows: list[tuple[Any, ...]],
        revisions: list[tuple[Any, ...]],
        counts: dict[str, int],
        ready: list[dict[str, Any]],
        recoverable: list[str],
        pending: int,
        failed_imports: int,
        blockers: list[dict[str, Any]],
    ) -> str:
        """The run state; adds the catch-all blocker when nothing else explains 'blocked'."""
        # not_a_paper revisions are excluded from the run; listed under review.
        fully_accepted = all(
            status in {"ready_to_finalize", "ready_to_finalize_with_warnings", "maintenance"}
            for _, _, _, status in revisions
            if status != "not_a_paper"
        )
        accepted_count = counts["accepted"] + counts["accepted_with_warnings"]
        if not run[2] and not pending and not failed_imports:
            state = "blocked"
        elif (
            accepted_count == len(rows)
            and fully_accepted
            and not pending
            and not failed_imports
        ):
            state = "completed"
        elif run[3]:
            state = "blocked"
        elif ready:
            state = "runnable"
        elif recoverable:
            state = "blocked"
        elif counts["running"] or pending:
            state = "waiting"
        else:
            state = "blocked"
            if not blockers:
                blockers.append({"code": "unsatisfied_dependencies_or_missing_stages"})
        return state

    @staticmethod
    def _persist_snapshot(
        database: Any,
        run_id: str,
        run: tuple[Any, ...],
        state: str,
        new_ready: list[dict[str, Any]],
        now: Any,
        offer: bool,
        peek: bool,
    ) -> None:
        """Write the derived run state (not when peeking) and mark new ready tasks offered (only when offering)."""
        if offer:
            for item in new_ready:
                ingest_store.mark_offered(database, now, item["task_id"], item.get("worker_agent"))
        if state != run[0] and not peek:
            ingest_store.set_run_state(database, run_id, state)

    @staticmethod
    def _dispatch_policy(waiver: bool) -> dict[str, Any]:
        return {
            "worker_agent": "Use each ready_tasks entry's worker_agent.",
            "one_task_per_worker": True,
            "worker_input": _coordinator_section("worker_input"),
            "max_parallel_workers": 32,
            "required_tools": _REQUIRED_TOOLS,
            "task_only_tool_surface_required": not waiver,
            "coordinator_must_not_call_task_tools": True,
            "isolation_waiver": waiver,
            "capability_preflight": _coordinator_section(
                "capability_preflight_waiver" if waiver else "capability_preflight"
            ),
        }

    @staticmethod
    def _next_action(
        run_id: str,
        run: tuple[Any, ...],
        state: str,
        new_ready: list[dict[str, Any]],
        pending: int,
        counts: dict[str, int],
        recoverable: list[str],
        matching_pending: list[str],
        peek: bool,
    ) -> tuple[str, dict[str, Any] | None]:
        """(action, next_call) for the coordinator."""
        next_call: dict[str, Any] | None = {
            "tool": "ingest_continue",
            "arguments": {"run_id": run_id, "worker_outcomes": []},
        }
        action = "delegate_ready_tasks"
        if not (state == "runnable" and new_ready):
            action = "wait_for_workers"
        elif peek:
            # Status never hands out tasks: point at the call that does.
            action = "collect_ready_tasks"
        if (
            state in {"waiting", "runnable"}
            and not new_ready
            and pending
            and not counts["running"]
        ):
            action = "wait_for_import"
            next_call = {
                "tool": "ingest_continue",
                "arguments": {
                    "run_id": run_id,
                    "worker_outcomes": [],
                    "wait_seconds": _MAX_WAIT_SECONDS,
                },
            }
        if state == "completed":
            action, next_call = "report_completed", None
        elif state == "blocked":
            if run[3] == "worker_capability_unavailable":
                action = "repair_worker_capability"
            elif not run[2] or recoverable or matching_pending:
                action = "resume_run"
            else:
                action = "operator_intervention"
            next_call = (
                {"tool": "ingest_resume", "arguments": {"run_id": run_id}}
                if action != "operator_intervention"
                else None
            )
        return action, next_call

    @staticmethod
    def _snapshot_review(
        revisions: list[tuple[Any, ...]],
        loaded: dict[str, dict[str, Any]],
        attention_tasks: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Revisions that need a look; not_a_paper ones also join the attention list."""
        review: list[dict[str, Any]] = []
        for source_id, _, revision_id, status in revisions:
            if status == "not_a_paper":
                reason = loaded[revision_id]["reason"]
                review.append(
                    {
                        "revision_id": revision_id,
                        "source_id": source_id,
                        "status": status,
                        "reason": reason,
                        "issues": [],
                    }
                )
                attention_tasks.append(
                    {
                        "revision_id": revision_id,
                        "state": "not_a_paper",
                        "reason": reason,
                    }
                )
                continue
            issues = loaded[revision_id]["issues"]
            comments = loaded[revision_id]["comments"]
            matches = loaded[revision_id]["matches"]
            attention = matches is not None and (
                matches["probable"]
                or (matches["self"] or {}).get("decision") == "match"
                or any(
                    not key.startswith("auto_") for key in matches["counts"]
                )
            )
            if issues or attention or comments:
                review.append(
                    {
                        "revision_id": revision_id,
                        "source_id": source_id,
                        "status": status,
                        "issues": issues,
                        **({"comments": comments} if comments else {}),
                        **({"matches": matches} if matches is not None else {}),
                    }
                )
        return review

    @staticmethod
    def _open_tasks(tasks: list[dict[str, Any]]) -> list[dict[str, Any]]:
        open_tasks = []
        for task in tasks:
            if task["state"] in {"accepted", "accepted_with_warnings"}:
                continue
            row = dict(task)
            if row["lease_expires_at"] is None:
                del row["lease_expires_at"]
            if not row["warning_count"]:
                del row["warning_count"]
            open_tasks.append(row)
        return open_tasks

    @staticmethod
    def _should_wait(snapshot: dict[str, Any]) -> bool:
        return (
            not snapshot["next"]["terminal"]
            and snapshot["next"]["action"] in {"wait_for_import", "wait_for_workers"}
        )

    def _wait_signature(self, run_id: str) -> tuple[Any, ...]:
        with self._database() as database:
            ready = frozenset(
                row[0]
                for row in ingest_store.unoffered_ready_tasks(
                    database, run_id, _utcnow() - timedelta(seconds=self.offer_seconds)
                )
            )
            imports = tuple(ingest_store.import_state_counts_sorted(database, run_id))
            tasks = tuple(ingest_store.task_state_counts_sorted(database, run_id))
        return ready, imports, tasks

    def _await_change(self, run_id: str, wait_seconds: float) -> None:
        """Block until a task is ready, an import or task changes state, or timeout.

        Task submissions happen in another process, so the database is polled;
        the converter thread sets an event to cut the poll interval short.
        """
        deadline = time.monotonic() + min(float(wait_seconds), _MAX_WAIT_SECONDS)
        self._import_changed.clear()
        initial = self._wait_signature(run_id)
        # Offered-but-unclaimed tasks are not in the ready set: only tasks the
        # coordinator has not yet been shown end the wait.
        if initial[0]:
            return
        while (remaining := deadline - time.monotonic()) > 0:
            self._import_changed.wait(min(1.0, remaining))
            self._import_changed.clear()
            current = self._wait_signature(run_id)
            if current != initial:
                return
            if any(state in {"queued", "converting"} for state, _ in current[1]):
                self._revive_converter(run_id)

    # ---- compact review for ingest_continue / ingest_resume ---------------
    @staticmethod
    def _collapse_units(units: list[Any]) -> Any:
        """['L1','L2','L3','L7'] -> 'L1-L3, L7'; non-L units are kept as is."""
        out: list[str] = []
        run: list[int] = []

        def flush() -> None:
            if run:
                out.append(
                    f"L{run[0]}" if len(run) == 1 else f"L{run[0]}-L{run[-1]}"
                )
                run.clear()

        for unit in units:
            if isinstance(unit, str) and re.fullmatch(r"L\d+", unit):
                number = int(unit[1:])
                if run and number != run[-1] + 1:
                    flush()
                run.append(number)
            else:
                flush()
                out.append(str(unit))
        flush()
        return ", ".join(out)

    @classmethod
    def _compact_value(cls, value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: (
                    cls._collapse_units(item)
                    if key == "units" and isinstance(item, list)
                    else cls._compact_value(item)
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [cls._compact_value(item) for item in value]
        return value

    @classmethod
    def _compact_review_item(cls, item: dict[str, Any]) -> dict[str, Any]:
        item = cls._compact_value(item)
        matches = item.get("matches")
        if isinstance(matches, dict):
            matches = dict(matches)
            if (matches.get("self") or {}).get("decision", "none") == "none":
                matches.pop("self", None)
            matches["counts"] = {
                key: count for key, count in (matches.get("counts") or {}).items() if count
            }
            item["matches"] = matches
        return item

    # ---- overview / detail review -----------------------------------------
    @staticmethod
    def _merge_units(units: list[Any]) -> Any:
        """Union of unit lists, deduped; L units sorted numerically, then collapsed."""
        seen: list[Any] = []
        for unit in units:
            if unit not in seen:
                seen.append(unit)
        lines = sorted(
            (u for u in seen if isinstance(u, str) and re.fullmatch(r"L\d+", u)),
            key=lambda u: int(u[1:]),
        )
        others = [u for u in seen if u not in lines]
        return SnapshotMixin._collapse_units(lines + others)

    @classmethod
    def _group_issues(
        cls, issues: list[dict[str, Any]], task_id: str | None = None, code: str | None = None
    ) -> list[dict[str, Any]]:
        groups: dict[tuple[Any, Any], dict[str, Any]] = {}
        for issue in issues:
            if (task_id and issue.get("task_id") != task_id) or (
                code and issue.get("code") != code
            ):
                continue
            key = (issue.get("task_id"), issue.get("code"))
            group = groups.setdefault(
                key,
                {"task_id": key[0], "code": key[1], "n": 0, "resolutions": {}, "_units": []},
            )
            group["n"] += 1
            if issue.get("stage"):
                group.setdefault("stage", issue["stage"])
            resolution = issue.get("resolution", "unknown")
            group["resolutions"][resolution] = group["resolutions"].get(resolution, 0) + 1
            group["_units"].extend(issue.get("units") or [])
        out = []
        for group in groups.values():
            units = group.pop("_units")
            if units:
                group["units"] = cls._merge_units(units)
            out.append(group)
        return out

    def _review_title(self, revision_id: str) -> str | None:
        try:
            structure = self._with_own_identifiers(
                revision_id,
                json.loads(self.store.read_text(revision_id, "structure.records.json")),
            )
            own = matching.metadata_record(structure, target_id="self")
            title = " ".join(str((own or {}).get("title") or "").split())
        except Exception:
            return None
        return title[:60] or None

    def _overview_rows(self, review: list[dict[str, Any]]) -> dict[str, Any]:
        cols = ["revision_id", "status", "title", "issues", "probable", "self_match", "needs_review"]
        rows = []
        for item in review:
            counts: dict[str, int] = {}
            for issue in item.get("issues") or []:
                resolution = issue.get("resolution", "unknown")
                counts[resolution] = counts.get(resolution, 0) + 1
            matches = item.get("matches") or {}
            own = matches.get("self") or {}
            reason = item.get("reason")
            for comment in item.get("comments") or []:
                if comment.get("kind") == "needs_review":
                    reason = str(comment.get("comment", "")).removeprefix("needs_review: ")
            rows.append(
                [
                    item["revision_id"],
                    item["status"],
                    self._review_title(item["revision_id"]),
                    counts,
                    len(matches.get("probable") or []),
                    own.get("target_id") if own.get("decision") == "match" else None,
                    reason,
                ]
            )
        return {"cols": cols, "rows": rows}

    @_traced
    def review_detail(
        self, revision_id: str, task_id: str | None = None, code: str | None = None,
        view: str | None = None,
    ) -> dict[str, Any]:
        """Read-only detail of one revision: grouped issues, comments, matches.
        view="identity": the human queue of an identity review run (revision_id or run_id)."""
        with self._database() as database:
            if view == "identity":
                row = ingest_store.maintenance_revision_row(database, revision_id)
                if row is None:
                    raise ValidationError("unknown identity review run or revision")
                return self._identity_view(database, row[0])
            row = ingest_store.revision_status_row(database, revision_id)
            if row is None:
                raise ValidationError(self._archived_note(database, revision_id) or "unknown revision_id")  # type: ignore[attr-defined]
            issues, comments = self._revision_issues_comments(database, revision_id)
            matches = self._match_review(database, revision_id)
        return self._detail(revision_id, row[0], issues, comments, matches, task_id, code)

    def _detail(
        self,
        revision_id: str,
        status: str,
        issues: list[dict[str, Any]],
        comments: list[dict[str, Any]],
        matches: dict[str, Any] | None,
        task_id: str | None = None,
        code: str | None = None,
    ) -> dict[str, Any]:
        item: dict[str, Any] = {
            "revision_id": revision_id,
            "status": status,
            "title": self._review_title(revision_id),
            "issues": self._group_issues(issues, task_id, code),
            "comments": comments,
        }
        if matches is not None:
            item["matches"] = matches
        return self._compact_review_item(item)

    def _apply_review_delta(
        self, run_id: str, result: dict[str, Any], full_review: bool, reset: bool = False
    ) -> None:
        """Replace result['review'] by the revisions changed since the previous
        continue/resume response (all with full_review or after a resume)."""
        review = result.get("review") or []
        with self._database() as database:
            ingest_store.ensure_review_fingerprints_table(database)
            previous = ingest_store.review_fingerprints(database, run_id)
            current = {
                item["revision_id"]: hashlib.sha1(
                    json.dumps(item, sort_keys=True, default=str).encode()
                ).hexdigest()
                for item in review
            }
            ingest_store.delete_review_fingerprints(database, run_id)
            if current:
                ingest_store.insert_review_fingerprints(
                    database,
                    [[run_id, revision_id, digest] for revision_id, digest in current.items()],
                )
        everything = full_review or reset
        changed = [
            item
            for item in review
            if everything or previous.get(item["revision_id"]) != current[item["revision_id"]]
        ]
        result["review"] = self._review_view(changed, full_review)
        result["review_unchanged"] = len(review) - len(changed)

    def _review_view(self, items: list[dict[str, Any]], detailed: bool) -> Any:
        if not items:
            return []
        if detailed:
            return [
                self._detail(
                    item["revision_id"], item["status"], item.get("issues") or [],
                    item.get("comments") or [], item.get("matches"),
                )
                | ({"reason": item["reason"]} if item.get("reason") else {})
                for item in items
            ]
        return self._overview_rows(items)

    def shape_reply(self, result: dict[str, Any], fresh: bool = False) -> dict[str, Any]:
        """Trim a coordinator reply: drop empty/zero fields, collapse repeated
        instructions. `fresh` (ingest/resume) always carries the full instruction."""
        if result.get("mode") == "server":
            return result
        if "unfinished_runs" in result:
            return {
                **result,
                "unfinished_runs": [self.shape_reply(r, True) for r in result["unfinished_runs"]],
            }
        out = {k: v for k, v in result.items() if k not in {"cookbook"} or v}
        for key in ("attention", "blockers", "ready_tasks", "review", "recovered_task_ids", "released_task_ids"):
            if key in out and not out[key]:
                del out[key]
        if not out.get("isolation_waiver"):
            out.pop("isolation_waiver", None)
        if not out.get("review_unchanged"):
            out.pop("review_unchanged", None)
        if "task_counts" in out:
            out["task_counts"] = {k: v for k, v in out["task_counts"].items() if v}
        imports = out.get("imports")
        if isinstance(imports, dict):
            if out.get("scan_complete") and not (
                imports.get("queued") or imports.get("converting") or imports.get("failed")
            ):
                del out["imports"]
            else:
                out["imports"] = {k: v for k, v in imports.items() if v}
        if "recorded_outcomes" in out:
            out["recorded_count"] = len(out.pop("recorded_outcomes"))
        nxt = out.get("next")
        run_id = out.get("run_id")
        if isinstance(nxt, dict) and run_id and "action" in nxt:
            with self._database() as database:
                ingest_store.ensure_last_action_table(database)
                row = ingest_store.last_action_row(database, run_id)
                ingest_store.set_last_action(database, run_id, nxt["action"])
            if not fresh and row and row[0] == nxt["action"]:
                short = {"action": nxt["action"], "next_call": nxt.get("next_call")}
                if nxt.get("terminal"):
                    short["terminal"] = True
                out["next"] = short
        return out

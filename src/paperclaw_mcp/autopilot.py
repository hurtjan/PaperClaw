"""Autopilot runs (phase 1): a server-dispatched run continues on its own, holds
one revision or pauses the whole run on unexpected events, writes escalation
events (events.jsonl) and a status file (status.json) for an outside waiter,
and is steered through run_status / run_holds / run_resolve.

Files, per run, in <root>/data/runs/<run_id>/: events.jsonl (append only),
status.json (rewritten atomically every dispatcher tick), report.md (done).
Mixed into IngestService; every method touching the workflow DB either opens its
own `_database()` or takes the caller's open `database` (the lock is not re-entrant).
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from . import ingest_store
from .database import lock_stats_line
from .task_rules import _READY_PREDICATE, ValidationError, _worker_agent_for

DEFAULT_POLICY: dict[str, Any] = {
    "max_workers": 30,  # integer >= 1, no upper cap; set_policy changes it live (next tick)
    "hold_after_content": 2,  # content failures of one task before its revision holds
    "hold_after_infra": 3,  # infra failures of one task before its revision holds
    "systemic_same_error": 3,  # same error code in this many tasks ...
    "systemic_window_minutes": 10,  # ... within this window: pause the run
    "systemic_fail_ratio": 0.3,  # fail ratio over the last `systemic_window_attempts` attempts
    "systemic_window_attempts": 10,
    "stuck_minutes": 30.0,
    "wake_hold_count": 3,  # coalesced holds wake the waiter at this many ...
    "wake_hold_minutes": 15.0,  # ... or this long after the first
    # auto-finalize holds revisions with probable forward links (needs_review: probable_match); only
    # legacy_rerun runs turn this off (they finalize and list the links as a note)
    "hold_probable_links": True,
}
# auto_finalize is NOT a policy input: only run_authorize_finalize (asks permission) sets it.
POLICY_KEYS = set(DEFAULT_POLICY) | {"auto_finalize"}

# ---- failure classes --------------------------------------------------------
# How each failure is recorded today (task_submissions.outcome / diagnostics code):
#   worker declined (submit decline=cannot_complete) ... declined_cannot_complete   -> content
#   validation reject (markup/anchoring/...)          ... retry_required, <rule code> -> content
#   malformed submit (bad JSON, content+decline)      ... ValidationError, no attempt used (not recorded)
#   max-turns without submit (stream result error_max_turns) ... released_on_report / worker_no_submit -> content
#   crash or nonzero exit                             ... released_on_report / worker_crashed -> infra
#   stall kill (watchdog)                             ... released_on_report / worker_stalled -> infra
#   never claimed                                     ... worker_never_claimed            -> infra
#   lease expiry                                      ... released_on_report / lease_expired -> infra
#   API / rate-limit error (exit text or task_failed reason) ... api_error               -> infra
INFRA_CODES = {"worker_crashed", "worker_stalled", "worker_never_claimed", "lease_expired", "api_error"}
# Structured error forms only (claude CLI stream-json / API bodies); never bare words like
# "authentication" or "429" that a paper's text may contain.
_API_RE = re.compile(
    r'(?:^|["\s])API Error\b'
    r'|"type"\s*:\s*"(?:rate_limit_error|overloaded_error|api_error|authentication_error|billing_error)"'
    r'|\b(?:rate_limit_error|overloaded_error)\b'
    r'|"error"\s*:\s*"(?:rate_limit|authentication_failed|billing_error|server_error)"'
    r'|"api_error_status"\s*:\s*\d+'
    r'|"result"\s*:\s*"Credit balance is too low'
)
_FAILURE_OUTCOMES = ("retry_required", "released_on_report", "aborted", "worker_never_claimed")
_ACCEPTED = ("accepted", "accepted_with_warnings")
_READY_STATUSES = ("ready_to_finalize", "ready_to_finalize_with_warnings")
STRONG = "paperclaw-worker-strong"
HOLD_OPTIONS = ["retry", "retry_strong", "skip_revision", "review_detail"]
_KIND_OPTIONS = {
    "awaiting_finalize": ["run_authorize_finalize", "finalize_revision", "skip_revision", "review_detail"],
    "needs_review": ["skip_revision", "finalize_revision", "review_detail"],
    "auto_finalize_failed": ["retry", "skip_revision", "review_detail"],
    "attempts_exhausted": ["retry", "retry_strong", "skip_revision", "review_detail"],
    "manual_hold": ["release_revision", "skip_revision"],
}


def options_for(scope: str, kind: str) -> list[str]:
    """The resolve actions offered to the caller for a hold: run-level options, or per-kind ones."""
    if scope != "revision":
        return RUN_OPTIONS
    return _KIND_OPTIONS.get(kind, HOLD_OPTIONS)

RUN_OPTIONS = ["resume_run", "set_policy", "stop_run"]
ACTIONS = {"retry", "retry_strong", "skip_revision", "resume_run", "pause_run", "stop_run", "set_policy"}
_COLS = (
    "escalation_id, run_id, scope, revision_id, task_id, stage, kind, summary, details, wake, "
    "fired_at, created_at, resolved_at, resolution, note"
)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _iso(value: datetime | None) -> str | None:
    return value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None


def _bad(message: str) -> Exception:
    return ValidationError(message)


def classify(outcome: str, diagnostics: Any) -> tuple[str, str]:
    """(class, code) of one failed attempt: class is "infra" or "content"."""
    items = json.loads(diagnostics) if isinstance(diagnostics, str) else (diagnostics or [])
    first = items[0] if items and isinstance(items[0], dict) else {}
    code = str(first.get("code") or outcome)
    reason = str(first.get("reason") or "")
    if outcome == "worker_never_claimed":
        return "infra", "worker_never_claimed"
    if code == "killed_by_session":  # the coordinator's own kill: neither infra nor content evidence
        return "session", code
    if code in INFRA_CODES:
        return "infra", code
    if code == "released_on_report":  # legacy code: decided by the recorded reason
        if re.search(r"worker (failed|interrupted|lost)", reason):
            return "infra", "worker_crashed"
        return "content", "worker_no_submit"
    if code == "task_failed" and _API_RE.search(reason):
        return "infra", "api_error"
    return "content", code


def normalize_policy(raw: dict[str, Any] | None, allow_auto_finalize: bool = False) -> dict[str, Any]:
    """Defaults merged with a user policy; unknown keys and auto_finalize are rejected."""
    raw = dict(raw or {})
    if "auto_finalize" in raw and not allow_auto_finalize:
        raise _bad(
            "auto_finalize cannot be set in a policy: call run_authorize_finalize(run_id) "
            "(asks permission, backs up the corpus first)"
        )
    unknown = set(raw) - POLICY_KEYS
    if unknown:
        raise _bad(f"unknown autopilot policy keys: {sorted(unknown)}")
    policy = {**DEFAULT_POLICY, "auto_finalize": False, **raw}
    for key, default in DEFAULT_POLICY.items():
        value = policy[key]
        if isinstance(default, bool):
            if not isinstance(value, bool):
                raise _bad(f"autopilot policy {key} must be true or false")
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            raise _bad(f"autopilot policy {key} must be a positive number")
        if key == "max_workers" and (not isinstance(value, int) or value < 1):
            raise _bad("autopilot policy max_workers must be an integer >= 1")
        policy[key] = float(value) if isinstance(default, float) else int(value)
    policy["auto_finalize"] = bool(policy["auto_finalize"])
    return policy


class AutopilotMixin:
    """Autopilot behaviour of IngestService: policy, hold rules, status/report files, resolve tools."""

    # ---- state ----------------------------------------------------------------
    def _ap_init(self) -> None:
        self._ap_cache: dict[str, dict[str, Any] | None] = {}
        self._ap_lock = threading.RLock()
        self._ap_seq: dict[str, int] = {}
        self._ap_awaiting_sent: dict[str, int] = {}

    def ap_policy(self, run_id: str, database: Any = None) -> dict[str, Any] | None:
        """The run's policy, or None for a non-autopilot run (cached)."""
        if run_id in self._ap_cache:
            return self._ap_cache[run_id]
        if database is None:
            with self._database() as db:  # type: ignore[attr-defined]
                return self.ap_policy(run_id, db)
        row = database.execute("SELECT policy FROM run_policy WHERE run_id = ?", [run_id]).fetchone()
        policy = json.loads(row[0]) if row and isinstance(row[0], str) else (row[0] if row else None)
        self._ap_cache[run_id] = policy
        return policy

    def ap_store_policy(self, database: Any, run_id: str, policy: dict[str, Any]) -> None:
        """Insert or replace the run's policy row in the open database and refresh the cache."""
        database.execute(
            "INSERT INTO run_policy(run_id, policy) VALUES (?, CAST(? AS JSON)) "
            "ON CONFLICT (run_id) DO UPDATE SET policy = excluded.policy",
            [run_id, json.dumps(policy)],
        )
        self._ap_cache[run_id] = policy

    def ap_reply(self, reply: dict[str, Any], run_id: str) -> dict[str, Any]:
        """Autopilot start reply: a zero-token background waiter instead of polling."""
        command = (
            f"{__import__('sys').executable} -m paperclaw_mcp.runwait --root {self.settings.root.resolve()} "  # type: ignore[attr-defined]
            f"--run {run_id} --since 0"
        )
        reply["autopilot"] = True
        reply["next"] = {
            "action": "wait",
            "terminal": False,
            "waiter_command": command,
            "instruction": (
                "Autopilot run: the server dispatches and continues on its own. Start next.waiter_command "
                "with Bash run_in_background and do not poll ingest_continue. When it exits read its "
                "report, answer with run_holds(run_id) / run_resolve(escalation_id, action), then restart "
                "the waiter with the printed cursor. Use run_status(run_id) for a check-in. Corpus "
                "auto-finalize is off until the user approves run_authorize_finalize(run_id)."
            ),
        }
        return reply

    # ---- files ----------------------------------------------------------------
    def _ap_dir(self, run_id: str) -> Path:
        path = self.settings.data / "runs" / run_id  # type: ignore[attr-defined]
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _ap_next_seq(self, run_id: str) -> int:
        if run_id not in self._ap_seq:
            last = 0
            path = self._ap_dir(run_id) / "events.jsonl"
            if path.exists():
                for line in path.read_text(encoding="utf-8").splitlines():
                    try:
                        last = max(last, int(json.loads(line).get("seq", 0)))
                    except (ValueError, TypeError):
                        continue
            self._ap_seq[run_id] = last
        self._ap_seq[run_id] += 1
        return self._ap_seq[run_id]

    def _ap_emit(
        self, run_id: str, kind: str, scope: str, summary: str, esc: dict[str, Any] | None = None,
        options: list[str] | None = None, wake: str = "now", report: str | None = None,
    ) -> int:
        with self._ap_lock:
            record: dict[str, Any] = {
                "seq": self._ap_next_seq(run_id), "at": _iso(_now()), "run_id": run_id, "kind": kind,
                "scope": scope, "escalation_id": (esc or {}).get("escalation_id"),
                "revision_id": (esc or {}).get("revision_id"), "publication_id": None,
                "task_id": (esc or {}).get("task_id"), "stage": (esc or {}).get("stage"),
                "summary": " ".join(summary.split())[:300], "options": options or [], "wake": wake,
            }
            if report is not None:
                record["report"] = report[:2500]
            with (self._ap_dir(run_id) / "events.jsonl").open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
                handle.flush()
            return record["seq"]

    # ---- escalation rows --------------------------------------------------------
    def _ap_rows(self, database: Any, run_id: str) -> list[dict[str, Any]]:
        names = [c.strip() for c in _COLS.split(",")]
        return [
            dict(zip(names, row))
            for row in database.execute(
                f"SELECT {_COLS} FROM run_escalations WHERE run_id = ? ORDER BY created_at, escalation_id", [run_id]
            ).fetchall()
        ]

    @staticmethod
    def _ap_held(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        """Held revisions: unresolved holds, and holds resolved with skip_revision."""
        held: dict[str, dict[str, Any]] = {}
        for row in rows:
            if row["scope"] == "revision" and (row["resolved_at"] is None or row["resolution"] == "skip_revision"):
                held.setdefault(row["revision_id"], row)
        return held

    @staticmethod
    def _ap_pause_row(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
        for row in rows:
            if row["scope"] == "run" and row["kind"] != "done" and row["resolved_at"] is None:
                return row
        return None

    def _ap_escalate(
        self, run_id: str, scope: str, kind: str, summary: str, revision_id: str | None = None,
        task_id: str | None = None, stage: str | None = None, details: dict[str, Any] | None = None,
        wake: str = "now", options: list[str] | None = None,
    ) -> dict[str, Any]:
        row = {
            "escalation_id": self._identifier("esc"),  # type: ignore[attr-defined]
            "revision_id": revision_id, "task_id": task_id, "stage": stage,
        }
        with self._ap_lock:
            with self._database() as database:  # type: ignore[attr-defined]
                database.execute(
                    """INSERT INTO run_escalations(escalation_id, run_id, scope, revision_id, task_id, stage,
                           kind, summary, details, wake, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON), ?, ?)""",
                    [row["escalation_id"], run_id, scope, revision_id, task_id, stage, kind,
                     summary[:300], json.dumps(details or {}, default=str), wake, _now()],
                )
            seq = self._ap_emit(
                run_id, "hold" if scope == "revision" else "pause", scope, summary, row,
                options or options_for(scope, kind), wake,
            )
            with self._database() as database:  # type: ignore[attr-defined]
                database.execute(
                    "UPDATE run_escalations SET details = CAST(? AS JSON) WHERE escalation_id = ?",
                    [json.dumps({**(details or {}), "seq": seq}, default=str), row["escalation_id"]],
                )
        return row

    # ---- queries ----------------------------------------------------------------
    def _ap_classified(self, database: Any, run_id: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """(failures, corrections). A retry_required reject is a CORRECTION (not a failure) when the same
        claim goes on: a later submission of the task follows without a claim end, or the task still runs
        (a claim end records released_on_report/aborted/declined_*, which stays the one counted failure).
        Submissions carry no claim token; the claim chain is the task's submission sequence."""
        # Rule: a reject followed by ANY later row of the task (incl. an infra claim end such as
        # lease_expired) is a correction; the claim end is the one counted failure. So "content reject ->
        # infra end" counts once, as infra, and hold_after_content may fire later; the last attempt writes
        # 'aborted' (counted), so attempts/max_attempts still bound it.
        rows = database.execute(
            """SELECT s.task_id, t.revision_id, t.stage, s.created_at, s.outcome, s.diagnostics, t.state
               FROM task_submissions s JOIN tasks t ON t.task_id = s.task_id
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? ORDER BY s.created_at, s.attempt""",
            [run_id],
        ).fetchall()
        last: dict[str, int] = {}
        for i, r in enumerate(rows):
            last[r[0]] = i
        fails: list[dict[str, Any]] = []
        corr: list[dict[str, Any]] = []
        for i, (task_id, revision_id, stage, created, outcome, diagnostics, state) in enumerate(rows):
            failing = outcome in _FAILURE_OUTCOMES or outcome.startswith("declined_")
            if not failing:
                continue
            cls, code = classify(outcome, diagnostics)
            item = {"task_id": task_id, "revision_id": revision_id, "stage": stage,
                    "created_at": created, "cls": cls, "code": code}
            if outcome == "retry_required" and (last[task_id] != i or state == "running"):
                corr.append(item)
            else:
                fails.append(item)
        return fails, corr

    def _ap_failures(self, database: Any, run_id: str) -> list[dict[str, Any]]:
        return self._ap_classified(database, run_id)[0]

    def _ap_corrections(self, database: Any, run_id: str) -> list[dict[str, Any]]:
        return self._ap_classified(database, run_id)[1]

    @staticmethod
    def _ap_epochs(rows: list[dict[str, Any]]) -> tuple[dict[str, tuple[datetime, str]], datetime | None]:
        """Per revision: (time, resolution) of the latest retry; and the run's last resume time."""
        per_rev: dict[str, tuple[datetime, str]] = {}
        run_epoch: datetime | None = None
        for row in rows:
            if row["resolved_at"] is None:
                continue
            if row["scope"] == "revision" and row["resolution"] in {"retry", "retry_strong"}:
                if row["revision_id"] not in per_rev or per_rev[row["revision_id"]][0] < row["resolved_at"]:
                    per_rev[row["revision_id"]] = (row["resolved_at"], row["resolution"])
            elif row["scope"] == "run" and row["kind"] != "done":
                run_epoch = max(run_epoch, row["resolved_at"]) if run_epoch else row["resolved_at"]
        return per_rev, run_epoch

    def _ap_task_counts(
        self, failures: list[dict[str, Any]], epochs: dict[str, tuple[datetime, str]]
    ) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for f in failures:
            epoch = epochs.get(f["revision_id"])
            if f["cls"] == "session" or (epoch and f["created_at"] <= epoch[0]):
                continue
            entry = out.setdefault(f["task_id"], {"content": 0, "infra": 0, "codes": []})
            entry[f["cls"]] += 1
            entry["codes"].append(f["code"])
        return out

    def ap_filter_ready(self, database: Any, rows: list[tuple]) -> tuple[list[tuple], dict[str, str]]:
        """ready_tasks hook. rows: (run_id, task_id, revision_id, stage, phase, waiver, attempts, max).
        Drops tasks of held revisions and of paused runs, applies the per-run worker cap, and
        returns the ladder's profile per task (content failure so far -> strong)."""
        overrides: dict[str, str] = {}
        kept: list[tuple] = []
        info: dict[str, Any] = {}
        used: dict[str, int] = {}
        for row in rows:
            run_id = row[0]
            policy = self.ap_policy(run_id, database)
            if policy is None:
                kept.append(row)
                continue
            if run_id not in info:
                esc = self._ap_rows(database, run_id)
                epochs, _ = self._ap_epochs(esc)
                counts = self._ap_task_counts(self._ap_failures(database, run_id), epochs)
                dispatcher = self.dispatcher  # type: ignore[attr-defined]
                running = len(dispatcher.running(run_id)) if dispatcher else 0
                info[run_id] = (self._ap_pause_row(esc) is not None, self._ap_held(esc), epochs, counts, running)
                used[run_id] = 0
            paused, held, epochs, counts, running = info[run_id]
            if paused or row[2] in held or running + used[run_id] >= policy["max_workers"]:
                continue
            used[run_id] += 1
            kept.append(row)
            kind = self._stage_kind(row[3])  # type: ignore[attr-defined]
            epoch = epochs.get(row[2])
            strong = counts.get(row[1], {}).get("content", 0) >= 1 or (epoch is not None and epoch[1] == "retry_strong")
            overrides[row[1]] = STRONG if strong else _worker_agent_for(kind, 0, row[7])
        return kept, overrides

    def ap_ready_count(self, run_id: str) -> int:
        """Launchable ready tasks of an autopilot run (none while paused; held revisions excluded)."""
        with self._database() as database:  # type: ignore[attr-defined]
            esc = self._ap_rows(database, run_id)
            if self._ap_pause_row(esc) is not None:
                return 0
            held = self._ap_held(esc)
            rows = database.execute(
                f"""SELECT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                    LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
                    WHERE rt.run_id = ? AND {_READY_PREDICATE}""",
                [run_id],
            ).fetchall()
        return sum(1 for (rev,) in rows if rev not in held)

    def ap_is_held(self, database: Any, run_id: str, revision_id: str) -> bool:
        return revision_id in self._ap_held(self._ap_rows(database, run_id))

    def ap_unoffer(self, task_id: str) -> None:
        """The dispatcher skipped a row ready_tasks stamped as offered: make it offerable again."""
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute("UPDATE tasks SET offered_at = NULL WHERE task_id = ?", [task_id])

    def ap_unoffer_many(self, task_ids: list[str]) -> None:
        """ap_unoffer for several rows in one connection."""
        if not task_ids:
            return
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute(
                f"UPDATE tasks SET offered_at = NULL WHERE task_id IN ({','.join('?' * len(task_ids))})", list(task_ids)
            )

    def ap_record_infra(self, run_id: str, task_id: str, code: str, reason: str) -> None:
        """A launch that never claimed its task: an infra failure on the task's record."""
        with self._database() as database:  # type: ignore[attr-defined]
            attempts = database.execute("SELECT attempts FROM tasks WHERE task_id = ?", [task_id]).fetchone()
            self._record_submission(  # type: ignore[attr-defined]
                database, task_id, attempts[0] if attempts else 0, reason, "worker_never_claimed",
                [{"code": code, "reason": reason[:500]}],
            )

    # ---- tick ---------------------------------------------------------------------
    def ap_tick(self, run_id: str) -> None:
        """One dispatcher pass for an autopilot run: apply the hold rules, then rewrite status.json."""
        policy = self.ap_policy(run_id)
        if policy is None:
            return
        try:
            with self._maintain_lock, self._ap_lock:  # type: ignore[attr-defined]
                self._ap_rules(run_id, policy)
        finally:
            self.ap_write_status(run_id)

    def _ap_rules(self, run_id: str, policy: dict[str, Any]) -> None:
        """Evaluate the policy rules over the run (attempt ladder, review outcomes, stuck revisions,
        systemic failures, dispatcher stall), record holds or a pause, fire wakes and detect done."""
        now = _now()
        dispatcher = self.dispatcher  # type: ignore[attr-defined]
        running_ids = set(dispatcher.running(run_id)) if dispatcher else set()
        with self._database() as database:  # type: ignore[attr-defined]
            self._ensure_comments(database)  # type: ignore[attr-defined]
            esc = self._ap_rows(database, run_id)
            revs = self._ap_revisions(database, run_id)
            comments = database.execute(
                """SELECT c.comment_id, c.revision_id, c.kind, c.comment FROM revision_comments c
                   WHERE c.revision_id IN (SELECT t.revision_id FROM run_tasks rt JOIN tasks t
                       ON t.task_id = rt.task_id WHERE rt.run_id = ?)
                   ORDER BY c.created_at""",
                [run_id],
            ).fetchall()
            tasks = database.execute(
                """SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts, t.max_attempts, t.created_at,
                          t.claimed_at, t.accepted_at, parent.state, t.offered_at
                   FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id WHERE rt.run_id = ?""",
                [run_id],
            ).fetchall()
            failures, corrections = self._ap_classified(database, run_id)
            accepted_at = [
                r[0] for r in database.execute(
                    """SELECT s.created_at FROM task_submissions s JOIN run_tasks rt ON rt.task_id = s.task_id
                       WHERE rt.run_id = ? AND s.outcome IN ('accepted', 'accepted_with_warnings')
                       ORDER BY s.created_at""",
                    [run_id],
                ).fetchall()
            ]
            last_sub = dict(
                database.execute(
                    """SELECT t.revision_id, max(s.created_at) FROM task_submissions s JOIN tasks t ON t.task_id = s.task_id
                       JOIN run_tasks rt ON rt.task_id = t.task_id WHERE rt.run_id = ? GROUP BY t.revision_id""",
                    [run_id],
                ).fetchall()
            )
            scan_complete, importing = self._ap_import_state(database, run_id)
        held = self._ap_held(esc)
        pause = self._ap_pause_row(esc)
        epochs, run_epoch = self._ap_epochs(esc)
        accepted_states = set(_ACCEPTED)

        def hold(rev: str, kind: str, summary: str, task: str | None = None, stage: str | None = None,
                 details: dict[str, Any] | None = None, wake: str | None = None) -> None:
            if rev in held:
                return
            held[rev] = self._ap_escalate(
                run_id, "revision", kind, summary, rev, task, stage, details,
                wake or ("now" if not self._ap_progressing(tasks, held, running_ids, rev) else "coalesce"),
            )

        # 1. attempt ladder (content: 2, infra: 3), on tasks no worker is running
        counts = self._ap_task_counts(failures, epochs)
        n_corr: dict[str, int] = {}
        for f in corrections:
            n_corr[f["task_id"]] = n_corr.get(f["task_id"], 0) + 1
        for task_id, rev, stage, state, *_ in tasks:
            c = counts.get(task_id)
            if not c or state not in {"pending", "retry_required"} or rev in held:
                continue
            if c["content"] >= policy["hold_after_content"] or c["infra"] >= policy["hold_after_infra"]:
                what = "content" if c["content"] >= policy["hold_after_content"] else "infra"
                hold(rev, f"{what}_failures", f"{stage}: {c[what]} {what} failures ({', '.join(dict.fromkeys(c['codes']))[:120]})"
                     + (f"; {n_corr[task_id]} in-task corrections not counted" if n_corr.get(task_id) else ""),
                     task_id, stage, {"content": c["content"], "infra": c["infra"], "codes": c["codes"],
                                      "corrections": n_corr.get(task_id, 0)})
        # 2. settle/needs_review/auto-finalize outcomes the run already records as comments
        seen = {(r["details"] if isinstance(r["details"], dict) else json.loads(r["details"] or "{}")).get("comment_id") for r in esc}
        for comment_id, rev, kind, text in comments:
            if comment_id in seen or rev in held:
                continue
            mapped = {"needs_review": "needs_review", "auto_finalize_failed": "auto_finalize_failed", "failed": "attempts_exhausted"}.get(kind)
            if mapped:
                hold(rev, mapped, text.removeprefix("needs_review: ").removeprefix("failed: ")[:200], None, None,
                     {"comment_id": comment_id}, "now")
        # 3. ready revisions the run may not finalize yet
        if not policy.get("auto_finalize"):
            for rev, status, _created, name in revs:
                if status in _READY_STATUSES and rev not in held and not self._ap_is_finalized(rev, comments):
                    hold(rev, "awaiting_finalize", "awaiting finalize authorization (run_authorize_finalize)", None, None,
                         {"name": name}, "coalesce")
        # 4. stuck revision: no progress for stuck_minutes
        if pause is None:
            limit = timedelta(minutes=policy["stuck_minutes"])
            slots = policy["max_workers"] - len(running_ids)
            for rev, status, created, name in revs:
                if rev in held or status in {"not_a_paper", "removed", "superseded"}:
                    continue
                own = [t for t in tasks if t[1] == rev]
                running = [t for t in own if t[3] == "running"]
                ready = [t for t in own if t[3] in {"pending", "retry_required"} and t[4] < t[5]
                         and t[0] not in running_ids and (t[9] is None or t[9] in accepted_states)]
                # a task never offered or claimed is queued behind the dispatcher, not stuck
                active = running + [t for t in ready if t[7] is not None or t[10] is not None]
                if not running and not (active and slots > 0):
                    continue
                stamps = [last_sub.get(rev)] + [x for t in own for x in (t[7], t[8], t[10])]
                stamps = [x for x in stamps if x is not None] or [t[6] for t in active if t[6] is not None]
                if not stamps:
                    continue
                last = max(stamps)
                if now - last > limit:
                    t0 = active[0]
                    hold(rev, "stuck", f"no progress for {int((now - last).total_seconds() // 60)} min ({t0[2]} {t0[3]})",
                         t0[0], t0[2], {"last_progress": _iso(last)})
        # 5. systemic: same error in many tasks / high fail ratio -> pause the run
        if pause is None:
            window = now - timedelta(minutes=policy["systemic_window_minutes"])
            failures = [f for f in failures if f["cls"] != "session"]
            recent = [f for f in failures if f["created_at"] >= window and (run_epoch is None or f["created_at"] > run_epoch)]
            by_code: dict[str, set[str]] = {}
            for f in recent:
                by_code.setdefault(f["code"], set()).add(f["task_id"])
            reason = None
            for code, tset in by_code.items():
                if len(tset) >= policy["systemic_same_error"]:
                    reason = ("systemic_same_error", f"error {code} in {len(tset)} tasks within {int(policy['systemic_window_minutes'])} min")
                    break
            if reason is None:
                n = int(policy["systemic_window_attempts"])
                events = sorted(
                    [(f["created_at"], 1) for f in failures if run_epoch is None or f["created_at"] > run_epoch]
                    + [(t, 0) for t in accepted_at if run_epoch is None or t > run_epoch]
                )[-n:]
                if len(events) >= n and sum(e[1] for e in events) / n > policy["systemic_fail_ratio"]:
                    reason = ("systemic_fail_ratio", f"{sum(e[1] for e in events)} of the last {n} attempts failed")
            # 6. dispatcher stalled (dead thread, no claude bin, ready with no worker)
            if reason is None:
                stall = self._stall_reason(run_id, self.ap_ready_count(run_id), len(running_ids))  # type: ignore[attr-defined]
                if stall:
                    reason = ("dispatcher_stalled", stall[:250])
            if reason:
                self._ap_escalate(run_id, "run", reason[0], reason[1] + "; run paused, running workers finish")
                pause = {"kind": reason[0]}
        # 6b. failed imports: one run-level event per import (no pause)
        self._ap_import_failures(run_id)  # emitted with wake coalesce; fired in _ap_fire_wake
        # 7. coalesced holds: fire the wake; done
        self._ap_fire_wake(run_id, policy, tasks, running_ids)
        if pause is None:
            self._ap_check_done(run_id, policy, esc, revs, comments, tasks, running_ids, scan_complete, importing)

    def _ap_failed_imports(self, run_id: str) -> list[tuple]:
        with self._database() as database:  # type: ignore[attr-defined]
            return database.execute(
                "SELECT import_id, source_name, error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY import_id",
                [run_id],
            ).fetchall()

    def _ap_rebuild_pending(self, run_id: str, text: str) -> None:
        """First tick per run (e.g. after a server restart): import_failed events newer than the
        last fired wake are pending again, so they still get their coalesced wake."""
        done = self.__dict__.setdefault("_ap_imp_rebuilt", set())
        if run_id in done:
            return
        done.add(run_id)
        fired = 0
        status = self._ap_dir(run_id) / "status.json"
        try:
            fired = int(json.loads(status.read_text(encoding="utf-8")).get("wake_seq") or 0)
        except (OSError, ValueError):
            pass
        pend = self.__dict__.setdefault("_ap_imp_pending", {}).setdefault(run_id, {"items": [], "fired_seq": 0})
        pend["fired_seq"] = max(pend["fired_seq"], fired)
        for line in text.splitlines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("kind") == "import_failed" and int(ev.get("seq", 0)) > pend["fired_seq"]:
                at = ev.get("at")
                when = datetime.fromisoformat(at).replace(tzinfo=None) if at else _now()
                pend["items"].append((int(ev["seq"]), when))

    def _ap_import_failures(self, run_id: str) -> None:
        rows = self._ap_failed_imports(run_id)
        if not rows:
            return
        seen = self.__dict__.setdefault("_ap_import_seen", {}).setdefault(run_id, set())
        path = self._ap_dir(run_id) / "events.jsonl"
        text = path.read_text(encoding="utf-8") if path.exists() else ""
        self._ap_rebuild_pending(run_id, text)
        for import_id, source, error in rows:
            if import_id in seen:
                continue
            seen.add(import_id)
            if f"[{import_id}]" in text:  # already reported before a restart
                continue
            seq = self._ap_emit(
                run_id, "import_failed", "run",
                f"import failed: {source}: {str(error or '')[:150]} [{import_id}]", None,
                ["review_detail"], "coalesce",
            )
            pend = self.__dict__.setdefault("_ap_imp_pending", {}).setdefault(run_id, {"items": [], "fired_seq": 0})
            pend["items"].append((seq, _now()))

    @staticmethod
    def _ap_is_finalized(rev: str, comments: list[tuple]) -> bool:
        return any(c[1] == rev and c[2] == "auto_finalize_done" for c in comments)

    @staticmethod
    def _ap_import_state(database: Any, run_id: str) -> tuple[bool, int]:
        scan = database.execute("SELECT scan_complete FROM ingest_runs WHERE run_id = ?", [run_id]).fetchone()
        pending = database.execute(
            "SELECT count(*) FROM run_imports WHERE run_id = ? AND state IN ('queued', 'converting')", [run_id]
        ).fetchone()[0]
        return bool(scan and scan[0]), pending

    @staticmethod
    def _ap_revisions(database: Any, run_id: str) -> list[tuple]:
        return database.execute(
            """SELECT DISTINCT r.revision_id, r.status, r.created_at, s.source_name FROM run_tasks rt
               JOIN tasks t ON t.task_id = rt.task_id JOIN revisions r ON r.revision_id = t.revision_id
               JOIN sources s ON s.source_id = r.source_id WHERE rt.run_id = ? ORDER BY r.created_at, r.revision_id""",
            [run_id],
        ).fetchall()

    @staticmethod
    def _ap_progressing(tasks: list[tuple], held: dict[str, Any], running_ids: set[str], excluding: str) -> bool:
        """True while work continues outside the held revisions (and `excluding`)."""
        for t in tasks:
            if t[1] in held or t[1] == excluding:
                continue
            if t[3] == "running" or t[0] in running_ids:
                return True
            if t[3] in {"pending", "retry_required"} and t[4] < t[5] and (t[9] is None or t[9] in _ACCEPTED):
                return True
        return False

    def _ap_fire_wake(self, run_id: str, policy: dict[str, Any], tasks: list[tuple], running_ids: set[str]) -> None:
        with self._database() as database:  # type: ignore[attr-defined]
            rows = self._ap_rows(database, run_id)
            unfired = [r for r in rows if r["scope"] == "revision" and r["wake"] == "coalesce"
                       and r["fired_at"] is None and r["resolved_at"] is None]
            pend = self.__dict__.get("_ap_imp_pending", {}).get(run_id, {"items": [], "fired_seq": 0})
            if not unfired and not pend["items"]:
                return
            held = self._ap_held(rows)
            first = min([r["created_at"] for r in unfired] + [t for _, t in pend["items"]])
            if (
                len(unfired) + len(pend["items"]) >= policy["wake_hold_count"]
                or (_now() - first).total_seconds() >= policy["wake_hold_minutes"] * 60
                or not self._ap_progressing(tasks, held, running_ids, "")
            ):
                for r in unfired:
                    database.execute("UPDATE run_escalations SET fired_at = ? WHERE escalation_id = ?", [_now(), r["escalation_id"]])
                if pend["items"]:  # one wake covers the holds and the import failures together
                    pend["fired_seq"] = max(pend["fired_seq"], max(q for q, _ in pend["items"]))
                    pend["items"] = []

    def _ap_label(self, rev: tuple, held: dict[str, Any], comments: list[tuple], tasks: list[tuple]) -> str:
        rid, status = rev[0], rev[1]
        if status in {"not_a_paper", "removed"}:
            return "excluded"
        if status == "superseded":
            return "superseded"  # replaced by a rerun; the new revision carries the work
        if self._ap_is_finalized(rid, comments):
            return "finalized"
        if rid in held:
            return "skipped" if held[rid]["resolution"] == "skip_revision" else "held"
        if status == "maintenance":
            return "complete" if all(t[3] in _ACCEPTED for t in tasks if t[1] == rid) else "in_progress"
        if any(c[1] == rid and c[2] == "auto_finalize_failed" for c in comments):
            return "failed"
        if status in _READY_STATUSES:
            return "ready"
        return "in_progress"

    @staticmethod
    def _ap_awaiting(esc: list[dict[str, Any]], held: dict[str, dict[str, Any]]) -> int:
        """Number of open revisions when every open hold is awaiting_finalize, else 0."""
        open_ = [r for r in held.values() if r["resolved_at"] is None]
        return len(open_) if open_ and all(r["kind"] == "awaiting_finalize" for r in open_) else 0

    def _ap_check_done(self, run_id, policy, esc, revs, comments, tasks, running_ids, scan_complete, importing) -> None:
        if any(r["scope"] == "run" and r["kind"] == "done" and r["resolved_at"] is None for r in esc):
            return
        if not scan_complete or importing or running_ids or any(t[3] == "running" for t in tasks):
            return
        if self.ap_ready_count(run_id):
            return
        held = self._ap_held(esc)
        labels = {r[0]: self._ap_label(r, held, comments, tasks) for r in revs}
        if "in_progress" in labels.values():
            self._ap_awaiting_sent.pop(run_id, None)
            return
        if "ready" in labels.values() and policy.get("auto_finalize"):
            return  # this or the next tick finalizes them
        if "ready" in labels.values():
            return  # not held yet (this tick's hold is not in `esc`): the next tick decides
        waiting = self._ap_awaiting(esc, held)
        if waiting and not policy.get("auto_finalize"):
            # not finished: only finalize authorization is open. One run-level hold per count.
            if self._ap_awaiting_sent.get(run_id) != waiting:
                self._ap_awaiting_sent[run_id] = waiting
                self._ap_emit(run_id, "hold", "run", f"{waiting} revisions ready, awaiting run_authorize_finalize",
                              None, ["run_authorize_finalize"], "now")
            return
        text, table = self._ap_report(run_id, policy, esc, revs, comments, tasks, labels)
        (self._ap_dir(run_id) / "report.md").write_text(table, encoding="utf-8")
        row = self._ap_escalate_done(run_id, text)
        _ = row

    def _ap_escalate_done(self, run_id: str, text: str) -> dict[str, Any]:
        row = {"escalation_id": self._identifier("esc"), "revision_id": None, "task_id": None, "stage": None}  # type: ignore[attr-defined]
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute(
                """INSERT INTO run_escalations(escalation_id, run_id, scope, kind, summary, details, wake, created_at, fired_at)
                   VALUES (?, ?, 'run', 'done', 'run done', CAST('{}' AS JSON), 'now', ?, ?)""",
                [row["escalation_id"], run_id, _now(), _now()],
            )
        self._ap_emit(run_id, "done", "run", text.splitlines()[0] if text else "run done", row, [], "now", report=text)
        return row

    # ---- report -------------------------------------------------------------------
    def _ap_report(self, run_id, policy, esc, revs, comments, tasks, labels) -> tuple[str, str]:
        """Build the end-of-run report: (short digest text, full report.md markdown with a
        per-revision table)."""
        papers = [r for r in revs if r[1] not in {"maintenance", "superseded"}]
        with self._database() as database:  # type: ignore[attr-defined]
            failures, corrections = self._ap_classified(database, run_id)
            created = database.execute("SELECT created_at FROM ingest_runs WHERE run_id = ?", [run_id]).fetchone()
            strong = database.execute(
                """SELECT count(DISTINCT w.task_id) FROM run_workers w JOIN tasks t ON t.task_id = w.task_id
                   WHERE w.run_id = ? AND w.worker_id = ? AND t.state IN ('accepted', 'accepted_with_warnings')""",
                [run_id, STRONG],
            ).fetchone()[0]
            identity = self._ap_identity_text(database, run_id) if any(r[1] == "maintenance" for r in revs) else None
            skipped: dict[str, list[str]] = {}
            for r in papers:
                names = self._skipped_stages(database, r[0])  # type: ignore[attr-defined]
                if names:
                    skipped[r[0]] = names
        wall = (_now() - created[0]).total_seconds() if created and created[0] else None
        tally: dict[str, int] = {}
        for lab in labels.values():
            tally[lab] = tally.get(lab, 0) + 1
        retries: dict[str, int] = {}
        codes: dict[str, int] = {}
        for f in failures:
            retries[f["stage"].split(":")[0]] = retries.get(f["stage"].split(":")[0], 0) + 1
            codes[f["code"]] = codes.get(f["code"], 0) + 1
        infra = sum(1 for f in failures if f["cls"] == "infra")
        corr_by_stage: dict[str, int] = {}
        for f in corrections:
            k = f["stage"].split(":")[0]
            corr_by_stage[k] = corr_by_stage.get(k, 0) + 1
        name_of = {r[0]: (r[3] or r[0])[:30] for r in revs}

        def group(title: str, ids: list[str]) -> str | None:
            if not ids:
                return None
            if len(ids) <= 5:
                return f"{title}: " + ", ".join(f"{name_of.get(i, i)} ({i})" for i in ids)
            return f"{title}: {len(ids)} (first 3: " + ", ".join(ids[:3]) + "; see report.md)"

        walls: dict[str, float] = {}
        for r in papers:
            stamps = [t[8] for t in tasks if t[1] == r[0] and t[8]]
            if stamps and r[2]:
                walls[r[0]] = (max(stamps) - r[2]).total_seconds()
        outliers: list[str] = []
        if len(walls) >= 3:
            med = statistics.median(walls.values())
            outliers = [k for k, v in walls.items() if med > 0 and v > 3 * med]
        by_kind = {k: [e["revision_id"] for e in esc if e["scope"] == "revision" and e["kind"] == k] for k in
                   {e["kind"] for e in esc if e["scope"] == "revision"}}
        lines = [
            f"RUN {run_id} done: {len(papers)} papers, wall {int(wall // 60)}m{int(wall % 60)}s, cost n/a (not measured in phase 1)"
            if wall is not None else f"RUN {run_id} done: {len(papers)} papers",
            "outcomes: " + (" · ".join(f"{k} {v}" for k, v in sorted(tally.items())) or "none"),
            "stages: retries " + (", ".join(f"{k} {v}" for k, v in sorted(retries.items())) or "none")
            + ("; corrections " + ", ".join(f"{k} {v}" for k, v in sorted(corr_by_stage.items())) if corr_by_stage else "")
            + f"; strong rescues {strong}; infra restarts {infra}; top errors "
            + (", ".join(f"{k}x{v}" for k, v in sorted(codes.items(), key=lambda kv: -kv[1])[:3]) or "none"),
            f"corpus delta: +{tally.get('finalized', 0)} revisions finalized; references/linked %/citations/sections n/a",
        ]
        if identity:
            lines.append(identity)
        notable = [
            group("held (" + k + ")", sorted(set(v))) for k, v in sorted(by_kind.items())
        ] + [
            group("stages skipped", sorted(skipped)),
            group("finalized with probable links", sorted({c[1] for c in comments if c[2] == "note" and "probable links" in c[3]})),
            group("wall > 3x median", outliers),
            "bibliography=0 / sections=0 / link rate: n/a",
        ]
        lines.append("notable: " + " | ".join(n for n in notable if n))
        bad_imports = self._ap_failed_imports(run_id)
        if bad_imports:
            lines.append("failed imports: " + "; ".join(f"{b[1]}: {str(b[2] or '')[:80]}" for b in bad_imports[:5])
                         + (f" (+{len(bad_imports) - 5} more)" if len(bad_imports) > 5 else ""))
        lines.append(f"details: data/runs/{run_id}/report.md, run_status, review_detail")
        text = "\n".join(lines)
        if len(text) > 2500:
            text = text[:2480] + "\n...(cut)"
        table = [f"# Run {run_id}", "", text, "", "| revision | name | outcome | tasks accepted/total | content fails | infra fails | wall s |", "|---|---|---|---|---|---|---|"]
        for r in revs:
            own = [t for t in tasks if t[1] == r[0]]
            fc = [f for f in failures if f["revision_id"] == r[0]]
            table.append(
                f"| {r[0]} | {name_of.get(r[0], '')} | {labels[r[0]]} | {sum(1 for t in own if t[3] in _ACCEPTED)}/{len(own)} | "
                f"{sum(1 for f in fc if f['cls'] == 'content')} | {sum(1 for f in fc if f['cls'] == 'infra')} | "
                f"{int(walls[r[0]]) if r[0] in walls else 'n/a'} |"
            )
        review_notes = [f"- {c[1]}: {c[3]}" for c in comments if c[2] == "note" and not c[3].startswith("note: stage ")]
        if review_notes:
            table += ["", "## Review notes", *review_notes]
        return text, "\n".join(table) + "\n"

    @staticmethod
    def _ap_identity_text(database: Any, run_id: str) -> str:
        rows = database.execute(
            """SELECT c.band, d.decision, d.origin, count(*) FROM identity_candidates c
               JOIN revisions r ON r.revision_id = c.revision_id
               LEFT JOIN identity_decisions d ON d.revision_id = c.revision_id AND d.pair_id = c.pair_id
               WHERE r.ingest_id = ? GROUP BY ALL""",
            [run_id],
        ).fetchall()
        bands: dict[str, dict[str, int]] = {}
        llm: dict[str, int] = {}
        for band, decision, origin, n in rows:
            bands.setdefault(band, {})[decision or "undecided"] = n
            if origin in {"worker", "degraded", "manual"}:
                llm[decision or "undecided"] = llm.get(decision or "undecided", 0) + n
        return (
            "identity decisions by band: "
            + "; ".join(f"{b} " + ",".join(f"{d}={n}" for d, n in sorted(v.items())) for b, v in sorted(bands.items()))
            + " | llm outcome: " + (", ".join(f"{k} {v}" for k, v in sorted(llm.items())) or "none")
        )

    # ---- status -------------------------------------------------------------------
    def ap_status(self, run_id: str) -> dict[str, Any]:
        """The run's status dict (state, counts, running/ready/held, workers, backup, wake cursor);
        written to status.json and returned by run_status."""
        policy = self.ap_policy(run_id) or {}
        dispatcher = self.dispatcher  # type: ignore[attr-defined]
        running_ids = set(dispatcher.running(run_id)) if dispatcher else set()
        now = _now()
        with self._database() as database:  # type: ignore[attr-defined]
            self._ensure_comments(database)  # type: ignore[attr-defined]
            esc = self._ap_rows(database, run_id)
            revs = self._ap_revisions(database, run_id)
            comments = database.execute(
                """SELECT c.comment_id, c.revision_id, c.kind, c.comment FROM revision_comments c
                   WHERE c.revision_id IN (SELECT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?)""",
                [run_id],
            ).fetchall()
            tasks = database.execute(
                """SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts, t.max_attempts, t.created_at,
                          t.claimed_at, t.accepted_at, parent.state
                   FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id WHERE rt.run_id = ?""",
                [run_id],
            ).fetchall()
            last_sub = database.execute(
                """SELECT max(s.created_at) FROM task_submissions s JOIN run_tasks rt ON rt.task_id = s.task_id WHERE rt.run_id = ?""",
                [run_id],
            ).fetchone()[0]
            backup = database.execute("SELECT backup, backup_note FROM run_policy WHERE run_id = ?", [run_id]).fetchone()
            corrections = self._ap_corrections(database, run_id)
        corr_stage: dict[str, int] = {}
        for f in corrections:
            k = f["stage"].split(":")[0]
            corr_stage[k] = corr_stage.get(k, 0) + 1
        held = self._ap_held(esc)
        labels = {r[0]: self._ap_label(r, held, comments, tasks) for r in revs}
        rev_counts: dict[str, int] = {}
        for lab in labels.values():
            rev_counts[lab] = rev_counts.get(lab, 0) + 1
        task_counts: dict[str, int] = {}
        for t in tasks:
            task_counts[t[3]] = task_counts.get(t[3], 0) + 1
        done = any(r["scope"] == "run" and r["kind"] == "done" and r["resolved_at"] is None for r in esc)
        paused = self._ap_pause_row(esc)
        ready = sum(1 for t in tasks if t[3] in {"pending", "retry_required"} and t[4] < t[5]
                    and (t[9] is None or t[9] in _ACCEPTED) and t[1] not in held)
        running = [t for t in tasks if t[3] == "running"]
        if done:
            state = "done"
        elif paused:
            state = "paused"
        elif (not running and not running_ids and not ready and "in_progress" not in labels.values()
              and not policy.get("auto_finalize") and self._ap_awaiting(esc, held)):
            state = "awaiting_finalize"
        elif not running and not running_ids and not ready and "in_progress" in labels.values():
            state = "blocked"
        else:
            state = "running"
        stamps = [last_sub] + [x for t in tasks for x in (t[6], t[7], t[8])] + [r[2] for r in revs]
        stamps = [s for s in stamps if s is not None]
        oldest = min((t for t in running if t[7]), key=lambda t: t[7], default=None)
        unfired = [r for r in esc if r["scope"] == "revision" and r["wake"] == "coalesce" and r["fired_at"] is None and r["resolved_at"] is None]
        return {
            "run_id": run_id, "tick_at": _iso(now), "state": state,
            "counts": {"revisions": rev_counts, "tasks": task_counts},
            "running": len(running), "ready": ready, "held": sum(1 for r in held.values() if r["resolution"] != "skip_revision"),
            "last_progress_at": _iso(max(stamps)) if stamps else None,
            "oldest_running": None if oldest is None else {
                "task_id": oldest[0], "stage": oldest[2], "revision_id": oldest[1],
                "age_s": int((now - oldest[7]).total_seconds())},
            "cost_usd": None,
            "corrections": {"total": len(corrections), "by_stage": corr_stage},
            # w.claimed is only set lazily by the stall watchdog; the task row is the truth
            "workers": [{**w, "claimed": w["claimed"] or any(t[0] == w["task_id"] and t[3] == "running" for t in tasks)}
                        for w in (dispatcher.snapshot(run_id) if dispatcher else [])],
            "unreported_holds": len(unfired) + len(self.__dict__.get("_ap_imp_pending", {}).get(run_id, {}).get("items", [])),
            "first_unreported_at": _iso(min(r["created_at"] for r in unfired)) if unfired else None,
            "wake_seq": max(
                [(r["details"] if isinstance(r["details"], dict) else json.loads(r["details"] or "{}")).get("seq", 0)
                 for r in esc if r["scope"] == "revision" and r["fired_at"] is not None and r["resolved_at"] is None]
                + [self.__dict__.get("_ap_imp_pending", {}).get(run_id, {}).get("fired_seq", 0)] or [0]
            ),
            "last_seq": self._ap_seq.get(run_id, 0) or self._ap_peek_seq(run_id),
            "backup": backup[0] if backup else None,
            "backup_note": backup[1] if backup else None,
            "auto_finalize": bool(policy.get("auto_finalize")),
            "dispatcher_alive": bool(dispatcher and dispatcher.alive()),
            "paused_reason": paused["summary"] if paused else None,
        }

    def _ap_peek_seq(self, run_id: str) -> int:
        with self._ap_lock:
            seq = self._ap_next_seq(run_id) - 1
            self._ap_seq[run_id] = seq
            return seq

    def ap_write_status(self, run_id: str) -> None:
        """Atomically rewrite data/runs/<run_id>/status.json; failures are logged, never raised."""
        try:
            status = self.ap_status(run_id)
            path = self._ap_dir(run_id) / "status.json"
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(status), encoding="utf-8")
            os.replace(tmp, path)
        except Exception:
            import logging

            logging.getLogger(__name__).exception("autopilot status write failed")

    # ---- tools --------------------------------------------------------------------
    def _ap_require(self, run_id: str) -> dict[str, Any]:
        policy = self.ap_policy(run_id)
        if policy is None:
            raise _bad("not an autopilot run")
        self._is_server_run(run_id)  # type: ignore[attr-defined]
        return policy

    def run_status(self, run_id: str | None = None) -> dict[str, Any]:
        """Tool: compact status of one autopilot run, or of every run without an open done event
        when run_id is None."""
        if run_id is None:
            with self._database() as database:  # type: ignore[attr-defined]
                ids = [r[0] for r in database.execute(
                    """SELECT p.run_id FROM run_policy p WHERE NOT EXISTS (
                           SELECT 1 FROM run_escalations e WHERE e.run_id = p.run_id AND e.kind = 'done'
                           AND e.resolved_at IS NULL) ORDER BY p.created_at"""
                ).fetchall()]
            return {"runs": [self._ap_short(self.ap_status(i)) for i in ids]}
        self._ap_require(run_id)
        return {**self._ap_short(self.ap_status(run_id)), "db_lock": lock_stats_line()}

    @staticmethod
    def _ap_short(status: dict[str, Any]) -> dict[str, Any]:
        out = {k: v for k, v in status.items() if v not in (None, False, 0, {}, "") or k in {"state", "run_id"}}
        out["counts"] = {k: v for k, v in status["counts"].items() if v}
        return out

    def run_holds(self, run_id: str) -> dict[str, Any]:
        """Tool: the run's open holds with their allowed options, plus the revisions skipped so far."""
        self._ap_require(run_id)
        with self._database() as database:  # type: ignore[attr-defined]
            rows = self._ap_rows(database, run_id)
        now = _now()
        open_ = [
            {"escalation_id": r["escalation_id"], "scope": r["scope"], "kind": r["kind"],
             "revision_id": r["revision_id"], "task_id": r["task_id"], "stage": r["stage"],
             "summary": r["summary"], "age_min": int((now - r["created_at"]).total_seconds() // 60),
             "options": options_for(r["scope"], r["kind"])}
            for r in rows if r["kind"] != "done" and r["resolved_at"] is None
        ]
        skipped = [r["revision_id"] for r in rows if r["resolution"] == "skip_revision"]
        return {"run_id": run_id, "holds": open_, "skipped_revisions": skipped}

    def _ap_get_row(self, database: Any, escalation_id: str) -> dict[str, Any]:
        names = [c.strip() for c in _COLS.split(",")]
        row = database.execute(f"SELECT {_COLS} FROM run_escalations WHERE escalation_id = ?", [escalation_id]).fetchone()
        if row is None:
            raise _bad("unknown escalation_id")
        return dict(zip(names, row))

    def run_resolve(
        self, escalation_id: str, action: str, note: str | None = None, policy: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Tool: answer a hold with an action (retry, skip_revision, resume_run, set_policy, ...);
        a run_id in place of an escalation id applies the run-level actions."""
        if action not in ACTIONS:
            raise _bad(f"action must be one of {sorted(ACTIONS)} (finalizing stays finalize_revision / run_authorize_finalize)")
        if escalation_id.startswith("run_") and self.ap_policy(escalation_id) is not None:
            return self._ap_run_level(escalation_id, action, note, policy)
        with self._database() as database:  # type: ignore[attr-defined]
            row = self._ap_get_row(database, escalation_id)
        run_id = row["run_id"]
        current = self._ap_require(run_id)
        with self._ap_lock:
            return self._ap_apply(row, run_id, current, action, note, policy)

    def _ap_run_level(self, run_id: str, action: str, note: str | None, policy: dict[str, Any] | None) -> dict[str, Any]:
        """escalation_id = run_id: pause_run / resume_run / stop_run / set_policy need no open escalation."""
        if action not in {"pause_run", "resume_run", "stop_run", "set_policy"}:
            raise _bad(f"{action} needs a real escalation_id; with a run_id only pause_run, resume_run, stop_run, set_policy work")
        current = self._ap_require(run_id)
        base = {"escalation_id": run_id, "run_id": run_id, "scope": "run", "revision_id": None, "task_id": None,
                "stage": None, "kind": "manual_pause", "summary": "run-level action", "details": {}, "wake": "now",
                "fired_at": None, "created_at": _now(), "resolved_at": None, "resolution": None, "note": None}
        with self._ap_lock:
            if action != "resume_run":
                return self._ap_apply(base, run_id, current, action, note, policy)
            with self._database() as database:  # type: ignore[attr-defined]
                rows = [r for r in self._ap_rows(database, run_id)
                        if r["scope"] == "run" and r["kind"] != "done" and r["resolved_at"] is None]
            if not rows:
                self._is_server_run(run_id)  # type: ignore[attr-defined]
                return {"escalation_id": run_id, "action": action, "run_id": run_id, "ok": True, "note": "not paused"}
            for r in rows:
                result = self._ap_apply(r, run_id, current, action, note, policy)
            return {**result, "escalation_id": run_id}

    def _ap_apply(self, row, run_id, current, action, note, policy) -> dict[str, Any]:
        """Carry out one resolve action on an escalation row: reset tasks, skip, change policy,
        pause or stop; marks the row resolved and returns the reply."""
        now = _now()
        rev = row["revision_id"]
        reopened = False
        extra: dict[str, Any] = {}
        open_ = row["resolved_at"] is None or row["resolution"] == "skip_revision"
        if row["kind"] == "done":
            raise _bad("a done event cannot be resolved")
        if not open_ and action not in {"set_policy", "pause_run"}:
            raise _bad("escalation already resolved")
        if action in {"retry", "retry_strong"}:
            if row["scope"] != "revision" or row["kind"] not in {"content_failures", "infra_failures", "stuck", "attempts_exhausted", "auto_finalize_failed"}:
                raise _bad("retry applies to failure/stuck holds; use skip_revision and handle the rest yourself")
            with self._database() as database:  # type: ignore[attr-defined]
                if row["kind"] == "auto_finalize_failed":
                    # re-open finalize: the failed/deferred comments stop excluding the revision from auto-finalize
                    database.execute(
                        "UPDATE revision_comments SET kind = 'finalize_retried' WHERE revision_id = ? "
                        "AND kind IN ('auto_finalize_failed', 'finalize_deferred', 'finalize_deferred_closed')", [rev])
                database.execute(
                    """UPDATE tasks SET state = 'retry_required', attempts = 0, claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL, offered_at = NULL
                       WHERE revision_id = ? AND state = 'aborted'
                         AND task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)""",
                    [rev, run_id],
                )
                database.execute(
                    "UPDATE tasks SET offered_at = NULL WHERE revision_id = ? AND state IN ('pending', 'retry_required')", [rev]
                )
            reopened = True
        elif action == "skip_revision":
            if row["scope"] != "revision":
                raise _bad("skip_revision applies to a revision hold")
        elif action == "resume_run":
            if row["scope"] != "run":
                raise _bad("resume_run applies to a run-level pause")
            if row["kind"] == "backup_failed":
                with self._database() as database:  # type: ignore[attr-defined]
                    database.execute("UPDATE run_policy SET backup = NULL, backup_note = NULL WHERE run_id = ?", [run_id])
            reopened = True
        elif action == "set_policy":
            raw = policy
            if raw is None and note:
                try:
                    raw = json.loads(note)
                except ValueError as exc:
                    raise _bad("set_policy needs a policy object (policy=... or a JSON note)") from exc
            if not isinstance(raw, dict) or not raw:
                raise _bad("set_policy needs a policy object")
            if "auto_finalize" in raw:
                raise _bad("auto_finalize cannot be set here: call run_authorize_finalize(run_id) (asks permission)")
            merged = normalize_policy({**{k: v for k, v in current.items() if k != "auto_finalize"}, **raw})
            merged["auto_finalize"] = bool(current.get("auto_finalize"))
            with self._database() as database:  # type: ignore[attr-defined]
                self.ap_store_policy(database, run_id, merged)
            extra["policy"] = merged
        elif action == "pause_run":
            if self.ap_paused_now(run_id):
                extra["note"] = "already paused"
            else:
                self._ap_escalate(run_id, "run", "manual_pause", "paused by the coordinator", details={"note": note})
        elif action == "stop_run":
            dispatcher = self.dispatcher  # type: ignore[attr-defined]
            if dispatcher is not None:
                dispatcher.remove_run(run_id)
                dispatcher.kill_run(run_id)
        if action in {"retry", "retry_strong", "skip_revision", "resume_run", "stop_run"}:
            with self._database() as database:  # type: ignore[attr-defined]
                database.execute(
                    "UPDATE run_escalations SET resolved_at = ?, resolution = ?, note = ? WHERE escalation_id = ?",
                    [now, action, note, row["escalation_id"]],
                )
        if reopened:
            self._ap_reopen_done(run_id)
        self._ap_emit(run_id, "resolved", row["scope"], f"{action}: {row['summary']}" + (f" ({note})" if note else ""),
                      row, [], "coalesce")
        if action == "stop_run":
            self._ap_escalate_done(run_id, f"RUN {run_id} stopped by the coordinator ({note or 'no reason'})")
        elif action in {"retry", "retry_strong", "resume_run"}:
            self._is_server_run(run_id)  # type: ignore[attr-defined]
        self.ap_write_status(run_id)
        return {"escalation_id": row["escalation_id"], "action": action, "run_id": run_id, "ok": True, **extra}

    def run_control(
        self, run_id: str, action: str, task_id: str | None = None, revision_id: str | None = None,
        kill: bool = False, then: str = "retry", note: str = "",
    ) -> dict[str, Any]:
        """Session-initiated control without a hold: kill_task | hold_revision | release_revision | discard_revision."""
        if action not in {"kill_task", "hold_revision", "release_revision", "discard_revision"}:
            raise _bad("action must be kill_task, hold_revision, release_revision or discard_revision")
        autopilot = self.ap_policy(run_id) is not None
        if not autopilot and not (action == "kill_task" and then == "retry"):
            # Holds and discards live in the autopilot escalation tables; a plain server run
            # only gets kill_task with retry (the dispatcher re-offers the task).
            raise _bad("run is not an autopilot run: only kill_task with then='retry' is available")
        dispatcher = self.dispatcher  # type: ignore[attr-defined]
        with self._ap_lock:
            if action == "kill_task":
                if not task_id:
                    raise _bad("kill_task needs task_id")
                if then not in {"retry", "hold"}:
                    raise _bad("then must be retry or hold")
                with self._database() as database:  # type: ignore[attr-defined]
                    row = database.execute(
                        "SELECT t.revision_id, t.stage FROM tasks t JOIN run_tasks rt ON rt.task_id = t.task_id "
                        "WHERE t.task_id = ? AND rt.run_id = ?", [task_id, run_id],
                    ).fetchone()
                if row is None:
                    raise _bad("unknown task for this run")
                if dispatcher is None or not dispatcher.kill_task(task_id, "killed_by_session"):
                    raise _bad("task is not run by the server dispatcher (host-dispatched? stop it in the session)")
                if not autopilot:
                    return {"run_id": run_id, "action": action, "task_id": task_id, "then": then, "ok": True}
                self._ap_emit(run_id, "task_killed", "revision", f"task killed by the coordinator: {row[1]} {task_id}"
                              + (f" ({note})" if note else ""),
                              {"revision_id": row[0], "task_id": task_id, "stage": row[1]}, [], "none")
                if then == "hold":
                    self._ap_manual_hold(run_id, row[0], note or "held after kill_task")
                return {"run_id": run_id, "action": action, "task_id": task_id, "then": then, "ok": True}
            if not revision_id:
                raise _bad(f"{action} needs revision_id")
            with self._database() as database:  # type: ignore[attr-defined]
                known = database.execute(
                    "SELECT 1 FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ? AND t.revision_id = ? LIMIT 1",
                    [run_id, revision_id],
                ).fetchone()
            if known is None:
                raise _bad("unknown revision for this run")
            if action == "discard_revision":
                return self._ap_discard_revision(run_id, revision_id, note)
            if action == "hold_revision":
                row = self._ap_manual_hold(run_id, revision_id, note or "held by the coordinator")
                killed: list[str] = []
                if kill and dispatcher is not None:
                    for worker in dispatcher.snapshot(run_id):
                        if worker["revision_id"] == revision_id and dispatcher.kill_task(worker["task_id"], "killed_by_session"):
                            killed.append(worker["task_id"])
                return {"run_id": run_id, "action": action, "revision_id": revision_id,
                        "escalation_id": row["escalation_id"], "killed": killed, "ok": True}
            with self._database() as database:  # type: ignore[attr-defined]
                rows = [r for r in self._ap_rows(database, run_id)
                        if r["revision_id"] == revision_id and r["kind"] == "manual_hold" and r["resolved_at"] is None]
                if not rows:
                    raise _bad("no open manual_hold on that revision (other holds: run_resolve)")
                database.execute(
                    "UPDATE tasks SET offered_at = NULL WHERE revision_id = ? AND state IN ('pending', 'retry_required')", [revision_id]
                )
                for r in rows:
                    database.execute(
                        "UPDATE run_escalations SET resolved_at = ?, resolution = 'released', note = ? WHERE escalation_id = ?",
                        [_now(), note or None, r["escalation_id"]],
                    )
            self._ap_reopen_done(run_id)
            self._ap_emit(run_id, "resolved", "revision", f"released: {revision_id}", rows[0], [], "none")
        self.ap_write_status(run_id)
        return {"run_id": run_id, "action": action, "revision_id": revision_id, "ok": True}

    def _ap_discard_revision(self, run_id: str, revision_id: str, note: str) -> dict[str, Any]:
        """Retire an unfinished revision so its publication can be re-run from scratch later.

        Status 'removed' (rows and artifacts kept), its pending/retry tasks aborted, a
        'discarded' comment. legacy_rerun then no longer counts it as a re-run in flight.
        Refused for a finalized revision (auto_finalize_done comment or a corpus row) and
        while one of its tasks runs; idempotent for an already removed revision."""
        dispatcher = self.dispatcher  # type: ignore[attr-defined]
        if dispatcher is not None and any(w["revision_id"] == revision_id for w in dispatcher.snapshot(run_id)):
            raise _bad("a worker of this revision is running: stop the run or kill_task first")
        in_corpus = False
        if self.settings.corpus_database.exists():  # type: ignore[attr-defined]
            with self._corpus()._read_connection() as con:  # type: ignore[attr-defined]
                if con.execute("SELECT 1 FROM information_schema.tables WHERE table_name = 'publication_revisions'").fetchone():
                    in_corpus = con.execute(
                        "SELECT 1 FROM publication_revisions WHERE revision_id = ?", [revision_id]).fetchone() is not None
        with self._database() as database:  # type: ignore[attr-defined]
            self._ensure_comments(database)  # type: ignore[attr-defined]
            status = ingest_store.revision_status_row(database, revision_id)
            target = self._revision_target(database, revision_id)  # type: ignore[attr-defined]
            kinds = {r[2] for r in ingest_store.comment_rows_of_revisions(database, [revision_id])}
            if status is None:
                raise _bad("unknown revision")
            if in_corpus or "auto_finalize_done" in kinds:
                raise _bad("revision is finalized (in the corpus); use legacy_rerun_undo instead")
            reply = {"run_id": run_id, "action": "discard_revision", "revision_id": revision_id,
                     "publication_id": target[0] if target else None, "was": status[0], "ok": True}
            if ingest_store.running_task_count_of_revision(database, revision_id):
                raise _bad("a task of this revision is running (claimed by a worker): stop the run or kill_task first")
            aborted = ingest_store.abort_open_tasks_of_revision(database, revision_id)
            if status[0] in {"removed", "not_a_paper"}:  # already excluded: only close tasks left open
                if aborted:
                    self._add_comment(  # type: ignore[attr-defined]
                        database, revision_id, "discarded", f"{aborted} open tasks of a {status[0]} revision aborted")
                return {**reply, "aborted_tasks": aborted, "note": f"already {status[0]}"}
            ingest_store.set_revision_status(database, revision_id, "removed")
            self._add_comment(  # type: ignore[attr-defined]
                database, revision_id, "discarded",
                f"discarded by the coordinator (was {status[0]}; {aborted} open tasks aborted): {note or 'no reason given'}")
        self._ap_emit(run_id, "discarded", "revision", f"discarded: {revision_id}" + (f" ({note})" if note else ""),
                      {"revision_id": revision_id}, [], "none")
        self.ap_write_status(run_id)
        return {**reply, "aborted_tasks": aborted}

    def _ap_manual_hold(self, run_id: str, revision_id: str, note: str) -> dict[str, Any]:
        with self._database() as database:  # type: ignore[attr-defined]
            for r in self._ap_rows(database, run_id):
                if r["revision_id"] == revision_id and r["kind"] == "manual_hold" and r["resolved_at"] is None:
                    return r
        return self._ap_escalate(run_id, "revision", "manual_hold", note, revision_id, wake="none",
                                 details={"note": note})

    def ap_active(self, run_id: str) -> bool:
        """Autopilot run that is neither paused nor done (open run-level `done` / pause escalation)."""
        with self._database() as database:  # type: ignore[attr-defined]
            esc = self._ap_rows(database, run_id)
        done = any(r["scope"] == "run" and r["kind"] == "done" and r["resolved_at"] is None for r in esc)
        return not done and self._ap_pause_row(esc) is None

    def ap_paused_now(self, run_id: str) -> bool:
        with self._database() as database:  # type: ignore[attr-defined]
            return self._ap_pause_row(self._ap_rows(database, run_id)) is not None

    def _ap_reopen_done(self, run_id: str) -> None:
        self._ap_awaiting_sent.pop(run_id, None)  # the awaiting-finalize hold may be reported again
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute(
                "UPDATE run_escalations SET resolved_at = ?, resolution = 'reopened' WHERE run_id = ? AND kind = 'done' AND resolved_at IS NULL",
                [_now(), run_id],
            )

    # ---- finalize authorization ---------------------------------------------------
    def run_authorize_finalize(self, run_id: str) -> dict[str, Any]:
        """Backup the corpus, then let the run auto-finalize. Asks permission (not pre-allowed)."""
        policy = self._ap_require(run_id)
        backup, note = self.ap_ensure_backup(run_id)
        if backup is None and note and not note.startswith("no corpus"):
            raise _bad(f"corpus backup failed, finalize not authorized: {note}")
        with self._ap_lock:
            with self._database() as database:  # type: ignore[attr-defined]
                self.ap_store_policy(database, run_id, {**policy, "auto_finalize": True})
                database.execute(
                    """UPDATE run_escalations SET resolved_at = ?, resolution = 'authorized'
                       WHERE run_id = ? AND kind = 'awaiting_finalize' AND resolved_at IS NULL""",
                    [_now(), run_id],
                )
            self._ap_reopen_done(run_id)
            self._ap_emit(run_id, "resolved", "run", f"finalize authorized, backup {backup or note}", None, [], "coalesce")
        self.ap_write_status(run_id)
        return {"run_id": run_id, "auto_finalize": True, "backup": backup, "backup_note": note}

    def ap_ensure_backup(self, run_id: str) -> tuple[str | None, str | None]:
        """One verified corpus backup per run; returns (path, note)."""
        with self._database() as database:  # type: ignore[attr-defined]
            row = database.execute("SELECT backup, backup_note FROM run_policy WHERE run_id = ?", [run_id]).fetchone()
        if row and row[0]:
            return row[0], row[1]
        path, note = self._ap_make_backup(run_id)
        with self._database() as database:  # type: ignore[attr-defined]
            database.execute("UPDATE run_policy SET backup = ?, backup_note = ? WHERE run_id = ?", [path, note, run_id])
        return path, note

    def _ap_make_backup(self, run_id: str) -> tuple[str | None, str | None]:
        """Back up the corpus before auto-finalize: checkpoint, copy under the corpus lock,
        compress with zstd and verify the round trip. Returns (backup path, note); the path is None on failure."""
        corpus = Path(self.settings.corpus_database)  # type: ignore[attr-defined]
        if not corpus.exists():
            return None, "no corpus yet: nothing to back up"
        directory = self.settings.data / "backups"  # type: ignore[attr-defined]
        directory.mkdir(parents=True, exist_ok=True)
        stamp = _now().strftime("%Y%m%dT%H%M%SZ")
        dest = directory / f"corpus-{stamp}-before-{run_id}.duckdb"
        lock_path = corpus.with_suffix(corpus.suffix + ".lock")
        compressed = Path(str(dest) + ".zst")
        keep = False
        try:
            with lock_path.open("a+") as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                try:
                    wal = Path(str(corpus) + ".wal")
                    checkpointed = True
                    try:
                        import duckdb

                        connection = duckdb.connect(str(corpus))
                        try:
                            connection.execute("CHECKPOINT")
                        finally:
                            connection.close()
                    except Exception:
                        checkpointed = False
                    if not checkpointed or wal.exists():  # fail closed: a wal means unflushed writes
                        return None, ("corpus WAL present after CHECKPOINT; backup not taken; "
                                      "retry when no other process holds the corpus")
                    shutil.copy2(corpus, dest)
                    if Path(str(dest) + ".wal").exists():
                        raise RuntimeError("unexpected WAL beside the backup copy")
                finally:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            digest = self._ap_sha(dest)
            zstd = shutil.which("zstd")
            if zstd is None:
                keep = True
                return str(dest), "zstd missing: backup kept uncompressed"
            subprocess.run([zstd, "-q", "-f", str(dest), "-o", str(compressed)], check=True)
            with tempfile.NamedTemporaryFile(dir=directory, suffix=".verify", delete=False) as handle:
                check = Path(handle.name)
            try:
                subprocess.run([zstd, "-d", "-q", "-f", str(compressed), "-o", str(check)], check=True)
                if self._ap_sha(check) != digest:
                    return None, "backup round-trip sha256 mismatch"
            finally:
                check.unlink(missing_ok=True)
            Path(str(compressed) + ".sha256").write_text(f"{digest}  {dest.name}\n", encoding="utf-8")
            dest.unlink()
            keep = True
            return str(compressed), None
        except Exception as exc:
            return None, f"backup failed: {type(exc).__name__}: {exc}"[:200]
        finally:
            if not keep:  # partial copies only; the corpus file is never touched
                for partial in (dest, Path(str(dest) + ".wal"), compressed, Path(str(compressed) + ".sha256")):
                    partial.unlink(missing_ok=True)

    @staticmethod
    def _ap_sha(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
        return digest.hexdigest()

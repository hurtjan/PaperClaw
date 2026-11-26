"""Attempts, settling, recovery, finalize and auto-finalize."""
from __future__ import annotations

from datetime import timedelta
import json
import os
import secrets
from typing import Any


from .artifacts import sha256
from . import ingest_store
from .dispatch import read_profile
from .service_common import software_version
from .task_rules import (
    ValidationError,
)
from .service_common import (
    LOCK_MARKERS,
    LOCK_RETRY_GATE_SECONDS,
    LOCK_RETRY_LIMIT,
    _ATTEMPT_COUNTED,
    _DECLINE_CODES,
    _FRONT_MATTER_NOT_COMPLETED,
    _LOG,
    _utcnow,
)


class FinalizeMixin:
    """IngestService part for task attempts and settling, stale-claim recovery, finalize and removal."""

    def remove_publication(
        self, publication_id: str, reason: str, dry_run: bool = True,
        repoint_to: str | None = None, backup: bool = True,
    ) -> dict[str, Any]:
        """Remove a mistakenly finalized publication from the corpus (destructive).

        After a real run the workflow revision is marked ``removed`` (so it is
        never re-finalized silently) and a ``finalize_outcomes`` row records it.
        """
        result = self._corpus().remove_publication(
            publication_id, reason, dry_run=dry_run, repoint_to=repoint_to, backup=backup
        )
        if not dry_run:
            with self._database() as database:
                ingest_store.set_revision_status(database, result["revision_id"], "removed")
                ingest_store.delete_finalize_outcome(database, result["revision_id"])
                ingest_store.insert_finalize_outcome(
                    database,
                    result["revision_id"],
                    "removed",
                    json.dumps({"publication_id": publication_id, "reason": reason, "repoint_to": repoint_to}),
                )
        return result

    def finalize_revision(
        self, revision_id: str, on_duplicate: str | None = None
    ) -> dict[str, Any]:
        """Publish an accepted ingest bundle into the separate corpus store.

        Commits the reference links from ``matches.json`` in the same corpus
        transaction. ``on_duplicate`` ('skip' or 'separate') resolves a paper
        that matched an already published one; without it that blocks.
        A skipped duplicate writes nothing to the corpus and is recorded in the
        workflow ``finalize_outcomes`` table (revision status is unchanged, so
        a later call with 'separate' can still publish it).
        """
        self._refuse_superseded(revision_id)
        with self._database() as database:
            row = self._revision_target(database, revision_id)  # type: ignore[attr-defined]
            archived = ingest_store.archived_row(database, revision_id) if row is None else None
        if archived is not None:
            if archived[0] != "published":
                raise ValidationError(f"revision {revision_id} is archived ({archived[0]}); it cannot be finalized")
            return {
                "publication_id": archived[1], "state": "already_finalized", "revision_id": revision_id,
                "ingestion_state": "archived", "publication_state": "already_finalized",
            }
        extra: dict[str, Any] = {}
        if row and row[0]:
            # Step 5b target mode: duplicates with other pubs raise; never forced to 'separate'.
            extra["target_publication_id"] = row[0]
            if on_duplicate == "separate":
                raise ValidationError("a legacy re-run revision cannot be finalized as a separate publication")
        result = self._corpus().finalize_revision(
            workflow_db=self.settings.database,
            artifact_root=self.settings.artifacts,
            revision_id=revision_id,
            on_duplicate=on_duplicate,
            provenance_extra=self._provenance(revision_id),
            **extra,
        )
        if result["state"] == "skipped_duplicate":
            with self._database() as database:
                ingest_store.delete_finalize_outcome(database, revision_id)
                ingest_store.insert_finalize_outcome(
                    database,
                    revision_id,
                    "skipped_duplicate",
                    json.dumps({"duplicate_of": result["duplicate_of"]}),
                )
        hold_close: dict[str, Any] = {}
        if result["state"] != "skipped_duplicate":
            try:  # manual path only; the corpus commit is done, so never raise from here
                self._close_holds_on_finalize(revision_id)
            except Exception as exc:
                _LOG.warning("closing holds of %s after finalize failed: %s", revision_id, exc)
                hold_close["hold_close_error"] = f"{type(exc).__name__}: {exc}"
        archived = self._archive_source(revision_id)
        if result["state"] != "skipped_duplicate":
            try:  # the corpus has everything now; a failed cleanup must not fail the finalize
                self._save_state_at_finalize(revision_id)  # the rows go to the paper's folder first
                with self._database() as database:
                    ingest_store.slim_finalized_revision(database, revision_id)
            except Exception as exc:
                _LOG.warning("cleanup of %s after finalize failed: %s", revision_id, exc)
                hold_close["cleanup_error"] = f"{type(exc).__name__}: {exc}"
        return {
            **result,
            **hold_close,
            "revision_id": revision_id,
            "ingestion_state": "completed",
            "publication_state": result["state"],
            "source_archive": archived,
        }

    def _provenance(self, revision_id: str) -> dict[str, Any]:
        """Where the revision came from, for the corpus: source file, run, software version,
        per stage the attempts, prompt hashes and worker profiles, and the model each profile names."""
        with self._database() as database:
            head, tasks = ingest_store.provenance_rows(database, revision_id)
        if head is None:
            return {}
        stages: dict[str, dict[str, Any]] = {}
        for stage, state, attempts, prompt_hash, profile in tasks:
            entry = stages.setdefault(
                self._stage_kind(stage),
                {"tasks": 0, "attempts": 0, "states": {}, "prompt_sha256": [], "workers": {}},
            )
            entry["tasks"] += 1
            entry["attempts"] += int(attempts or 0)
            entry["states"][state] = entry["states"].get(state, 0) + 1
            if prompt_hash and prompt_hash not in entry["prompt_sha256"]:
                entry["prompt_sha256"].append(prompt_hash)
            if profile:
                entry["workers"][profile] = entry["workers"].get(profile, 0) + 1
        models = {}
        for profile in sorted({name for entry in stages.values() for name in entry["workers"]}):
            meta = read_profile(profile, self.settings.root)[0]
            models[profile] = {"model": meta.get("model"), "effort": meta.get("effort")}
        return {
            "source": {
                "sha256": head[0], "name": head[1], "bytes": head[2],
                "extractor": head[3], "extractor_version": head[4], "pages": head[5],
            },
            "run_id": head[6],
            "software": software_version(),
            "stages": stages,
            "models": models,
        }

    def _close_holds_on_finalize(self, revision_id: str) -> None:
        """A published revision no longer counts as held in its autopilot run: resolve its open
        escalations ('finalized_manually') and mark it finalized for run_status. Run DB only."""
        with self._database() as database:
            open_ = ingest_store.open_revision_escalations(database, revision_id)
            if not open_:
                return
            ingest_store.resolve_revision_escalations(database, _utcnow(), revision_id)
            self._add_comment(database, revision_id, "auto_finalize_done", "finalized manually: published")

    def _archive_source(self, revision_id: str) -> dict[str, Any]:
        """Move a finalized revision's inbox file to processed/<source_id>_<name>.

        Runs after the corpus commit, so it never fails finalization: an inbox
        file that is gone or no longer matches the imported bytes stays put.
        """
        with self._database() as database:
            row = ingest_store.source_of_revision(database, revision_id)
            if row is None:
                return {"state": "unknown_source"}
            source_id, digest, name, archived = row
            if archived is not None:
                return {"state": "already_archived", "path": archived}
            source = self.settings.inbox / name
            if source.is_symlink() or not source.is_file():
                return {"state": "not_in_inbox", "source_name": name}
            content = source.read_bytes()
            if sha256(content) != digest:
                return {"state": "inbox_file_changed", "source_name": name}
            self.settings.processed.mkdir(parents=True, exist_ok=True)
            target = self.settings.processed / f"{source_id}_{name}"
            if target.exists():
                if target.is_symlink() or not target.is_file() or target.read_bytes() != content:
                    return {"state": "target_exists", "path": str(target.relative_to(self.settings.root))}
                source.unlink()
            else:
                os.rename(source, target)
            meta = source.with_name(source.name + ".meta.json")
            if meta.is_file() and not meta.is_symlink():
                try:
                    os.rename(meta, target.with_name(target.name + ".meta.json"))
                except OSError:
                    pass
            relative = str(target.relative_to(self.settings.root))
            ingest_store.mark_source_archived(database, relative, _utcnow(), source_id)
        return {"state": "archived", "path": relative}

    def _end_attempt(
        self,
        database: Any,
        task_id: str,
        attempts: int,
        maximum: int,
        outcome: str,
        code: str,
        reason: str,
    ) -> tuple[str, int]:
        """End the current claim as a used attempt; return (state, attempt).

        Same bookkeeping as a rejected submission: the attempt is counted,
        the task becomes retry_required (aborted on the last attempt) and the
        claim, lease and offer are cleared so the old token is stale.
        """
        marker = ingest_store.offered_marker(database, task_id)
        counted = bool(marker and marker[0] == _ATTEMPT_COUNTED)
        attempt = attempts if counted else attempts + 1
        state = "aborted" if attempt >= maximum else "retry_required"
        ingest_store.clear_claim_with_attempts(database, attempt, state, task_id)
        if not counted:
            self._record_submission(
                database,
                task_id,
                attempt,
                reason,
                outcome,
                [{"code": code, "reason": reason}],
            )
        return state, attempt

    def _decline_task(
        self,
        database: Any,
        task_id: str,
        revision_id: str,
        kind: str,
        attempts: int,
        maximum: int,
        decline: Any,
    ) -> dict[str, Any]:
        """Handle a worker's decline (not_a_paper or cannot_complete): a second not_a_paper excludes
        the revision, otherwise the attempt ends; returns the reply telling the worker to stop."""
        if (
            not isinstance(decline, dict)
            or set(decline) - {"code", "reason"}
            or decline.get("code") not in _DECLINE_CODES
            or not isinstance(decline.get("reason"), str)
            or not decline["reason"].strip()
        ):
            raise ValidationError(
                "decline must be {code, reason} with code not_a_paper or cannot_complete and a nonempty reason"
            )
        code = decline["code"]
        reason = decline["reason"].strip()[:1000]
        if code == "not_a_paper" and kind != "structure":
            raise ValidationError(
                "not_a_paper may only be declined on the structure stage; use cannot_complete"
            )
        outcome = f"declined_{code}"
        previous = ingest_store.last_submission_outcome(database, task_id)
        if code == "not_a_paper" and previous is not None and previous[0] == outcome:
            # A second independent worker agrees: exclude the revision.
            attempt = attempts + 1
            ingest_store.exclude_task_counting_attempt(database, attempt, task_id)
            self._record_submission(
                database, task_id, attempt, reason, outcome,
                [{"code": code, "reason": reason}],
            )
            ingest_store.exclude_open_tasks_of_revision(database, revision_id, task_id)
            ingest_store.set_revision_status(database, revision_id, "not_a_paper")
            state = "excluded"
        else:
            state, attempt = self._end_attempt(
                database, task_id, attempts, maximum, outcome, code, reason
            )
            if kind == "front_matter":
                # Front matter is optional: a declined authors task is closed now
                # rather than retried, so it cannot hold the revision.
                state = self._settle_front_matter(database, task_id)
        return {
            "outcome": state,
            "declined": code,
            "attempt": attempt,
            "remaining_attempts": max(maximum - attempt, 0),
            "next": {
                "action": "stop_declined",
                "instructions": "Your decline is recorded and your claim is released. Stop; another worker may be given the task.",
                "claim_token_invalidated": True,
            },
        }

    def _settle_front_matter(self, database: Any, task_id: str) -> str:
        """Close an abandoned front_matter task as accepted_with_warnings with no
        author records, then complete the revision if it was only waiting on it.

        The paper keeps its cleaned structure names; the issue code
        ``front_matter_not_completed`` is listed in the manifest. Returns the
        task's state afterwards (unchanged for a task that is not front matter).
        """
        row = ingest_store.front_matter_task_row(database, task_id)
        if row is None or row[1] in {"accepted", "accepted_with_warnings"}:
            return row[1] if row is not None else ""
        revision_id, _, issues, warning_count = row
        merged = [
            *(json.loads(issues) if issues else []),
            {
                "stage": "front_matter",
                "phase": "main",
                "code": _FRONT_MATTER_NOT_COMPLETED,
                "units": [],
                "resolution": "stage_skipped",
            },
        ]
        ingest_store.close_front_matter_task(
            database, (warning_count or 0) + 1, json.dumps(merged), task_id
        )
        self._complete_revision(database, revision_id)
        return "accepted_with_warnings"

    def _not_a_paper_reason(self, database: Any, revision_id: str) -> str | None:
        row = ingest_store.not_a_paper_reason_row(database, revision_id)
        return row[0] if row else None

    def _recover(self, database: Any, run_id: str) -> list[str]:
        rows = ingest_store.expired_running_tasks(database, run_id, _utcnow())
        for task_id, attempts, maximum, claimed in rows:
            if claimed:
                # A live claim whose lease ran out: the worker died or stopped
                # silently. Count the attempt so this cannot repeat forever.
                self._end_attempt(
                    database,
                    task_id,
                    attempts,
                    maximum,
                    "released_on_report",
                    "lease_expired",
                    "lease expired without a submission",
                )
                continue
            state = (
                "aborted"
                if attempts >= maximum
                else "retry_required"
                if attempts
                else "pending"
            )
            ingest_store.clear_claim_with_state(database, state, task_id)
        ingest_store.unblock_ready_dependents(database)
        abandoned = ingest_store.aborted_front_matter_tasks(database, run_id)
        for (task_id,) in abandoned:
            self._settle_front_matter(database, task_id)
        return [row[0] for row in rows]

    def _reopen_revision(
        self, database: Any, run_id: str, revision_id: str
    ) -> None:
        """Put an excluded not_a_paper revision back into the run (user's call)."""
        row = ingest_store.revision_status_in_run(database, revision_id, run_id)
        if row is None or row[0] != "not_a_paper":
            raise ValidationError(
                "reopen_revision must name a not_a_paper revision of this run"
            )
        for (task_id,) in ingest_store.excluded_tasks_of_revision(database, revision_id):
            ingest_store.reopen_task(database, task_id)
            self._record_submission(database, task_id, 0, "", "reopened", [])
        ingest_store.set_revision_status(database, revision_id, "processing")

    # ---- failed-task settling, revision comments, auto-finalize ----------
    @staticmethod
    def _ensure_comments(database: Any) -> None:
        ingest_store.ensure_comments_table(database)

    def _add_comment(
        self,
        database: Any,
        revision_id: str,
        kind: str,
        comment: str,
        task_id: str | None = None,
    ) -> None:
        self._ensure_comments(database)
        ingest_store.insert_comment(
            database, self._identifier("cmt"), revision_id, task_id, kind, comment[:1000]
        )

    def _settle_exhausted(self, run_id: str) -> list[str]:
        """Accept every exhausted (aborted) task of the run in degraded form.

        A failed, declined (cannot_complete) or lease-exhausted task must not
        hold its revision: the stage is accepted with the best usable result
        (see _degrade), a ``failed: <reason>`` comment is stored on the
        revision and the revision then reaches ready-to-finalize."""
        with self._database() as database:
            rows = ingest_store.aborted_tasks_of_run(database, run_id)
            plans = []
            for task_id, revision_id, stage, maximum in rows:
                last = ingest_store.last_submission_diagnostics(database, task_id)
                if last is not None and last[0] == "settle_failed":
                    continue
                reason = "max attempts exhausted"
                if last is not None and last[1]:
                    items = json.loads(last[1]) if isinstance(last[1], str) else last[1]
                    if items:
                        first = items[0]
                        reason = ": ".join(
                            str(first[k]) for k in ("code", "reason") if first.get(k)
                        ) or reason
                token = secrets.token_urlsafe(32)
                ingest_store.lease_for_settling(
                    database,
                    maximum - 1,
                    token,
                    _utcnow(),
                    _utcnow() + timedelta(seconds=300),
                    task_id,
                )
                plans.append((task_id, revision_id, stage, token, reason))
        settled = []
        for task_id, revision_id, stage, token, reason in plans:
            try:
                self.submit_task(task_id, "", token, failure_reason=reason)
            except Exception as exc:  # leave the task visibly exhausted
                reason = f"{reason} (settle error {type(exc).__name__})"
            with self._database() as database:
                state = ingest_store.task_state(database, task_id)
                if state in {"accepted", "accepted_with_warnings", "pending"}:
                    self._add_comment(
                        database, revision_id, "failed", f"failed: {reason}", task_id
                    )
                    settled.append(task_id)
                else:
                    ingest_store.abort_exhausted_task(database, task_id)
                    self._record_submission(
                        database, task_id, self._attempts(database, task_id),
                        reason, "settle_failed", [{"code": "settle_failed", "reason": reason}],
                    )
        return settled

    @staticmethod
    def _attempts(database: Any, task_id: str) -> int:
        return ingest_store.task_attempts(database, task_id)

    def _settle_pass(self, run_id: str) -> bool:
        """Settle exhausted tasks, unblock dependants, auto-finalize; True if anything changed."""
        settled = self._settle_exhausted(run_id)
        if settled:
            with self._database() as database:
                self._recover(database, run_id)
        finalized = self._auto_finalize(run_id)
        return bool(settled or finalized)

    def _auto_finalize(self, run_id: str) -> list[dict[str, Any]]:
        """Finalize ready revisions of the run (PAPERCLAW_AUTO_FINALIZE); failures
        become revision comments. Uses the normal finalize_revision path."""
        policy = self.ap_policy(run_id)
        if policy is not None:
            # Autopilot: only after run_authorize_finalize (backup done there); never while paused.
            if not policy.get("auto_finalize") or self.ap_paused_now(run_id):
                return []
        elif not self.settings.auto_finalize:
            return []
        with self._database() as database:
            self._ensure_comments(database)
            ready = ingest_store.revisions_ready_to_auto_finalize(database, run_id)
            if policy is not None:
                ready = [r for r in ready if not self.ap_is_held(database, run_id, r)]
        results = []
        for revision_id in ready:
            try:
                result = self._auto_finalize_one(revision_id, policy)
            except Exception:  # one revision's error must not abort the pass for the others
                _LOG.exception("auto-finalize pass failed for %s (run %s)", revision_id, run_id)
                continue
            if result is not None:
                results.append(result)
        return results

    def _auto_finalize_one(
        self, revision_id: str, policy: dict[str, Any] | None
    ) -> dict[str, str] | None:
        """Auto-finalize one revision; its result row, or None when nothing is recorded
        (lock deferral still cooling down, or a fresh lock deferral)."""
        # No connection may be open across finalize_revision: it takes the project lock itself.
        with self._database() as database:
            if ingest_store.recent_finalize_deferrals(
                database, revision_id, float(LOCK_RETRY_GATE_SECONDS)
            ):
                return None  # lock deferral still cooling down; other callers cannot advance the counter
            reason, review_notes = self._review_verdict(database, revision_id, policy)
            if reason is not None:
                # Held for a human: stays ready_to_finalize for manual finalize.
                self._add_comment(
                    database, revision_id, "needs_review", f"needs_review: {reason}"
                )
                return {"revision_id": revision_id, "result": "needs_review"}
            for text_note in review_notes:
                self._add_comment(database, revision_id, "note", text_note)
            for stage_name in self._skipped_stages(database, revision_id):
                self._add_comment(
                    database, revision_id, "note", f"note: stage {stage_name} skipped"
                )
        try:
            outcome = self.finalize_revision(revision_id)
        except Exception as exc:
            with self._database() as database:
                return self._record_finalize_error(database, revision_id, exc)
        with self._database() as database:
            return self._record_finalize_result(
                database, revision_id, "auto_finalize_done",
                f"auto-finalized: {outcome.get('publication_state')}",
            )

    def _record_finalize_error(
        self, database: Any, revision_id: str, exc: Exception
    ) -> dict[str, str] | None:
        message = str(exc)
        if "is a duplicate of" in message:
            self._add_comment(database, revision_id, "needs_review", "needs_review: duplicate")
            return {"revision_id": revision_id, "result": "needs_review"}
        if any(m in message for m in LOCK_MARKERS):
            # corpus lock held by another process: leave the revision ready_to_finalize and let
            # the next tick retry (the tick interval is the backoff). The counter is the number
            # of open finalize_deferred comments on the revision (durable, reset by renaming).
            n = ingest_store.finalize_deferral_count(database, revision_id) + 1
            if n < LOCK_RETRY_LIMIT:
                self._add_comment(
                    database, revision_id, "finalize_deferred",
                    f"auto_finalize_deferred: lock (attempt {n}/{LOCK_RETRY_LIMIT})",
                )
                return None
        return self._record_finalize_result(
            database, revision_id, "auto_finalize_failed",
            f"failed: auto-finalize: {type(exc).__name__}: {exc}",
        )

    def _record_finalize_result(
        self, database: Any, revision_id: str, kind: str, text: str
    ) -> dict[str, str]:
        ingest_store.close_finalize_deferrals(database, revision_id)
        self._add_comment(database, revision_id, kind, text)
        return {"revision_id": revision_id, "result": kind}

    @staticmethod
    def _skipped_stages(database: Any, revision_id: str) -> list[str]:
        """Stages of the revision closed with a `stage_skipped` resolution."""
        found: list[str] = []
        for (value,) in ingest_store.issue_values_of_revision(database, revision_id):
            items = json.loads(value) if isinstance(value, str) else value
            for item in items or []:
                if isinstance(item, dict) and item.get("resolution") == "stage_skipped":
                    name = str(item.get("stage") or "?")
                    if name not in found:
                        found.append(name)
        return found

    def _review_verdict(
        self, database: Any, revision_id: str, policy: dict[str, Any] | None
    ) -> tuple[str | None, list[str]]:
        """(hold reason or None, notes to list when the revision finalizes anyway).
        A self match on the revision's own target is a confirmation, never a hold. Probable
        forward links hold unless policy hold_probable_links is false (legacy re-runs);
        policy None (non-autopilot) holds."""
        matches = self._match_review(database, revision_id)
        if matches is None:
            return None, []
        row = self._revision_target(database, revision_id)  # type: ignore[attr-defined]
        target = row[0] if row else None
        own = matches["self"] or {}
        notes: list[str] = []
        if own.get("decision") == "match":
            if target is None or own.get("target_id") != target:
                suffix = f" (target {target})" if target else ""
                return f"self_match {own.get('target_id')}{suffix}", []
            if own.get("confidence") == "probable":
                notes.append(
                    f"note: self match on target probable ({own.get('origin')}, {own.get('score')})"
                )
        elif target is not None:
            notes.append(f"note: self match none (target {target})")
        probable = matches["probable"]
        if probable:
            if policy is None or policy.get("hold_probable_links", True):
                return "probable_match", []
            shown = ", ".join(
                f"{p['item_id']}\u2192{p['target_id']} ({p['score']})" for p in probable[:5]
            )
            more = f", +{len(probable) - 5} more" if len(probable) > 5 else ""
            notes.append(f"note: probable links: {shown}{more}")
        return None, notes

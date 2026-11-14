"""Identity review runs over corpus targets."""
from __future__ import annotations

import json
from typing import Any


from .artifacts import sha256
from . import ingest_store, matching
from .corpus import schema_version
from .structure import own_identifiers_for
from .task_rules import (
    ValidationError,
)
from .worker_replies import (
    _compact_diagnostics,
    _worker_diagnostics,
)
from .service_common import (
    _ATTEMPT_COUNTED,
    _IDENTITY_SHARD,
    _LOG,
    _MAX_ATTEMPTS,
)


class IdentityReviewMixin:
    """IngestService part for forward-reference matching targets and identity-review runs and tasks."""

    # ------------------------------------------------------------------
    # Forward reference matching (link-only)
    # ------------------------------------------------------------------

    def _corpus_targets(
        self, probes: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], set[str]]:
        """Blocked corpus targets plus the revisions already published there.

        A missing corpus or a v1 corpus (no link tables) yields no candidates;
        a locked corpus raises the duckdb error for the caller to defer.
        """
        store = self._corpus()
        try:
            with store._read_connection() as connection:
                if schema_version(connection) < 2:
                    _LOG.warning(
                        "corpus %s has no link tables (schema < 2); matching "
                        "finds no corpus candidates",
                        store.path,
                    )
                    return [], set()
                targets = matching.fetch_corpus_targets(connection, probes)
                published = {
                    row[0]
                    for row in connection.execute(
                        "SELECT revision_id FROM publication_revisions"
                    ).fetchall()
                }
        except FileNotFoundError:
            return [], set()
        return targets, published

    def _run_targets(
        self, database: Any, revision_id: str, published: set[str]
    ) -> list[dict[str, Any]]:
        """Other, unpublished revisions whose structure is accepted: ``rev:<id>``."""
        targets: list[dict[str, Any]] = []
        for (other,) in ingest_store.other_revision_ids(database, revision_id):
            if other in published:
                continue
            path = self.store.revision_path(other, "structure.records.json")
            if not path.is_file():
                continue
            record = matching.metadata_record(
                self._with_own_identifiers(
                    other, json.loads(path.read_text(encoding="utf-8"))
                ),
                target_id=f"rev:{other}",
            )
            if record is not None:
                targets.append(record)
        return targets

    def _with_own_identifiers(
        self, revision_id: str, structure: dict[str, Any]
    ) -> dict[str, Any]:
        """The structure with ``metadata.identifiers`` filled from the front
        matter of ``normalized.txt`` when the artifact predates that field
        (read-only; the write-once artifact is not touched)."""
        path = self.store.revision_path(revision_id, "normalized.txt")
        text = path.read_text(encoding="utf-8") if path.is_file() else None
        found, _ = own_identifiers_for(structure, text)
        return {**structure, "metadata": {**(structure.get("metadata") or {}), "identifiers": found}}

    # ------------------------------------------------------------------
    # identity review (maintenance run; link-only, corpus written by apply)
    # ------------------------------------------------------------------

    @staticmethod
    def _json_value(value: Any) -> Any:
        return json.loads(value) if isinstance(value, str) else value

    @staticmethod
    def _identity_key(side: Any) -> str:
        return str(side.get("key")) if isinstance(side, dict) else str(side)

    @staticmethod
    def _identity_report(items: list[dict[str, Any]]) -> dict[str, Any]:
        """Band/queue/route/flag counts of the collected candidate pairs."""
        from collections import Counter

        flags = Counter(flag for item in items for flag in item.get("flags") or ())
        llm = sum(1 for item in items if item["queue"] == "llm")
        return {
            "pairs": len(items),
            "queues": dict(Counter(item["queue"] for item in items)),
            "bands": dict(Counter(item["band"] for item in items)),
            "routes": dict(Counter(item["route"] for item in items)),
            "flags": dict(flags),
            "escalate_if_not_same": sum(1 for i in items if i.get("escalate_if_not_same")),
            "high_impact": sum(1 for i in items if i.get("high_impact")),
            "llm_tasks": -(-llm // _IDENTITY_SHARD),
        }

    def _store_identity_candidate(
        self, database: Any, revision_id: str, item: dict[str, Any]
    ) -> None:
        """Candidate pair plus, for the auto queue, its automatic decision."""
        a, b = item["a"], item["b"]
        ingest_store.insert_identity_candidate(
            database,
            [
                revision_id, item["pair_id"], self._identity_key(a), self._identity_key(b),
                item["route"], item["band"], item["queue"],
                json.dumps(item.get("features") or {}, default=str),
                json.dumps(list(item.get("flags") or ())),
                json.dumps({"a": a, "b": b} if isinstance(a, dict) else {}, default=str),
                json.dumps(list(item.get("high_impact") or ())),
                bool(item.get("escalate_if_not_same")),
            ],
        )
        auto = item.get("auto_decision")
        if item["queue"] == "auto" and auto:
            ingest_store.store_identity_decision(
                database, revision_id, item["pair_id"], auto["decision"],
                auto.get("confidence"), auto.get("reason"), "auto",
            )

    def _create_identity_run(
        self, items: list[dict[str, Any]], policy: Any
    ) -> tuple[str, str]:
        """Maintenance run with a fake source and revision, the candidates and
        automatic decisions, and one task per _IDENTITY_SHARD llm-queue pairs."""
        from . import identity_review as ir

        token = self._identifier("im")[3:]
        run_id = "run_" + token
        revision_id = "rev_maint_identity_" + token
        prompt_sha = sha256(self._prompt("identity_review").encode())
        llm = [item for item in items if item["queue"] == "llm"]
        shards = [
            ir.build_payload(llm[first : first + _IDENTITY_SHARD], with_text=False)[1]
            for first in range(0, len(llm), _IDENTITY_SHARD)
        ]
        with self._database() as database:
            source_id = "src_maint_identity_" + token
            ingest_store.insert_source(
                database, source_id, sha256(revision_id.encode()), "identity-review", 0
            )
            ingest_store.insert_revision(
                database, revision_id, source_id, run_id, "identity_review", "1", 0,
                "maintenance",
            )
            ingest_store.insert_scan_complete_run(database, run_id)
            if policy is not None:
                self.ap_store_policy(database, run_id, policy)
            for item in items:
                self._store_identity_candidate(database, revision_id, item)
            for number, handles in enumerate(shards, 1):
                stage = f"identity_review:{number:04d}"
                task_id = self._task_id(database)
                ingest_store.insert_identity_task(
                    database, task_id, revision_id, stage, _MAX_ATTEMPTS, prompt_sha
                )
                ingest_store.link_task_to_run(database, run_id, task_id)
                for ordinal, (handle, pair_id) in enumerate(handles.items()):
                    ingest_store.insert_identity_assignment(
                        database, revision_id, stage, pair_id, handle, ordinal
                    )
        return run_id, revision_id

    def identity_review(
        self, dry_run: bool = True, dispatch: str = "host", autopilot: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Dry run: band/queue report, writes nothing. Otherwise start the
        maintenance run: store candidates and auto decisions, one task per
        20 llm-queue pairs."""
        from . import identity_review as ir

        policy = self._ap_policy_arg(autopilot, dispatch) if not dry_run else None
        if not self.settings.corpus_database.exists():
            raise ValidationError("no corpus database")
        with self._corpus()._read_connection() as connection:
            items = list(ir.collect_candidates(connection))
        report = self._identity_report(items)
        if dry_run:
            report["dry_run"] = True
            return report
        if not items:
            return {**report, "run_id": None, "next": "nothing to review"}
        run_id, revision_id = self._create_identity_run(items, policy)
        reply: dict[str, Any] = {
            **report,
            "run_id": run_id,
            "revision_id": revision_id,
            "batch_id": "identity_" + run_id,
        }
        if dispatch == "server":
            self.register_server_run(run_id)
            reply["next"] = (
                "poll ingest_continue(run_id, [], wait_seconds=90) until done; "
                "then review_detail(revision_id, view='identity'), identity_review_decide, "
                "identity_review_apply(run_id)"
            )
            if policy is not None:
                reply = self.ap_reply(reply, run_id)
        else:
            self.set_run_mode(run_id, "host")
            reply["next"] = "host dispatch: ingest_status(run_id) lists ready tasks (stage identity_review)"
        return reply

    def _identity_pairs(
        self, database: Any, revision_id: str, stage: str | None = None
    ) -> list[dict[str, Any]]:
        """Stored candidates as pair dicts (a/b sides, features, flags); a stage
        restricts to that shard in handle order and adds ``handle``."""
        if stage is None:
            rows = ingest_store.identity_candidate_rows(database, revision_id)
        else:
            rows = ingest_store.identity_shard_rows(database, revision_id, stage)
        pairs = []
        for (pair_id, a, b, route, band, queue, features, flags, sides, impact, escalate, handle) in rows:
            sides = self._json_value(sides) or {}
            pairs.append(
                {
                    "pair_id": pair_id, "key_a": a, "key_b": b, "route": route, "band": band,
                    "queue": queue, "features": self._json_value(features) or {},
                    "flags": self._json_value(flags) or [], "high_impact": self._json_value(impact) or [],
                    "escalate_if_not_same": bool(escalate), "handle": handle,
                    "a": sides.get("a") or {"key": a}, "b": sides.get("b") or {"key": b},
                }
            )
        return pairs

    @staticmethod
    def _identity_diagnostics(diagnostics: list[dict[str, Any]], *, can_retry: bool) -> list[dict[str, Any]]:
        """Worker-facing diagnostics for decision lines. Their units are pair handles (or a line label), not
        L<n> line numbers, so the shared line-run grouping cannot take them; each unit is listed on its own."""
        rows = _worker_diagnostics(diagnostics, [], can_retry=can_retry, decision_lines=True)
        for row in rows:
            if "line" in row:
                row["at"] = row.pop("line")
        return _compact_diagnostics(rows)

    def _identity_get_task(
        self, database: Any, task_id: str, task: dict[str, Any], reopened: bool
    ) -> dict[str, Any]:
        from . import identity_review as ir

        stage = task["stage"]
        pairs = self._identity_pairs(database, task["revision_id"], stage)
        text, _ = ir.build_payload(pairs, with_text=True)
        previous = self._previous_diagnostics(database, task_id)
        result: dict[str, Any] = {
            "task_id": task_id,
            "stage": "identity_review",
            "attempt": task["attempts"] + 1,
            "max_attempts": task["max_attempts"],
            **self._claim(database, task_id, task, reopened, text),
            "instructions": self._prompt(stage),
            "response_format": "decision_lines",
            "handles": [p["handle"] for p in pairs],
            "assignment": text,
            "next": {"action": "submit_decision_lines"},
        }
        if previous is not None:
            result["previous_attempt"] = {
                "diagnostics": self._identity_diagnostics(previous, can_retry=True)
            }
        return result

    def _identity_submit(
        self,
        database: Any,
        task_id: str,
        revision_id: str,
        stage: str,
        attempts: int,
        maximum: int,
        content: str,
        failure_reason: str | None,
    ) -> dict[str, Any]:
        """Validate an identity-review submission and store one decision per offered pair; on
        rejection ask for a retry, after the last attempt keep valid decisions (others unsure)
        and accept with warnings."""
        from . import identity_review as ir

        attempt = attempts + 1
        pairs = self._identity_pairs(database, revision_id, stage)
        offered = {p["handle"]: p for p in pairs}
        decisions, rejections = ir.validate_decisions(content, offered)
        diagnostics = [item.as_dict() for item in rejections]
        if failure_reason is not None:
            decisions = {}
            diagnostics = [{"code": "task_failed", "units": [], "reason": failure_reason[:500]}]
        degraded = False
        if diagnostics:
            if attempt < maximum:
                ingest_store.record_identity_retry(
                    database, attempt, content, _ATTEMPT_COUNTED, task_id
                )
                self._record_submission(database, task_id, attempt, content, "retry_required", diagnostics)
                return {
                    "outcome": "retry_required",
                    "attempt": attempt,
                    "remaining_attempts": maximum - attempt,
                    "diagnostics": self._identity_diagnostics(diagnostics, can_retry=True),
                    "confirmable": False,
                    "next": {
                        "action": "resubmit_fragments",
                        "instruction": "Resubmit the complete set of decision lines with the same claim_token; do not call get_task.",
                        "next_call": None,
                        "claim_token_invalidated": False,
                    },
                }
            degraded = True
            keep, _ = ir.validate_decisions(content, offered, require_coverage=False)
            decisions = keep if failure_reason is None else {}
        for pair in pairs:
            handle = pair["handle"]
            kept = decisions.get(handle)
            if kept is None:
                record = ("unsure", None, None, "degraded")
            else:
                record = (kept["decision"], kept["confidence"], kept["reason"], "worker")
            ingest_store.store_identity_decision(
                database, revision_id, pair["pair_id"], *record, protect_manual=True
            )
        state = "accepted_with_warnings" if degraded else "accepted"
        ingest_store.accept_identity_task(
            database, attempt, state, content, 1 if degraded else 0, task_id
        )
        self._record_submission(database, task_id, attempt, content, state, diagnostics if degraded else [])
        return {
            "outcome": state,
            "artifact": None,
            "warnings": self._identity_diagnostics(diagnostics, can_retry=False) if degraded else [],
            "next": {"action": "report_accepted", "next_call": None, "claim_token_invalidated": True},
        }

    def _identity_revision(self, database: Any, run_id: str) -> str:
        row = ingest_store.maintenance_revision_of_run(database, run_id)
        if row is None:
            raise ValidationError("unknown identity review run_id")
        return row[0]

    def identity_review_decide(
        self, pair_id: str, decision: str, confidence: str | None = None,
        reason: str | None = None, run_id: str | None = None,
    ) -> dict[str, Any]:
        """Manual decision for one pair of the (latest or given) identity run."""
        from . import identity_review as ir

        if decision not in {"same", "different", "unsure"}:
            raise ValidationError("decision must be same, different or unsure")
        if decision == "same":
            if confidence not in {None, *ir.SAME_CONFIDENCES}:
                raise ValidationError("confidence must be exact or probable")
            reason = None
        elif decision == "different":
            if reason not in {None, *ir.DIFFERENT_REASONS}:
                raise ValidationError("reason must be one of " + "|".join(ir.DIFFERENT_REASONS))
            confidence = None
        else:
            confidence = reason = None
        with self._database() as database:
            rows = ingest_store.identity_revision_of_pair(database, pair_id, run_id)
            if not rows:
                raise ValidationError("unknown pair_id")
            revision_id = rows[0][0]
            ingest_store.store_identity_decision(
                database, revision_id, pair_id, decision, confidence, reason, "manual"
            )
        return {"pair_id": pair_id, "decision": decision, "origin": "manual"}

    def _identity_records(self, database: Any, revision_id: str) -> tuple[list[dict[str, Any]], list[str]]:
        """Decision records for apply plus the llm pairs still undecided."""
        decided = ingest_store.identity_decisions(database, revision_id)
        records: list[dict[str, Any]] = []
        undecided: list[str] = []
        for pair in self._identity_pairs(database, revision_id):
            found = decided.get(pair["pair_id"])
            decision, confidence, reason, origin = found if found else (None, None, None, None)
            if origin != "manual":
                if pair["queue"] == "llm" and found is None:
                    undecided.append(pair["pair_id"])
                    continue
                if pair["queue"] == "human" or found is None:
                    decision, confidence, reason, origin = "unsure", None, None, "auto"
                elif pair["queue"] == "llm" and pair["escalate_if_not_same"] and decision != "same":
                    decision, confidence, reason = "unsure", None, None
            records.append(
                {
                    "pair_id": pair["pair_id"], "a": pair["key_a"], "b": pair["key_b"],
                    "route": pair["route"], "band": pair["band"], "decision": decision,
                    "confidence": confidence, "reason": reason, "origin": origin,
                    "features": pair["features"],
                }
            )
        return records, undecided

    def identity_review_apply(self, run_id: str, dry_run: bool = False) -> dict[str, Any]:
        """Write the run's decisions to the corpus (link-only, one batch)."""
        with self._database() as database:
            revision_id = self._identity_revision(database, run_id)
            records, undecided = self._identity_records(database, revision_id)
        if undecided:
            raise ValidationError(
                f"{len(undecided)} llm pairs undecided; finish the run first (ingest_continue)"
            )
        batch_id = "identity_" + run_id
        counts = self._corpus().apply_identity_batch(records, batch_id=batch_id, dry_run=dry_run)
        if not dry_run:
            with self._database() as database:
                ingest_store.delete_identity_batch(database, batch_id)
                ingest_store.insert_applied_identity_batch(
                    database, batch_id, run_id, revision_id, json.dumps(counts, default=str)
                )
        return {"batch_id": batch_id, "dry_run": dry_run, "decisions": len(records), "counts": counts}

    def identity_review_undo(self, batch_id: str, dry_run: bool = False) -> dict[str, Any]:
        """Supersede everything the batch wrote (relations, re-pointed links, new pubs)."""
        counts = self._corpus().undo_identity_batch(batch_id, dry_run=dry_run)
        if not dry_run:
            with self._database() as database:
                ingest_store.mark_identity_batch_undone(database, batch_id)
        return {"batch_id": batch_id, "dry_run": dry_run, "counts": counts}

    def _identity_view(self, database: Any, revision_id: str) -> dict[str, Any]:
        """Human queue of one identity run, one compact line per pair."""
        decided = ingest_store.identity_decisions(database, revision_id)
        lines: list[str] = []
        counts: dict[str, int] = {}
        for pair in self._identity_pairs(database, revision_id):
            found = decided.get(pair["pair_id"])
            decision, _c, _r, origin = found if found else (None, None, None, None)
            if origin == "manual":
                continue
            why = None
            if pair["queue"] == "human":
                why = "human"
            elif decision == "unsure":
                why = "degraded" if origin == "degraded" else "unsure"
            elif pair["escalate_if_not_same"] and decision not in {None, "same"}:
                why = "escalate"
            elif pair["queue"] == "llm" and decision is None:
                why = "undecided"
            if why is None:
                continue
            counts[why] = counts.get(why, 0) + 1
            f = pair["features"]
            lines.append(
                f"{pair['pair_id']} {why} {decision or '-'} {pair['band']} "
                f"sim={f.get('title_sim', '-')} edges={f.get('edges', '-')} "
                f"flags={','.join(pair['flags']) or '-'}"
            )
        return {"revision_id": revision_id, "view": "identity", "counts": counts, "pairs": lines}

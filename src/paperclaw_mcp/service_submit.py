"""Worker submissions: validation, acceptance, aggregation."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
import json
import os
from typing import Any, Callable


from .artifacts import sha256
from .bibliography import (
    accept_bibliography_enrichment,
    accept_bibliography_index,
)
from .citations import accept_citation_contexts, accept_citations
from . import ingest_store
from .diagnostics import CONFIRMABLE_CODES, ProposalValidationError
from .patch import (
    addressed_units,
    fragment_range,
    split_fragments,
)
from .front_matter import accept_front_matter
from .structure import accept_structure
from .summaries import accept_summaries
from .task_rules import (
    ValidationError,
)
from .worker_replies import (
    _compact_diagnostics,
    _expand_occurrence_ids,
    _worker_diagnostics,
)
from .service_common import (
    _ATTEMPT_COUNTED,
    _FRONT_MATTER_NOT_COMPLETED,
    _SAME_ERROR_FALLBACK,
    _STRUCTURED_KINDS,
    _capped,
    _traced,
    _utcnow,
)


class SubmitMixin:
    """IngestService part for worker submissions: validate, accept or reject, aggregate shards."""

    @staticmethod
    def _apply_summary_patch(database: Any, task_id: str, content: str) -> str:
        """Merge {"patch": ...} into the task's last stored submission."""
        try:
            payload = json.loads(content)
        except (TypeError, ValueError):
            return content
        if not isinstance(payload, dict) or set(payload) != {"patch"}:
            return content
        row = ingest_store.last_rejected_content(database, task_id)
        if row is None:
            raise ValidationError(
                "patch needs an earlier rejected submission; send the full "
                "JSON object. No attempt was used."
            )
        try:
            base = json.loads(row[0])
        except (TypeError, ValueError):
            base = None
        patch = payload["patch"]
        if not isinstance(base, dict):
            raise ValidationError("last submission is not mergeable; send the full JSON object.")
        if isinstance(patch, dict) and isinstance(base.get("paper"), dict):
            base["paper"].update(patch)
        elif isinstance(patch, list) and isinstance(base.get("sections"), list):
            by_id = {
                item.get("section_id"): item
                for item in base["sections"]
                if isinstance(item, dict)
            }
            for change in patch:
                target = (
                    by_id.get(change.get("section_id"))
                    if isinstance(change, dict)
                    else None
                )
                if target is None:
                    raise ValidationError(
                        "every patch entry needs the section_id of a section "
                        "in your last submission. No attempt was used."
                    )
                target.update(change)
        else:
            raise ValidationError(
                "patch shape does not match the task (sections: list, paper: "
                "object). No attempt was used."
            )
        return json.dumps(base, ensure_ascii=False)

    def _record_submission(
        self,
        database: Any,
        task_id: str,
        attempt: int,
        content: str,
        outcome: str,
        diagnostics: list[dict[str, Any]],
    ) -> None:
        ingest_store.insert_submission(
            database,
            self._identifier("sub"),
            task_id,
            attempt,
            content,
            outcome,
            json.dumps(diagnostics),
        )

    @staticmethod
    def _error_key(diagnostics: list[dict[str, Any]]) -> str:
        families = {
            "source_anchor_missing": "source_anchoring",
            "source_anchor_ambiguous": "source_anchoring",
            "source_text_rewritten": "source_anchoring",
            "malformed_pc_marker": "malformed_markup",
            "mismatched_pc_marker": "malformed_markup",
            "unclosed_pc_marker": "malformed_markup",
            "field_outside_bibliography": "metadata_field",
            "invalid_citation_reference": "invalid_reference",
        }
        key = [
            {
                "family": families.get(
                    item.get("code", ""),
                    item.get("code", "unknown"),
                ),
                "units": item.get("units", []),
            }
            for item in diagnostics
        ]
        return json.dumps(key, sort_keys=True)

    def _validate_task(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        content: str,
        *,
        permissive: bool,
        waived: frozenset[str] = frozenset(),
        scope: list[dict[str, int]] | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        """Run the stage acceptor for a marked-text task against the revision's stored artifacts.
        Returns (addressed text, records, metrics). `permissive` relaxes coverage checks, for
        partial candidates and aggregation."""
        if kind == "structure":
            return accept_structure(
                self.store.read_text(revision_id, "normalized.txt"),
                content,
                revision_id,
                derive_bibliography=permissive,
                waived=waived,
            )
        if kind == "bibliography" and phase == "index":
            structure = json.loads(
                self.store.read_text(revision_id, "structure.records.json")
            )
            return accept_bibliography_index(
                self.store.read_text(
                    revision_id,
                    "normalized.structure.txt",
                ),
                structure,
                content,
                revision_id,
                require_coverage=not permissive,
                waived=waived,
            )
        if kind == "bibliography" and phase == "enrich":
            indexed = json.loads(
                self.store.read_text(
                    revision_id,
                    "bibliography.indexed.records.json",
                )
            )
            return accept_bibliography_enrichment(
                self.store.read_text(
                    revision_id,
                    "normalized.bibliography.indexed.txt",
                ),
                indexed,
                content,
                revision_id,
            )
        if kind == "front_matter":
            return accept_front_matter(
                self.store.read_text(revision_id, "normalized.txt"),
                content,
                revision_id,
                strict=not permissive,
                waived=waived,
            )
        if kind == "citations":
            structure = json.loads(
                self.store.read_text(revision_id, "structure.records.json")
            )
            bibliography = json.loads(
                self.store.read_text(
                    revision_id,
                    "bibliography.records.json",
                )
            )
            return accept_citations(
                self.store.read_text(
                    revision_id,
                    "normalized.bibliography.txt",
                ),
                structure,
                bibliography,
                content,
                revision_id,
                require_coverage=not permissive,
                waived=waived,
                scope=scope,
            )
        raise ValidationError(f"unsupported task stage: {kind}/{phase}")

    def _validate_structured_task(
        self,
        revision_id: str,
        stage: str,
        content: str,
        ranges: list[dict[str, int]],
        waived: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, Any], dict[str, int]]:
        assignment = self._structured_assignment(revision_id, stage, ranges)
        kind = self._stage_kind(stage)
        addressed = self.store.read_text(revision_id, "normalized.citations.txt")
        if kind == "citation_contexts":
            return accept_citation_contexts(
                addressed,
                assignment["occurrences"],
                ranges,
                _expand_occurrence_ids(content, assignment["occurrences"]),
                revision_id,
                waived=waived,
            )
        if kind == "summaries":
            return accept_summaries(
                addressed,
                assignment["kind"],
                assignment["sections"],
                ranges,
                content,
                revision_id,
                waived=waived,
            )
        raise ValidationError(f"unsupported structured task stage: {stage}")

    def _validate_fragments(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        accepted_content: str,
        submitted: str,
        allowed_ranges: list[dict[str, int]],
        waived: frozenset[str] = frozenset(),
    ) -> tuple[
        str,
        tuple[str, dict[str, Any], dict[str, int]] | None,
        list[dict[str, Any]],
    ]:
        """Validate a fragment submission: out-of-scope fragments are rejected, each fragment is
        checked on top of those accepted so far (a resubmission replaces earlier fragments on the
        same lines), then the whole is checked strictly. Returns (accumulated content, validated
        result or None, diagnostics); structure is validated as a whole."""
        if kind == "structure":
            try:
                result = self._validate_task(
                    revision_id,
                    kind,
                    phase,
                    submitted,
                    permissive=False,
                    waived=waived,
                )
                return submitted, result, []
            except ProposalValidationError as exc:
                return (
                    accepted_content,
                    None,
                    [item.as_dict() for item in exc.diagnostics],
                )

        try:
            fragments = split_fragments(submitted)
        except ProposalValidationError as exc:
            return (
                accepted_content,
                None,
                [item.as_dict() for item in exc.diagnostics],
            )

        scoped_fragments: list[str] = []
        scope_diagnostics: list[dict[str, Any]] = []
        for fragment in fragments:
            first, last = fragment_range(fragment)
            if any(
                first >= item["start"] and last <= item["end"]
                for item in allowed_ranges
            ):
                scoped_fragments.append(fragment)
            else:
                scope_diagnostics.append(
                    {
                        "code": "fragment_outside_task_scope",
                        "message": (
                            "The fragment range is outside this task's allowed "
                            "source ranges."
                        ),
                        "units": [f"L{first}", f"L{last}"],
                    }
                )
        fragments = scoped_fragments

        working = accepted_content
        if accepted_content and fragments:
            # A resubmission replaces earlier fragments on the same lines, so a
            # fragment kept from a rejected attempt never blocks a correction.
            new_ranges = [fragment_range(item) for item in fragments]
            kept = []
            for old in split_fragments(accepted_content):
                low, high = fragment_range(old)
                if not any(
                    low <= last and first <= high for first, last in new_ranges
                ):
                    kept.append(old)
            working = "\n".join(kept)
        diagnostics: list[dict[str, Any]] = scope_diagnostics
        for fragment in fragments:
            candidate = "\n".join(
                part for part in (working, fragment) if part
            )
            try:
                self._validate_task(
                    revision_id,
                    kind,
                    phase,
                    candidate,
                    permissive=True,
                    waived=waived,
                )
            except ProposalValidationError as exc:
                diagnostics.extend(
                    item.as_dict() for item in exc.diagnostics
                )
            else:
                working = candidate
        if diagnostics:
            return working, None, diagnostics
        try:
            result = self._validate_task(
                revision_id,
                kind,
                phase,
                working,
                permissive=False,
                waived=waived,
                scope=allowed_ranges,
            )
            return working, result, []
        except ProposalValidationError as exc:
            return (
                working,
                None,
                [item.as_dict() for item in exc.diagnostics],
            )

    def _run_id_for_task(self, database: Any, task_id: str) -> str:
        row = ingest_store.run_of_task_row(database, task_id)
        if row is None:
            raise ValidationError("task is not attached to an ingest run")
        return row[0]

    def _complete_revision(self, database: Any, revision_id: str) -> None:
        """Write the manifest and mark the revision ready, but only once the
        context, summary and match artifacts all exist."""
        names = (
            "citations.json",
            "citation_contexts.json",
            "summaries.json",
            "matches.json",
        )
        if ingest_store.revision_is_dead(database, revision_id):
            return  # removed/not_a_paper/superseded: never ready to finalize
        if not all(self.store.revision_path(revision_id, name).is_file() for name in names):
            return
        front_matter = ingest_store.front_matter_states(database, revision_id)
        has_front_matter = bool(front_matter)
        front_matter_artifact = has_front_matter and self.store.revision_path(
            revision_id, "front_matter.records.json"
        ).is_file()
        # An abandoned front_matter task is settled with a warning and no records;
        # it must not hold the revision (finalize falls back to structure names).
        front_matter_settled = any(
            state == "accepted_with_warnings"
            and any(
                item.get("code") == _FRONT_MATTER_NOT_COMPLETED
                for item in (json.loads(issues) if issues else [])
            )
            for state, issues in front_matter
        )
        if has_front_matter and not front_matter_artifact and not front_matter_settled:
            return
        citation_records, context_output, summary_output, match_output = (
            json.loads(self.store.read_text(revision_id, name)) for name in names
        )
        stage_warnings: dict[str, int] = {}
        for task_stage, count in ingest_store.stage_warning_counts(database, revision_id):
            kind = self._stage_kind(task_stage)
            stage_warnings[kind] = stage_warnings.get(kind, 0) + count
        warning_count = sum(stage_warnings.values())
        status = (
            "ready_to_finalize_with_warnings"
            if warning_count
            else "ready_to_finalize"
        )
        occurrences = citation_records["occurrences"]
        manifest = {
            "revision_id": revision_id,
            "status": status,
            "artifacts": ["citation_contexts", "summaries", "matches"]
            + (["front_matter"] if front_matter_artifact else []),
            "stages": {
                kind: (
                    "accepted_with_warnings"
                    if stage_warnings.get(kind, 0)
                    else "accepted"
                )
                for kind in (
                    "structure",
                    "bibliography",
                    "citations",
                    "citation_contexts",
                    "summaries",
                    "matching",
                    *(["front_matter"] if has_front_matter else []),
                )
            },
            "reference_count": len(citation_records["references"]),
            "citation_occurrence_count": len(occurrences),
            "resolved_occurrence_count": sum(
                item["status"] == "resolved" for item in occurrences
            ),
            "unresolved_occurrence_count": sum(
                item["status"].startswith("unresolved") for item in occurrences
            ),
            "citation_context_count": len(context_output["contexts"]),
            "section_summary_count": len(summary_output["sections"]),
            "matches": match_output["summary"],
            "warning_count": warning_count,
            "issues": [
                {"task_id": task_id, **issue}
                for task_id, value in ingest_store.issue_rows_of_revision(
                    database, revision_id
                )
                for issue in json.loads(value)
            ],
        }
        text = self._json_text(manifest)
        path = self.store.revision_path(revision_id, "manifest.json")
        if path.is_file() and "matches" not in json.loads(
            path.read_text(encoding="utf-8")
        ):
            # A manifest written before the matching stage is superseded once;
            # every later write is write-once again.
            temporary = path.with_name(f".{path.name}.tmp")
            temporary.write_text(text, encoding="utf-8")
            os.replace(temporary, path)
        else:
            self.store.write_once_text(revision_id, "manifest.json", text)
        ingest_store.set_revision_status(database, revision_id, status)

    def _aggregate_citations(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        """Once every citations shard is accepted, validate their joined content as one result, write
        `normalized.citations.txt` and `citations.json`, and create the enrichment tasks.
        Returns (done, metrics); (False, None) while shards are still open."""
        rows = ingest_store.citation_task_contents(database, revision_id)
        successful = {"accepted", "accepted_with_warnings"}
        if any(row[2] not in successful for row in rows):
            return False, None
        run_row = ingest_store.run_of_revision_row(database, revision_id)
        if run_row is None:
            raise ValidationError("revision is not attached to an ingest run")
        content = "\n".join(row[1] for row in rows if row[1])
        marked, records, metrics = self._validate_task(
            revision_id,
            "citations",
            "main",
            content,
            permissive=True,
        )
        self.store.write_once_text(
            revision_id,
            "normalized.citations.txt",
            marked,
        )
        self._write_json_once(revision_id, "citations.json", records)
        if rows:
            dependency_task_id = rows[-1][0]
        else:
            dependency = ingest_store.bibliography_task_row(database, revision_id)
            if dependency is None:
                raise ValidationError("citation aggregation has no upstream task")
            dependency_task_id = dependency[0]
        if not ingest_store.enrichment_tasks_exist(database, revision_id):
            self._create_enrichment_tasks(
                database,
                run_row[0],
                revision_id,
                dependency_task_id,
                records,
            )
        ingest_store.mark_enriching_unless_matching_pending(database, revision_id)
        return True, metrics

    def _aggregate_enrichment(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        """Once every enrichment task is accepted, merge the citation-context and summary records
        and write `citation_contexts.json` and `summaries.json`. Returns (done, metrics);
        (False, None) while tasks are still open."""
        rows = ingest_store.enrichment_task_rows(database, revision_id)
        successful = {"accepted", "accepted_with_warnings"}
        if not rows or any(row[2] not in successful for row in rows):
            return False, None

        citation_records = json.loads(
            self.store.read_text(revision_id, "citations.json")
        )
        contexts: list[dict[str, Any]] = []
        paper: dict[str, Any] | None = None
        sections: list[dict[str, Any]] = []
        for task_id, stage, _, content, scope_value in rows:
            # Accepted content already passed review; its confirmed or
            # server-accepted gaps are recorded as task issues.
            records, _ = self._validate_structured_task(
                revision_id,
                stage,
                content,
                self._decode_ranges(scope_value),
                CONFIRMABLE_CODES,
            )
            provenance = {"task_id": task_id}
            if self._stage_kind(stage) == "citation_contexts":
                contexts.extend(
                    {**record, "provenance": provenance}
                    for record in records["contexts"]
                )
            elif records["paper"] is not None:
                if paper is not None:
                    raise ValidationError("multiple paper summary tasks accepted")
                paper = {**records["paper"], "provenance": provenance}
            else:
                sections.extend(
                    {**record, "provenance": provenance}
                    for record in records["sections"]
                )

        occurrence_order = {
            item["occurrence_id"]: ordinal
            for ordinal, item in enumerate(citation_records["occurrences"])
        }
        contexts = self._first_in_order(contexts, "occurrence_id", occurrence_order)

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        section_order = {
            section["section_id"]: ordinal
            for ordinal, section in enumerate(structure["sections"])
            if section.get("role") not in {"references", "bibliography", "front_matter"}
            and section.get("source_units")
        }
        sections = self._first_in_order(sections, "section_id", section_order)

        uncertain_contexts = sum(
            item["confidence"] == "low" or item["uncertainty"] is not None
            for item in contexts
        )
        context_output = {
            "document": self._document(
                revision_id,
                "citation_contexts",
                "complete_with_uncertainty" if uncertain_contexts else "complete",
            ),
            "contexts": contexts,
        }
        summary_output = {
            "document": self._document(
                revision_id,
                "summaries",
                "incomplete"
                if paper is None or len(sections) < len(section_order)
                else "complete",
            ),
            "paper": paper,
            "sections": sections,
        }

        metrics = {
            "bibliography_entries": len(citation_records["references"]),
            "citation_occurrences": len(citation_records["occurrences"]),
            "resolved": sum(
                item["status"] == "resolved"
                for item in citation_records["occurrences"]
            ),
            "unresolved": sum(
                item["status"].startswith("unresolved")
                for item in citation_records["occurrences"]
            ),
            "citation_contexts": len(contexts),
            "section_summaries": len(sections),
        }
        self._write_json_once(revision_id, "citation_contexts.json", context_output)
        self._write_json_once(revision_id, "summaries.json", summary_output)
        self._complete_revision(database, revision_id)
        return True, metrics

    @staticmethod
    def _first_in_order(
        items: list[dict[str, Any]], key: str, order: dict[str, int]
    ) -> list[dict[str, Any]]:
        """Keep the first item per known ``key`` value, sorted by ``order``."""
        first: dict[str, dict[str, Any]] = {}
        for item in items:
            if item[key] in order:
                first.setdefault(item[key], item)
        return sorted(first.values(), key=lambda item: order[item[key]])

    def _reported_concerns(self, database: Any, task_id: str) -> frozenset[str]:
        codes: set[str] = set()
        for (value,) in ingest_store.submission_diagnostics_of_task(database, task_id):
            for item in json.loads(value) if value else []:
                if item.get("code") in CONFIRMABLE_CODES:
                    codes.add(item["code"])
        return frozenset(codes)

    @staticmethod
    def _issues(
        prior: list[dict[str, Any]],
        *,
        stage: str,
        phase: str,
        diagnostics: list[dict[str, Any]],
        resolution: str,
        warnings: list[dict[str, Any]],
        confirmed_by_worker: bool,
    ) -> list[dict[str, Any]]:
        """Merge this acceptance's review items into the task's issue list."""
        found: list[dict[str, Any]] = []
        for item in diagnostics:
            found.append(
                {
                    "code": item.get("code", "unknown"),
                    "units": item.get("units", []),
                    "resolution": resolution,
                }
            )
        for item in warnings:
            if item.get("confirmed"):
                how = (
                    "confirmed_by_worker"
                    if confirmed_by_worker
                    else "accepted_by_server"
                )
            else:
                how = "warning"
            found.append(
                {
                    "code": item.get("code", "unknown"),
                    "units": item.get("units") or item.get("source_units") or [],
                    "resolution": how,
                    **(
                        {"region_id": item["region_id"]}
                        if item.get("region_id")
                        else {}
                    ),
                }
            )
        merged = list(prior)
        keys = {(item["code"], tuple(item.get("units", []))) for item in prior}
        for item in found:
            key = (item["code"], tuple(item["units"]))
            if key in keys:
                continue
            keys.add(key)
            merged.append({"stage": stage, "phase": phase, **item})
        return merged

    def _degrade(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        stage: str,
        content: str,
        working: str,
        ranges: list[dict[str, int]],
        shard: Any,
    ) -> tuple[tuple[str, dict[str, Any], dict[str, int]] | None, str]:
        """Return the best acceptable result once a task is out of attempts."""
        if kind == "matching":
            result = self._degrade_matching(revision_id, content, shard)
            return result, content
        if kind in {"citation_contexts", "summaries"}:
            empty = (
                '{"contexts": []}'
                if kind == "citation_contexts"
                else '{"paper": null}'
                if stage == "summaries:paper"
                else '{"sections": []}'
            )
            for candidate in (content, empty):
                try:
                    records, metrics = self._validate_structured_task(
                        revision_id,
                        stage,
                        candidate,
                        ranges,
                        CONFIRMABLE_CODES,
                    )
                except ProposalValidationError:
                    continue
                return (candidate, records, metrics), candidate
            return None, working

        for candidate in (content if kind == "structure" else working, ""):
            try:
                if kind == "structure":
                    result = accept_structure(
                        self.store.read_text(revision_id, "normalized.txt"),
                        candidate,
                        revision_id,
                        derive_bibliography=True,
                        waived=CONFIRMABLE_CODES,
                        allow_empty=True,
                    )
                else:
                    result = self._validate_task(
                        revision_id,
                        kind,
                        phase,
                        candidate,
                        permissive=True,
                        waived=CONFIRMABLE_CODES,
                    )
            except ProposalValidationError:
                continue
            return result, candidate
        return None, working

    def _renew_claim(
        self, task_id: str, claim_token: str, database: Any = None
    ) -> int | None:
        """Auto-renew: extend a live claim by a full lease (never past the
        per-attempt cap); returns seconds left, or None for a stale claim."""
        if database is None:
            with self._database() as opened:
                return self._renew_claim(task_id, claim_token, opened)
        row = ingest_store.claim_row(database, task_id)
        if row is None or not self._valid_claim(*row[:3], claim_token):
            return None
        now = _utcnow()
        expires = now + timedelta(seconds=self.settings.task_lease_seconds)
        if row[3] is not None:
            expires = min(expires, row[3] + timedelta(seconds=self.settings.max_attempt_seconds))
        if expires > row[2]:
            ingest_store.set_lease(database, expires, task_id)
        else:
            expires = row[2]
        return max(int((expires - now).total_seconds()), 0)

    @_traced
    @_capped
    def submit_task(
        self,
        task_id: str,
        content: str,
        claim_token: str,
        confirm: bool = False,
        decline: dict[str, Any] | None = None,
        failure_reason: str | None = None,
    ) -> dict[str, Any]:
        """Tool: submit a worker's answer. Renews the claim, runs the submission, and adds the
        remaining lease seconds (`lease_left`) to the reply."""
        left = self._renew_claim(task_id, claim_token)
        result = self._submit_task(
            task_id, content, claim_token, confirm, decline, failure_reason
        )
        if left is not None and isinstance(result, dict):
            result["lease_left"] = left
        return result

    def _submit_task(
        self,
        task_id: str,
        content: str,
        claim_token: str,
        confirm: bool = False,
        decline: dict[str, Any] | None = None,
        failure_reason: str | None = None,
    ) -> dict[str, Any]:
        """Handle one submission under a claim: decline, identity review, or validation of the
        content, then reject (retry or degrade after the last attempt) or accept and run the
        stage's acceptor. Returns the reply with outcome, diagnostics or warnings and `next`;
        a stale claim returns the stale-claim reply."""
        with self._database() as database:
            row = ingest_store.submit_row(database, task_id)
            if row is None or not self._valid_claim(*row[4:7], claim_token):
                return self._stale_claim(task_id)
            (
                revision_id,
                stage,
                attempts,
                maximum,
                _,
                _,
                _,
                input_artifact,
                phase,
                accepted_content,
                last_error_key,
                same_error_count,
                warning_count,
                scope_ranges,
                prior_issues,
            ) = row
            kind = self._stage_kind(stage)
            if decline is not None and content and content.strip():
                raise ValidationError(
                    "send either content or decline, not both; decline is only "
                    "for giving up and discards content. No attempt was used."
                )
            if decline is not None:
                return self._decline_task(
                    database,
                    task_id,
                    revision_id,
                    kind,
                    attempts,
                    maximum,
                    decline,
                )
            if kind == "identity_review":
                return self._identity_submit(
                    database, task_id, revision_id, stage, attempts, maximum,
                    content, failure_reason,
                )
            attempt = attempts + 1
            if kind == "summaries":
                content = self._apply_summary_patch(database, task_id, content)
            decoded_ranges = self._decode_ranges(scope_ranges)
            structured = kind in _STRUCTURED_KINDS
            lines_task = kind == "matching"
            # A worker may confirm only concerns the server already raised.
            waived = (
                self._reported_concerns(database, task_id)
                if confirm
                else frozenset()
            )
            # Everything validation needs is loaded here; from the next call on
            # (up to the writes) it works on plain values, not the connection.
            shard = (
                self._shard_items(database, revision_id, stage)
                if lines_task
                else None
            )
            working, validated, diagnostics = self._validate_submission(
                revision_id,
                kind,
                stage,
                phase,
                accepted_content or "",
                content,
                decoded_ranges,
                waived,
                shard,
            )

            if failure_reason is not None:
                # Server-side settling of a failed task: take the degraded path.
                validated = None
                diagnostics = [
                    {
                        "code": "task_failed",
                        "units": [],
                        "reason": failure_reason[:500],
                    }
                ]
            fallback = False
            degraded = False
            if diagnostics:
                error_key = self._error_key(diagnostics)
                repeats = (
                    same_error_count + 1
                    if error_key == last_error_key
                    else 1
                )
                fallback = (
                    not structured
                    and not lines_task
                    and (repeats >= _SAME_ERROR_FALLBACK or attempt >= maximum)
                )
                if fallback:
                    try:
                        validated = self._validate_task(
                            revision_id,
                            kind,
                            phase,
                            content if kind == "structure" else working,
                            permissive=True,
                            waived=waived,
                        )
                    except ProposalValidationError:
                        validated = None
                    if validated is not None and kind == "structure":
                        working = content
                if validated is None and attempt >= maximum:
                    # Out of attempts: keep the best usable result instead of
                    # stopping the paper, and report what was lost.
                    validated, working = self._degrade(
                        revision_id,
                        kind,
                        phase,
                        stage,
                        content,
                        working,
                        decoded_ranges,
                        shard,
                    )
                    degraded = validated is not None
                if validated is None:
                    return self._reject(
                        database,
                        task_id=task_id,
                        revision_id=revision_id,
                        kind=kind,
                        input_artifact=input_artifact,
                        attempt=attempt,
                        maximum=maximum,
                        content=content,
                        working=working,
                        diagnostics=diagnostics,
                        error_key=error_key,
                        repeats=repeats,
                    )

            assert validated is not None
            marked, records, metrics = validated
            prior = json.loads(prior_issues) if prior_issues else []
            issues = self._issues(
                prior,
                stage=kind,
                phase=phase,
                diagnostics=diagnostics if (fallback or degraded) else [],
                resolution="retries_exhausted" if degraded else "server_fallback",
                warnings=records.get("warnings") or [],
                confirmed_by_worker=confirm and not (fallback or degraded),
            )
            warning_count += len(issues) - len(prior)
            # Prepared before the writes: nothing below parses or builds JSON
            # for the response.
            issues_json = json.dumps(issues)
            warnings = (
                _compact_diagnostics(
                    _worker_diagnostics(
                        diagnostics,
                        addressed_units(
                            self.store.read_text(revision_id, input_artifact)
                        ),
                        can_retry=False,
                    )
                )
                if fallback or degraded
                else []
            )
            accepted = self._Accepted(
                task_id=task_id,
                revision_id=revision_id,
                run_id=self._run_id_for_task(database, task_id),
                kind=kind,
                phase=phase,
                attempt=attempt,
                state="accepted_with_warnings" if warning_count else "accepted",
                warning_count=warning_count,
                working=working,
                marked=marked,
                records=records,
                metrics=metrics,
            )
            outcome, artifact, metrics = self._acceptor(kind, phase)(
                database, accepted
            )

            ingest_store.set_task_issues(database, issues_json, task_id)
            self._record_submission(
                database,
                task_id,
                attempt,
                content,
                outcome,
                diagnostics,
            )
            return {
                "outcome": outcome,
                "phase": phase,
                "artifact": artifact,
                "metrics": metrics,
                "accepted_fragment_count": self._fragment_count(kind, working),
                "warnings": warnings,
                "next": {
                    "action": (
                        "acquire_next_phase"
                        if outcome == "continue"
                        else "report_accepted"
                    ),
                    "next_call": (
                        {
                            "tool": "get_task",
                            "arguments": {"task_id": task_id},
                        }
                        if outcome == "continue"
                        else None
                    ),
                    "claim_token_invalidated": True,
                },
            }

    def _validate_submission(
        self,
        revision_id: str,
        kind: str,
        stage: str,
        phase: str,
        accepted_content: str,
        content: str,
        ranges: list[dict[str, int]],
        waived: frozenset[str],
        shard: Any,
    ) -> tuple[str, tuple[str, dict[str, Any], dict[str, int]] | None, list[dict[str, Any]]]:
        """Validate one submission by task kind: ``(working, validated,
        diagnostics)``, with ``validated`` None when it has diagnostics.
        Needs no database connection (``shard`` is a matching task's loaded
        assignments and offers)."""
        if kind not in _STRUCTURED_KINDS and kind != "matching":
            return self._validate_fragments(
                revision_id, kind, phase, accepted_content, content, ranges, waived
            )
        try:
            if kind == "matching":
                validated = self._validate_matching(revision_id, content, shard)
            else:
                records, metrics = self._validate_structured_task(
                    revision_id, stage, content, ranges, waived
                )
                validated = (content, records, metrics)
        except ProposalValidationError as exc:
            return content, None, [item.as_dict() for item in exc.diagnostics]
        return content, validated, []

    @staticmethod
    def _fragment_count(kind: str, working: str) -> int:
        if kind in _STRUCTURED_KINDS or kind == "matching":
            return 0
        return len(split_fragments(working))

    def _reject(
        self,
        database: Any,
        *,
        task_id: str,
        revision_id: str,
        kind: str,
        input_artifact: str,
        attempt: int,
        maximum: int,
        content: str,
        working: str,
        diagnostics: list[dict[str, Any]],
        error_key: str,
        repeats: int,
    ) -> dict[str, Any]:
        """Record a rejected submission: retry (claim kept) or abort."""
        structured = kind in _STRUCTURED_KINDS
        state = "aborted" if attempt >= maximum else "retry_required"
        source_lines = addressed_units(
            self.store.read_text(revision_id, input_artifact)
        )
        worker_diagnostics = _worker_diagnostics(
            diagnostics,
            source_lines,
            can_retry=state == "retry_required",
            atomic_structure=kind == "structure",
            structured=structured,
            decision_lines=kind == "matching",
        )
        confirmable = bool(diagnostics) and all(
            item.get("code") in CONFIRMABLE_CODES for item in diagnostics
        )
        compact = _compact_diagnostics(worker_diagnostics)
        # A retry keeps the claim (state stays running, same
        # token and lease); only an abort releases it.
        keep_claim = state == "retry_required"
        ingest_store.record_rejection(
            database,
            attempt,
            "running" if keep_claim else state,
            working,
            error_key,
            repeats,
            keep_claim,
            _ATTEMPT_COUNTED if keep_claim else None,
            task_id,
        )
        self._record_submission(
            database, task_id, attempt, content, state, diagnostics
        )
        if kind == "front_matter" and state == "aborted":
            # Out of attempts: close the authors task without records.
            state = self._settle_front_matter(database, task_id)
        return {
            "outcome": state,
            "attempt": attempt,
            "remaining_attempts": maximum - attempt,
            "accepted_fragment_count": self._fragment_count(kind, working),
            "diagnostics": compact,
            "confirmable": confirmable and state == "retry_required",
            "next": {
                "action": (
                    "resubmit_fragments"
                    if state == "retry_required"
                    else "report_aborted"
                ),
                "instruction": (
                    (
                        'Resubmit only {"patch":...} with the corrected '
                        "blocks"
                        if structured
                        else "Resubmit only the listed fragments"
                    )
                    + " with the "
                    "same claim_token; do not call get_task and "
                    "do not re-read lines you already have."
                    if state == "retry_required"
                    else None
                ),
                "next_call": None,
                "claim_token_invalidated": state != "retry_required",
            },
        }

    @dataclass
    class _Accepted:
        """An accepted submission, as handed to its per-kind follow-up."""

        task_id: str
        revision_id: str
        run_id: str
        kind: str
        phase: str
        attempt: int
        state: str
        warning_count: int
        working: str
        marked: str
        records: dict[str, Any]
        metrics: dict[str, int]

    def _acceptor(self, kind: str, phase: str) -> Callable[..., Any]:
        """The follow-up for an accepted submission: store its artifacts, mark
        the task accepted and trigger the next stage. Returns ``(outcome,
        artifact, metrics)``."""
        if kind == "bibliography" and phase == "index":
            return self._accept_bibliography_index
        return {
            "structure": self._accept_structure,
            "bibliography": self._accept_bibliography,
            "front_matter": self._accept_front_matter,
            "citations": self._accept_citations,
            "matching": self._accept_matching,
        }.get(kind, self._accept_enrichment)

    @staticmethod
    def _mark_accepted(database: Any, accepted: Any, accepted_content: str) -> None:
        ingest_store.mark_task_accepted(
            database,
            accepted.attempt,
            accepted.state,
            accepted_content,
            accepted.warning_count,
            accepted.task_id,
        )

    def _accept_structure(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        revision_id = accepted.revision_id
        self.store.write_once_text(
            revision_id, "normalized.structure.txt", accepted.marked
        )
        self._write_json_once(revision_id, "structure.records.json", accepted.records)
        self._mark_accepted(database, accepted, accepted.working)
        self._create_bibliography_task(
            database, accepted.run_id, revision_id, accepted.task_id
        )
        # Parallel to bibliography; the revision cannot complete before
        # its citation, summary and match workers run, so creating it
        # here is early enough. Listed after the other ready tasks.
        self._create_front_matter_task(
            database,
            accepted.run_id,
            revision_id,
            accepted.task_id,
            accepted.marked,
            accepted.records,
        )
        return accepted.state, "normalized.structure.txt", accepted.metrics

    def _accept_bibliography_index(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        self.store.write_once_text(
            accepted.revision_id,
            "normalized.bibliography.indexed.txt",
            accepted.marked,
        )
        self._write_json_once(
            accepted.revision_id,
            "bibliography.indexed.records.json",
            accepted.records,
        )
        ingest_store.reopen_for_enrichment(
            database,
            accepted.warning_count,
            sha256(self._prompt("bibliography", "enrich").encode()),
            accepted.task_id,
        )
        return "continue", "normalized.bibliography.indexed.txt", accepted.metrics

    def _accept_bibliography(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        revision_id = accepted.revision_id
        self.store.write_once_text(
            revision_id, "normalized.bibliography.txt", accepted.marked
        )
        self._write_json_once(
            revision_id, "bibliography.records.json", accepted.records
        )
        self._mark_accepted(database, accepted, accepted.working)
        citation_tasks = self._create_citation_tasks(
            database, accepted.run_id, revision_id, accepted.task_id
        )
        self._plan_matching(database, accepted.run_id, revision_id, accepted.task_id)
        if not citation_tasks:
            self._aggregate_citations(database, revision_id)
        return accepted.state, "normalized.bibliography.txt", accepted.metrics

    def _accept_front_matter(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        self.store.write_once_text(
            accepted.revision_id, "normalized.front_matter.txt", accepted.marked
        )
        self._write_json_once(
            accepted.revision_id, "front_matter.records.json", accepted.records
        )
        self._mark_accepted(database, accepted, accepted.working)
        self._complete_revision(database, accepted.revision_id)
        return accepted.state, "front_matter.records.json", accepted.metrics

    @staticmethod
    def _aggregated(
        accepted: Any,
        result: tuple[bool, dict[str, int] | None],
        artifact: str,
    ) -> tuple[str, str | None, dict[str, int]]:
        """Outcome of a task that may have completed its stage's aggregate."""
        aggregated, metrics = result
        return (
            accepted.state,
            artifact if aggregated else None,
            accepted.metrics if metrics is None else metrics,
        )

    def _accept_citations(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        self._mark_accepted(database, accepted, accepted.working)
        return self._aggregated(
            accepted,
            self._aggregate_citations(database, accepted.revision_id),
            "normalized.citations.txt",
        )

    def _accept_matching(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        self._record_match_decisions(
            database, accepted.revision_id, accepted.records["decisions"]
        )
        self._mark_accepted(database, accepted, accepted.marked)
        return self._aggregated(
            accepted,
            self._aggregate_matching(database, accepted.revision_id),
            "matches.json",
        )

    def _accept_enrichment(
        self, database: Any, accepted: Any
    ) -> tuple[str, str | None, dict[str, int]]:
        self._mark_accepted(database, accepted, accepted.working)
        return self._aggregated(
            accepted,
            self._aggregate_enrichment(database, accepted.revision_id),
            "citation_contexts.json"
            if accepted.kind == "citation_contexts"
            else "summaries.json",
        )

    @staticmethod
    def _json_column(value: Any) -> Any:
        """A DuckDB JSON column comes back as text; decode it."""
        return json.loads(value) if isinstance(value, str) else value

    @staticmethod
    def _json_text(value: Any) -> str:
        return json.dumps(value, indent=2, sort_keys=True) + "\n"

    def _write_json_once(self, revision_id: str, name: str, value: Any) -> None:
        self.store.write_once_text(revision_id, name, self._json_text(value))

    @staticmethod
    def _document(revision_id: str, stage: str, status: str) -> dict[str, str]:
        return {"revision_id": revision_id, "stage": stage, "status": status}

"""Worker side: claims, task payloads, paging, lease renewal."""
from __future__ import annotations

from datetime import datetime, timedelta
import json
import re
import secrets
from typing import Any


from .artifacts import sha256
from . import ingest_store
from .patch import (
    addressed_units,
    split_fragments,
)
from .task_rules import (
    _STANDARD_TIER_KINDS,
)
from .worker_replies import (
    _assignment_ids,
    _compact,
    _compact_diagnostics,
    _merge_ranges,
    _view_assignment,
    _worker_diagnostics,
)
from .service_common import (
    _LEGACY_FORMAT_NOTE,
    _PAGED_ASSIGNMENT_RULE,
    _PROTECTED_KEYS,
    _STAGE_ARTIFACTS,
    _STRUCTURED_KINDS,
    _TRUNCATION_MARKER,
    _capped,
    _coordinator_section,
    _timestamp,
    _traced,
    _utcnow,
)


class TaskServingMixin:
    """IngestService part that serves tasks to workers: claims, payloads, line paging, lease renewal."""

    @staticmethod
    def _stale_claim(task_id: str) -> dict[str, Any]:
        return {
            "error": "stale_claim",
            "next": {
                "action": "stop_using_claim",
                "coordinator_action": "ingest_resume for expired or legacy-unleased work; live leases must expire first",
                "acquire": {"tool": "get_task", "arguments": {"task_id": task_id}},
                "instructions": _coordinator_section("stale_claim"),
            },
        }

    @staticmethod
    def _valid_claim(
        state: str, expected: str | None, expires: datetime | None, token: str
    ) -> bool:
        return (
            state == "running"
            and isinstance(token, str)
            and token.isascii()
            and bool(expected)
            and secrets.compare_digest(expected, token)
            and expires is not None
            and expires > _utcnow()
        )


    # ---- task payload cap and paging -------------------------------------
    @staticmethod
    def _size(value: Any) -> int:
        return len(_compact(value))

    @classmethod
    def _shrink_strings(cls, value: Any, limit: int) -> Any:
        if isinstance(value, str):
            if len(value) > limit:
                return value[:limit] + _TRUNCATION_MARKER.format(len(value) - limit)
            return value
        if isinstance(value, list):
            return [cls._shrink_strings(item, limit) for item in value]
        if isinstance(value, dict):
            return {
                key: item
                if key in _PROTECTED_KEYS
                else cls._shrink_strings(item, limit)
                for key, item in value.items()
            }
        return value

    @classmethod
    def _wire_size(cls, result: Any) -> int:
        return len(cls.wire(result))

    @staticmethod
    def wire(result: Any) -> str:
        """Serialize a task-tool reply: text stays text, the rest is compact JSON;
        a `first_read` text rides after the JSON line."""
        if isinstance(result, str):
            return result
        if isinstance(result, dict) and isinstance(result.get("first_read"), str):
            rest = {k: v for k, v in result.items() if k != "first_read"}
            return _compact(rest) + "\n" + result["first_read"]
        return _compact(result)

    def _enforce_cap(self, result: Any) -> Any:
        """Last resort: shorten long strings until the reply fits the cap."""
        cap = self.settings.max_task_payload_chars
        if self._wire_size(result) <= cap:
            return result
        if isinstance(result, str):
            keep = max(cap - 60, 100)
            return result[:keep] + _TRUNCATION_MARKER.format(len(result) - keep)
        if not isinstance(result, dict):
            return result
        result = dict(result)
        omitted: list[str] = list(result.get("omitted") or [])
        result["omitted"] = omitted
        if "first_read" in result:
            del result["first_read"]
            omitted.append("first_read")
            result["next"] = {**(result.get("next") or {}), "read": "use read_task_lines"}
            if self._wire_size(result) <= cap:
                return result
        if "instructions" in result and len(str(result["instructions"])) > cap:
            raise RuntimeError("task instructions alone exceed max_task_payload_chars")
        for holder, name in ((result, "diagnostics"), (result, "warnings"),
                             (result.get("previous_attempt"), "diagnostics")):
            if isinstance(holder, dict) and isinstance(holder.get(name), list):
                if holder is result.get("previous_attempt"):
                    holder = result["previous_attempt"] = dict(holder)
                for keep in (6, 3, 1, 0):
                    holder[name] = _compact_diagnostics(holder[name], keep)
                    if self._wire_size(result) <= cap:
                        return result
        omitted.append("long_strings")
        result["omitted"] = omitted
        limit = max(cap // 2, 200)
        shrunk = result
        while limit >= 100:
            shrunk = self._shrink_strings(result, limit)
            shrunk["payload_truncated"] = True
            if self._wire_size(shrunk) <= cap:
                return shrunk
            limit //= 2
        return {
            "error": "payload_too_large",
            "task_id": result.get("task_id"),
            "detail": "The response could not be reduced under the payload cap; read smaller ranges.",
        }

    @staticmethod
    def _items_key(assignment: dict[str, Any]) -> str:
        return "occurrences" if assignment["kind"] == "citation_contexts" else "sections"

    @classmethod
    def _item_line(cls, item: dict[str, Any]) -> int:
        lines = [cls._unit_line(unit) for unit in item.get("source_units") or []]
        return min(lines) if lines else 1

    def _assignment_paged(
        self, assignment: dict[str, Any], version: int = 1, ids: dict[str, Any] | None = None
    ) -> bool:
        view = _view_assignment(assignment, version, ids or _assignment_ids(assignment))
        return self._size(view) > max(self.settings.max_task_payload_chars - 6000, 1000)

    @classmethod
    def _with_items(
        cls, assignment: dict[str, Any], items: list[dict[str, Any]]
    ) -> dict[str, Any]:
        out = {**assignment, cls._items_key(assignment): items}
        if "references" in assignment:
            wanted = {r for i in items for r in i.get("reference_ids", [])}
            out["references"] = [
                r for r in assignment["references"] if r["reference_id"] in wanted
            ]
        return out

    @classmethod
    def _slice_assignment(
        cls, assignment: dict[str, Any], start: int, end: int
    ) -> dict[str, Any]:
        key = cls._items_key(assignment)
        return cls._with_items(
            assignment,
            [i for i in assignment[key] if start <= cls._item_line(i) <= end],
        )

    def _plan_pages(
        self,
        assignment: dict[str, Any],
        scope: list[dict[str, int]],
        version: int = 1,
        ids: dict[str, Any] | None = None,
    ) -> list[dict[str, int]]:
        """Pages (line windows) whose wire-form assignment slice fits the budget.

        Items are anchored at their first source line; every item lands in
        exactly one page and each page fits inside one allowed range."""
        key = self._items_key(assignment)
        ids = ids or _assignment_ids(assignment)
        budget = int(self.settings.max_task_payload_chars * 0.6)
        pages: list[dict[str, int]] = []
        for window in scope:
            items = sorted(
                (i for i in assignment[key] if self._record_in_ranges(i, [window])),
                key=self._item_line,
            )
            current: list[dict[str, Any]] = []
            first = last = 0
            for item in items:
                line = self._item_line(item)
                if current and line > last:
                    trial = self._with_items(assignment, [*current, item])
                    if self._size(_view_assignment(trial, version, ids)) > budget:
                        pages.append(
                            {"start_line": first, "end_line": last, "items": len(current)}
                        )
                        current = []
                if not current:
                    first = line
                current.append(item)
                last = line
            if current:
                pages.append({"start_line": first, "end_line": last, "items": len(current)})
        return pages

    @staticmethod
    def _allowed_lines(scope: list[dict[str, int]], start: int, end: int) -> list[int]:
        numbers: list[int] = []
        for item in scope:
            low, high = max(item["start"], start), min(item["end"], end)
            numbers.extend(range(low, high + 1))
        return numbers

    @staticmethod
    def _text_rows(
        lines: list[str], numbers: list[int], budget: int
    ) -> tuple[list[str], int | None, bool]:
        """`L<n>\t<text>` rows (blank lines omitted) within `budget` chars.

        Returns (rows, first line not shown or None, a giant line was cut)."""
        rows: list[str] = []
        used = 0
        for index, number in enumerate(numbers):
            text = re.sub(r"^\[L\d+\] ?", "", lines[number - 1])
            if not text.strip():
                continue
            row = f"L{number}\t{text}"
            cost = len(row) + 1
            if used + cost > budget:
                if rows:
                    return rows, number, False
                keep = max(budget - 60, 20)
                row = row[:keep] + _TRUNCATION_MARKER.format(len(row) - keep)
                rows.append(row)
                following = numbers[index + 1] if index + 1 < len(numbers) else None
                return rows, following, True
            rows.append(row)
            used += cost
        return rows, None, False

    def _render_read(
        self,
        task_id: str,
        version: int,
        scope: list[dict[str, int]],
        lines: list[str],
        assignment: dict[str, Any] | None,
        ids: dict[str, Any],
        start: int,
        end: int,
        cap: int | None = None,
    ) -> str:
        """Plain-text read reply under `cap`: header, optional assignment JSON
        line (paged tasks), then `L<n>\t<text>` rows; cut at a line boundary."""
        cap = cap or self.settings.max_task_payload_chars
        reserve = 120
        allowed = self._allowed_lines(scope, start, end)
        if assignment is None:
            rows, following, giant = self._text_rows(lines, allowed, cap - reserve)
            stop = end if following is None else allowed[allowed.index(following) - 1]
            header = f"#task {task_id} lines {start}-{stop}"
            if following is not None:
                header += f" next={following}"
            if giant:
                header += " payload_truncated"
            return "\n".join([header, *rows])

        def build(stop: int) -> str:
            return _compact(
                _view_assignment(self._slice_assignment(assignment, start, stop), version, ids)
            )

        low, high = start, end
        while low < high:
            mid = (low + high + 1) // 2
            if len(build(mid)) <= cap - reserve:
                low = mid
            else:
                high = mid - 1
        stop = low
        body = build(stop)
        rows, text_next, giant = self._text_rows(
            lines, [n for n in allowed if n <= stop], cap - reserve - len(body) - 1
        )
        header = f"#task {task_id} lines {start}-{stop}"
        if stop < end:
            after = [n for n in allowed if n > stop]
            header += f" next={after[0] if after else stop + 1}"
        if text_next is not None:
            header += f" text_next={text_next}"
        if giant:
            header += " payload_truncated"
        return "\n".join([header, body, *rows])

    @staticmethod
    def _task_row(database: Any, task_id: str, *columns: str) -> dict[str, Any] | None:
        return ingest_store.task_columns(database, task_id, *columns)

    def _task_source(
        self, revision_id: str, kind: str, input_artifact: str | None, scope_value: Any
    ) -> tuple[str, list[Any], list[dict[str, int]]]:
        """Paper text of a task, its line units and its stored scope (the whole
        text when none is stored)."""
        paper_text = self.store.read_text(
            revision_id, input_artifact or _STAGE_ARTIFACTS[kind][0]
        )
        units = addressed_units(paper_text)
        scope = self._json_value(scope_value) or [{"start": 1, "end": len(units)}]
        return paper_text, units, scope

    def _previous_diagnostics(
        self, database: Any, task_id: str
    ) -> list[dict[str, Any]] | None:
        """Diagnostics of the last real attempt (not a release, decline or reopen)."""
        row = ingest_store.last_attempt_diagnostics(database, task_id)
        return None if row is None else self._json_value(row[0])

    def _claim(
        self, database: Any, task_id: str, task: dict[str, Any], reopened: bool, input_text: str
    ) -> dict[str, Any]:
        """Open (or keep, for a reopened task) the claim; returns the reply's lease fields."""
        if reopened:
            token, expires = task["claim_token"], task["lease_expires_at"]
        else:
            self.note_host_get_task(database, task_id)
            token = secrets.token_urlsafe(32)
            now = _utcnow()
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            ingest_store.claim_task(
                database, sha256(input_text.encode()), token, now, expires, task_id
            )
        return {
            "claim_token": token,
            "lease_expires_at": _timestamp(expires),
            "lease_seconds": self.settings.task_lease_seconds,
            "lease_left": max(int((expires - _utcnow()).total_seconds()), 0),
        }

    @staticmethod
    def _bibliography_lines(region: dict[str, Any]) -> tuple[int, int]:
        return (
            int((region.get("start_unit") or region["heading_unit"])[1:]),
            int(region["content_end"][1:]),
        )

    def _add_citations_payload(self, result: dict[str, Any], revision_id: str) -> None:
        """The bibliography the citations worker marks: inline, or paged by region
        when it would take more than half the reply."""
        bibliography = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        regions = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )["bibliographies"]
        several = len(regions) > 1
        bounds = [self._bibliography_lines(region) for region in regions]
        references = [
            {
                "id": reference["handle"],
                "printed_text": reference["printed_text"],
                **({"region_id": reference.get("region_id")} if several else {}),
            }
            for reference in bibliography["references"]
        ]
        kind = bibliography["bibliography_type"]["resolved"]
        result["bibliography"] = {"type": kind, "references": references}
        if several:
            result["bibliography"]["regions"] = [
                {
                    "region_id": region["region_id"],
                    "heading": region.get("heading"),
                    "start_line": start,
                    "end_line": end,
                }
                for region, (start, end) in zip(regions, bounds, strict=True)
            ]
        if self._size(result) > int(self.settings.max_task_payload_chars * 0.5):
            ref_ids = [reference["id"] for reference in references]
            result["bibliography"] = {
                "type": kind,
                "paged": True,
                "reference_count": len(ref_ids),
                "ids_in_order": ref_ids,
                "regions": [
                    {"start_line": start, "end_line": end} for start, end in bounds
                ],
                "read": (
                    "The reference list is too long to inline. Read the "
                    "regions with read_task_lines (up to "
                    f"{self.settings.max_parallel_pages} calls in parallel in "
                    "one turn, each reply holds the full text); the "
                    "Nth <pc-bib> element is the reference at position N in "
                    "`ids_in_order`: cite those ids (the id printed in the "
                    "text may differ). Context-only: mark only inside "
                    "allowed_ranges."
                ),
            }

    def _add_structured_payload(
        self,
        result: dict[str, Any],
        revision_id: str,
        stage: str,
        kind: str,
        raw_scope: list[dict[str, int]],
        scope: list[dict[str, int]],
        version: int,
    ) -> tuple[dict[str, Any], tuple[int, int, dict[str, Any] | None] | None]:
        """Assignment of a citation_contexts/summaries task, inline or paged;
        returns its ids and the window of `first_read` (None: no first read)."""
        assignment = self._structured_assignment(revision_id, stage, raw_scope)
        ids = _assignment_ids(assignment)
        if not self._assignment_paged(assignment, version, ids):
            result["assignment"] = _view_assignment(assignment, version, ids)
            whole = (scope[0]["start"], scope[-1]["end"], None)
            return ids, whole if kind == "summaries" else None
        pages = self._plan_pages(assignment, scope, version, ids)
        result["assignment"] = {
            "kind": assignment["kind"],
            "paged": True,
            "item_count": len(assignment[self._items_key(assignment)]),
            "pages": pages,
        }
        result["instructions"] = _PAGED_ASSIGNMENT_RULE + "\n\n" + result["instructions"]
        result["next"]["action"] = "read_assignment_pages"
        if not pages:
            return ids, None
        return ids, (pages[0]["start_line"], pages[0]["end_line"], assignment)

    @_traced
    @_capped
    def get_task(self, task_id: str) -> dict[str, Any]:
        """Tool: claim a ready task (or re-return the open claim after a rejected attempt) and return
        its instructions, claim token and first read; `task_unavailable` if it is not claimable."""
        with self._database() as database:
            task = self._task_row(
                database, task_id, "revision_id", "stage", "state", "attempts",
                "max_attempts", "input_artifact", "dependency_task_id", "phase",
                "scope_ranges", "accepted_content", "warning_count", "claim_token",
                "lease_expires_at", "last_error_key",
            )
            # A rejected submission keeps its claim open (running, same token);
            # a repeated get_task then returns that same claim unchanged.
            reopened = (
                task is not None
                and task["state"] == "running"
                and task["attempts"] < task["max_attempts"]
                and bool(task["claim_token"])
                and task["lease_expires_at"] is not None
                and task["lease_expires_at"] > _utcnow()
                and bool(task["last_error_key"])
            )
            if task is None or task["attempts"] >= task["max_attempts"] or (
                task["state"] not in {"pending", "retry_required"} and not reopened
            ):
                return {
                    "error": "task_unavailable",
                    "next": {
                        "action": "coordinator_check_run",
                        "instructions": "Call ingest_status or ingest_resume through the coordinator. Do not reset the task or reuse a stale token.",
                    },
                }
            if task["dependency_task_id"] is not None:
                parent = ingest_store.task_state_row(database, task["dependency_task_id"])
                if parent is None or parent[0] not in {
                    "accepted",
                    "accepted_with_warnings",
                }:
                    return {"error": "task_unavailable"}
            stage, revision_id = task["stage"], task["revision_id"]
            kind = self._stage_kind(stage)
            if kind == "identity_review":
                return self._identity_get_task(database, task_id, task, reopened)
            paper_text, units, raw_scope = self._task_source(
                revision_id, kind, task["input_artifact"], task["scope_ranges"]
            )
            previous = self._previous_diagnostics(database, task_id)
            claim = self._claim(database, task_id, task, reopened, paper_text)
            version = self._format_of(database, task_id)
            matching = (
                self._matching_payload(database, revision_id, stage)
                if kind == "matching"
                else None
            )
        return self._task_reply(
            task_id, task, claim, version, paper_text, units, raw_scope, previous, matching
        )

    def _task_reply(
        self,
        task_id: str,
        task: dict[str, Any],
        claim: dict[str, Any],
        version: int,
        paper_text: str,
        units: list[Any],
        raw_scope: list[dict[str, int]],
        previous: list[dict[str, Any]] | None,
        matching: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """get_task reply from plain data (files and CPU, no database)."""
        stage, phase, revision_id = task["stage"], task["phase"], task["revision_id"]
        kind = self._stage_kind(stage)
        scope = _merge_ranges(raw_scope)
        instructions = self._prompt(stage, phase)
        if kind == "citation_contexts" and version < 2:
            instructions = _LEGACY_FORMAT_NOTE + "\n\n" + instructions
        result: dict[str, Any] = {
            "task_id": task_id,
            "stage": kind,
            "phase": phase,
            "attempt": task["attempts"] + 1,
            "max_attempts": task["max_attempts"],
            **claim,
            "instructions": instructions,
            "source": {
                "line_count": len(units),
                "allowed_ranges": [
                    {"start_line": item["start"], "end_line": item["end"]}
                    for item in scope
                ],
            },
            "response_format": (
                "json_object"
                if kind in _STRUCTURED_KINDS
                else "decision_lines"
                if kind == "matching"
                else "anchored_pc_markup_fragments"
            ),
            "next": {"action": "read_source_ranges"},
        }
        if kind not in _STANDARD_TIER_KINDS:
            fragments = len(split_fragments(task["accepted_content"] or ""))
            if fragments:
                result["accepted_fragment_count"] = fragments
        if task["warning_count"]:
            result["warning_count"] = task["warning_count"]
        if previous is not None:
            result["previous_attempt"] = {
                "diagnostics": _compact_diagnostics(
                    _worker_diagnostics(
                        previous,
                        units,
                        can_retry=True,
                        atomic_structure=kind == "structure",
                        structured=kind in _STRUCTURED_KINDS,
                        decision_lines=kind == "matching",
                    )
                )
            }
        ids: dict[str, Any] = {}
        window: tuple[int, int, dict[str, Any] | None] | None = (
            scope[0]["start"], scope[-1]["end"], None
        )
        if kind == "citations":
            self._add_citations_payload(result, revision_id)
        elif kind == "matching":
            result.update(matching or {})
        elif kind in _STRUCTURED_KINDS:
            ids, window = self._add_structured_payload(
                result, revision_id, stage, kind, raw_scope, scope, version
            )
        if window is not None:
            lines = paper_text.removesuffix("\n").split("\n")
            remaining = (
                self.settings.max_task_payload_chars - self._size(result) - 40
            )
            if remaining >= 1500:
                result["first_read"] = self._render_read(
                    task_id, version, scope, lines, window[2], ids,
                    window[0], window[1], cap=remaining,
                )
            else:
                result["omitted"] = ["first_read"]
        return result

    @_traced
    @_capped
    def renew_task_lease(self, task_id: str, claim_token: str) -> dict[str, Any]:
        """Tool: extend a live claim's lease, never past the per-attempt time cap; a stale token or
        a reached cap returns an error reply."""
        with self._database() as database:
            row = ingest_store.claim_row(database, task_id)
            if row is None or not self._valid_claim(*row[:3], claim_token):
                return self._stale_claim(task_id)
            now = _utcnow()
            # claimed_at is the start of this attempt: renewals never extend the
            # claim past the per-attempt cap; expiry then goes through _recover.
            cap = (
                row[3] + timedelta(seconds=self.settings.max_attempt_seconds)
                if row[3] is not None
                else None
            )
            if cap is not None and now >= cap:
                ingest_store.cap_lease(database, cap, task_id)
                return {
                    "error": "attempt_time_limit",
                    "task_id": task_id,
                    "detail": (
                        "This attempt reached its maximum duration "
                        f"({self.settings.max_attempt_seconds} s) and cannot be renewed. "
                        "Submit what you have now or call submit_task with a decline; the claim is released when the lease ends."
                    ),
                    "next": {"action": "submit_or_decline_now"},
                }
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            capped = cap is not None and expires > cap
            if capped:
                expires = cap
            ingest_store.set_lease(database, expires, task_id)
            result = {
                "task_id": task_id,
                "lease_expires_at": _timestamp(expires),
                "lease_seconds": self.settings.task_lease_seconds,
            }
            if capped:
                result["capped_at_attempt_limit"] = True
            return result

    @_traced
    @_capped
    def read_task_lines(
        self, task_id: str, start_line: int, end_line: int, claim_token: str
    ) -> str | dict[str, Any]:
        """Return an exact bounded range only to the current, unexpired claim."""
        with self._database() as database:
            task = self._task_row(
                database, task_id, "revision_id", "stage", "input_artifact", "state",
                "claim_token", "lease_expires_at", "scope_ranges",
            )
            if task is None or not self._valid_claim(
                task["state"], task["claim_token"], task["lease_expires_at"], claim_token
            ):
                return self._stale_claim(task_id)
            left = self._renew_claim(task_id, claim_token, database)
            version = self._format_of(database, task_id)
        return self._read_reply(task_id, task, version, left, start_line, end_line)

    def _read_reply(
        self,
        task_id: str,
        task: dict[str, Any],
        version: int,
        left: int | None,
        start_line: int,
        end_line: int,
    ) -> str | dict[str, Any]:
        """read_task_lines reply for a verified claim (files and CPU, no database)."""
        revision_id, stage = task["revision_id"], task["stage"]
        kind = self._stage_kind(stage)
        paper_text, units, raw_scope = self._task_source(
            revision_id, kind, task["input_artifact"], task["scope_ranges"]
        )
        scope = _merge_ranges(raw_scope)

        if start_line < 1 or end_line < start_line or end_line > len(units):
            return {
                "error": "invalid_line_range",
                "message": (
                    f"Rejected read L{start_line}-L{end_line}: lines must lie "
                    f"within 1..{len(units)}. Replies are cut to fit the size "
                    "cap: continue from `next=`."
                ),
                "requested": {
                    "start_line": start_line,
                    "end_line": end_line,
                },
                "line_count": len(units),
                "allowed_ranges": [
                    {"start_line": r["start"], "end_line": r["end"]} for r in scope
                ],
            }
        outside = any(
            not any(r["start"] <= n <= r["end"] for r in scope)
            for n in range(start_line, end_line + 1)
        )
        read_scope = [{"start": 1, "end": len(units)}]
        lines = paper_text.removesuffix("\n").split("\n")
        assignment = None
        ids: dict[str, Any] = {}
        if kind in _STRUCTURED_KINDS:
            full = self._structured_assignment(revision_id, stage, raw_scope)
            ids = _assignment_ids(full)
            if self._assignment_paged(full, version, ids):
                assignment = full
        reply = self._render_read(
            task_id, version, read_scope, lines, assignment, ids, start_line, end_line
        )
        head, sep, rest = reply.partition("\n")
        if left is not None:
            head += f" lease_left={left}"
        if outside:
            head += " context-only"
        return head + sep + rest

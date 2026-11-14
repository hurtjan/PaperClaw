from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache, wraps
from importlib.metadata import version
from importlib.resources import files
from inspect import signature
from pathlib import Path
import hashlib
import difflib
import json
import logging
import os
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable

import duckdb

from .artifacts import ArtifactStore, sha256
from .bibliography import (
    accept_bibliography_enrichment,
    accept_bibliography_index,
)
from .citations import accept_citation_contexts, accept_citations
from .config import Settings, env_value
from . import matching
from .corpus import CorpusStore, schema_version
from .database import locked_connection
from .debug import append_trace
from .dispatch import ServerModeMixin
from .rerun import RerunMixin
from .diagnostics import CONFIRMABLE_CODES, ProposalValidationError
from .markup import strip_markers
from .patch import (
    addressed_units,
    addressed_view,
    fragment_range,
    split_fragments,
)
from .front_matter import accept_front_matter, front_matter_scope
from .structure import accept_structure, own_identifiers_for
from .summaries import accept_summaries
from .synthetic import (
    SYNTHETIC_FIXTURE_SHA256,
    SYNTHETIC_ROOT_MARKER,
    load_synthetic_root_marker,
    synthetic_inbox_violation,
)


_LOG = logging.getLogger(__name__)


LOCK_MARKERS = ("Could not set lock", "Conflicting lock")
LOCK_RETRY_GATE_SECONDS = 30  # min age of the newest deferral before the next attempt
LOCK_RETRY_LIMIT = 20  # consecutive lock failures before auto_finalize_failed


class ValidationError(ValueError):
    pass


_STAGE_ARTIFACTS = {
    "structure": ("normalized.txt", "normalized.structure.txt"),
    "bibliography": (
        "normalized.structure.txt",
        "normalized.bibliography.txt",
    ),
    "citations": (
        "normalized.bibliography.txt",
        "normalized.citations.txt",
    ),
    "citation_contexts": ("normalized.citations.txt", "citation_contexts.json"),
    "summaries": ("normalized.citations.txt", "summaries.json"),
    "matching": ("normalized.bibliography.txt", "matches.json"),
    "front_matter": ("normalized.txt", "normalized.front_matter.txt"),
}
_STRUCTURED_KINDS = {"citation_contexts", "summaries"}
_STANDARD_TIER_KINDS = {"citation_contexts", "summaries", "matching", "identity_review"}
_IDENTITY_SHARD = 20


def _worker_agent_for(kind: str, attempts: int, maximum: int) -> str:
    """Worker profile for a task: the last retries escalate to the strong tier."""
    if attempts >= 1 and attempts >= maximum - 1:
        return "paperclaw-worker-strong"
    return (
        "paperclaw-worker-standard"
        if kind in _STANDARD_TIER_KINDS
        else "paperclaw-worker-mini"
    )
_TRUNCATION_MARKER = "...[truncated {} chars]"
_PROTECTED_KEYS = frozenset({"claim_token", "instructions", "rules", "format"})
_PAGED_ASSIGNMENT_RULE = (
    "PAGED ASSIGNMENT: the assignment is too large for one response, so "
    "`assignment` only lists `pages` (each {start_line, end_line, items}). `first_read` "
    "(when present) is already the read of page 1. For every other page call "
    "read_task_lines(task_id, page.start_line, page.end_line, claim_token): the reply "
    "is a `#task` header line, one JSON line with that page's assignment items, then "
    "the paper lines. If the header carries `next=N` the reply was cut at a line "
    "boundary: call read_task_lines again from N up to the same page end_line. "
    "Judge every item of every page, then submit ONE complete JSON object covering "
    "all pages. The paper lines in those replies are optional context."
)
_LEGACY_FORMAT_NOTE = (
    "LEGACY ASSIGNMENT FORMAT (this task predates the table format): the assignment "
    "holds `occurrences` objects (occurrence_id, visible_text, "
    "context{before,current,after}.text, reference_ids, handles) and `references` "
    "objects; use the full `occurrence_id` in your answer. Ignore the description "
    "of tables, `occ`, `ctx` and short ids below."
)
_MAX_ATTEMPTS = 8
_SAME_ERROR_FALLBACK = 2
_CHARS_PER_TOKEN = 3.5
_CONTEXT_MARGIN = 0.15
_SYSTEM_PROMPT_CHARS = 3000
_PEAK_TARGET_TOKENS = 90000  # live peaks run ~15% above the estimate
# What a worker re-emits per source char: citations repeat the lines as markup.
_STAGE_FACTOR = {"citations": 2.5, "summaries": 1.6, "citation_contexts": 1.3}
_TASK_STATES = (
    "pending",
    "retry_required",
    "running",
    "blocked",
    "accepted",
    "accepted_with_warnings",
    "aborted",
)
_MAX_WAIT_SECONDS = 90
# A converting row whose owner cannot be shown dead is reclaimed after this long.
_IMPORT_CLAIM_TIMEOUT_SECONDS = 30 * 60
_CONVERTER_RETRY_LIMIT = 30
_LEASE_ATTENTION_SECONDS = 120
_MATCHING_RETRY_SECONDS = 60
_READY_PREDICATE = (
    "t.state IN ('pending', 'retry_required') AND t.attempts < t.max_attempts "
    "AND (t.dependency_task_id IS NULL "
    "OR parent.state IN ('accepted', 'accepted_with_warnings'))"
)
_DECLINE_CODES = ("not_a_paper", "cannot_complete")
# Issue code of a front_matter task closed without author records (see _settle_front_matter).
_FRONT_MATTER_NOT_COMPLETED = "front_matter_not_completed"
# A reported worker has ended; these outcomes free a claim it still holds.
# task_unavailable/capability_unavailable never held (or must not free) a claim.
_RELEASING_OUTCOMES = {"completed", "failed", "interrupted", "lost"}
_WORKER_OUTCOMES = {
    "completed",
    "failed",
    "interrupted",
    "lost",
    "capability_unavailable",
    "task_unavailable",
}
_REQUIRED_TOOLS = [
    "get_task",
    "read_task_lines",
    "submit_task",
    "renew_task_lease",
]
_ISOLATION_WAIVER_SENTENCE = (
    "This run is authorized to proceed despite broader host tool visibility; "
    "use only get_task, read_task_lines, submit_task and renew_task_lease, "
    "and only this task."
)
@lru_cache(maxsize=1)
def _coordinator_text() -> str:
    return (
        files("paperclaw_mcp")
        .joinpath("prompts", "coordinator.md")
        .read_text(encoding="utf-8")
    )


@lru_cache(maxsize=1)
def _coordinator_sections() -> dict[str, str]:
    """Split coordinator.md on `## ` headings; bodies keep their line breaks."""
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    fence = False
    for line in _coordinator_text().splitlines():
        if line.startswith("```"):
            fence = not fence
        if not fence and line.startswith("## "):
            current = sections.setdefault(line[3:].strip(), [])
        elif current is not None:
            current.append(line)
    return {name: "\n".join(body).strip() for name, body in sections.items()}


def _coordinator_section(name: str) -> str:
    """One section as a single-line instruction string."""
    return " ".join(_coordinator_sections()[name].split())


def _cookbook(waiver: bool) -> dict[str, str]:
    return {
        "runnable": _coordinator_section(
            "delegate_ready_tasks_waiver" if waiver else "delegate_ready_tasks"
        ),
        "waiting": _coordinator_section("wait_for_workers"),
        "blocked": _coordinator_section("blocked"),
        "completed": _coordinator_section("report_completed"),
        "retry_required": _coordinator_section("retry_required"),
        "stale_claim": _coordinator_section("stale_claim"),
        "host_debug": _coordinator_section("host_debug"),
    }


_VISIBLE_TEXT_CODES = frozenset({"source_evidence_mismatch"})
_CONFIRM_WHEN = {
    "invalid_title_count": "the paper really prints no title, or several, there",
    "invalid_year_count": "the entry really prints no year, or several",
    "invalid_year": "the marked text is the printed year as written",
    "missing_bibliography_boundary": "the paper prints no reference list",
    "empty_bibliography_region": "the marked region really has no entries",
    "incomplete_bibliography_entry": "these entries really have no printed label or author as the declared style requires (the style is wrong or the list is irregular)",
    "ambiguous_same_line_bibliography_entries": "the entries really share one source line and cannot be split",
    "unmarked_bibliography_text": "the unmarked lines are not reference entries (notes, headings, page furniture)",
    "citation_context_coverage_mismatch": "the missing or extra occurrences really should not be answered",
    "summary_section_coverage_mismatch": "the missing or extra sections really should not be answered",
    "missing_paper_summary": "the paper has no summarizable content",
    "missing_front_matter_authors": "the paper prints no authors",
    "citation_dropped": "the named text is not an in-text citation (for example an equation or figure number)",
}
_DIAGNOSTIC_FIXES = {
    "artifact_already_exists": "Do not replace an existing canonical artifact.",
    "bibliography_entry_outside_region": "Mark entries only inside <pc-bibliography>.",
    "bibliography_entry_outside_scope": "Keep each entry inside one marked bibliography range.",
    "ambiguous_same_line_bibliography_entries": "Use one source unit per title or unknown-style bibliography entry.",
    "incomplete_bibliography_entry": "Wrap one complete bibliography entry in its declared style.",
    "citation_inside_bibliography": "Remove citation markers from the bibliography region.",
    "conflicting_citation_references": "Use either ref or refs, not both.",
    "empty_bibliography_region": "Include the reference list's entries inside the marked region, or remove the empty region.",
    "missing_paper_summary": "Return a source-grounded paper summary.",
    "empty_citation_span": "Include printed citation text inside <pc-cite>.",
    "empty_fragment": "Include visible source text with the markup.",
    "empty_fragment_response": "Submit the required addressed markup fragments.",
    "field_outside_bibliography": "Move metadata fields directly inside their <pc-bib> entry.",
    "fragment_outside_task_scope": "Use only source ranges assigned to this task.",
    "invalid_bibliography_type": "Use numeric, alphanumeric, author_year, author, title, mixed, or unknown.",
    "invalid_citation_reference": "Use syntactically valid canonical bib_* IDs.",
    "invalid_citation_resolution": "Use only ambiguous, missing_reference, or unresolved as the resolution reason.",
    "conflicting_citation_resolution": "Use bibliography handles or an unresolved resolution reason, never both.",
    "invalid_pc_attribute": "Remove unsupported marker attributes.",
    "invalid_title_count": "Mark exactly one printed title.",
    "invalid_unit_range": "Use a source line range assigned to this task.",
    "invalid_year": "Mark the exact printed four-digit year.",
    "invalid_year_count": "Mark at most one printed year.",
    "malformed_fragment_header": "Use an addressed header such as @@ [L4] @@.",
    "malformed_pc_marker": "Use supported paired pc-* markers and quoted attributes.",
    "marker_not_allowed_in_bibliography_enrichment": "Add only optional bibliography metadata fields inside the existing <pc-bib> entry. Never repeat markers already present in the source.",
    "marker_not_allowed_in_bibliography_index": "Only <pc-bib> markers may be added. Never repeat markers already present in the source (for example </pc-bibliography> or <pc-heading>); end each entry with </pc-bib> right after its last printed character.",
    "marker_not_allowed_in_citations": "Only <pc-cite> markers may be added. Never repeat markers already present in the source; end each citation with </pc-cite> right after its last printed character.",
    "marker_not_allowed_in_structure": "Add only structure and bibliography-boundary markers. Never repeat markers already present in the source.",
    "mismatched_pc_marker": "Correct the opening and closing pc-* marker pair.",
    "missing_bibliography_boundary": "Mark every printed reference list with <pc-bibliography>, whatever its heading says (References, Further reading, Literature, Notes, ...), from its heading through its final entry. Mark each separate list as its own region.",
    "overlapping_fragments": "Submit non-overlapping markup fragments.",
    "source_anchor_ambiguous": "Narrow the addressed range or include enough visible text to match once (matches_at lists every match).",
    "source_anchor_missing": "Copy the exact contiguous source text, including Markdown punctuation and URLs; compare expected_around with submitted_around at diverges_at.",
    "citation_dropped": "Mark the named citation with <pc-cite> (resubmit that line), or confirm only if it is not a citation.",
    "source_text_rewritten": "Restore the exact printed source text and add tags only.",
    "unclosed_pc_marker": "Add the matching closing pc-* marker.",
    "unknown_bibliography_id": "Preserve the canonical bibliography ID supplied by the indexing phase.",
    "unit_count_changed": "Preserve every physical source line boundary.",
    "unmarked_bibliography_text": "Wrap this nonblank bibliography text in a complete <pc-bib> entry.",
    "upstream_marker_changed": "Preserve every marker accepted by the earlier stage.",
    "citation_context_coverage_mismatch": "Return one record for every assigned occurrence_id and no extra records.",
    "invalid_context_record": "Give each record exactly occurrence_id, purpose, stance, claim, confidence and optionally uncertainty.",
    "invalid_context_purpose": "Set purpose to one allowed value from the task prompt.",
    "invalid_context_stance": "Set stance to supporting, neutral or contrasting.",
    "invalid_context_confidence": "Set confidence to high, medium or low.",
    "invalid_context_claim": "Give a non-empty one-sentence claim.",
    "context_claim_too_long": "Shorten claim to one sentence of at most 300 characters.",
    "invalid_context_uncertainty": "Use a non-empty string or null for uncertainty.",
    "invalid_json_response": "Return one complete JSON object matching the task response schema.",
    "source_evidence_mismatch": "Copy visible source text exactly: remove all pc-* tags (keep their inner text) and any [L#] prefix. Each submitted text or quote must be one exact substring of the expected_text of its source_units; fix every listed line and block.",
    "source_evidence_outside_task_scope": "Use only source units in the task's allowed ranges.",
    "summary_section_coverage_mismatch": "Return one record for every assigned section_id and no extra records.",
    "malformed_match_decision": "Use exactly '@@<handle>@@ [match] @@<target id>@@ [exact|probable]' or '@@<handle>@@ [no]', one per line.",
    "invalid_match_confidence": "The optional fourth field is [exact] or [probable], only on [match] lines.",
    "unknown_reference": "Answer only the handles assigned to this task.",
    "duplicate_match_decision": "Submit exactly one decision line per assigned handle.",
    "unknown_candidate": "Choose a target ID from the candidates offered for that handle, or answer [no].",
    "marker_not_allowed_in_front_matter": "Add only author, affiliation, orcid and email markers. Never repeat markers already present in the source.",
    "invalid_front_matter_nesting": "Do not nest front-matter markers; only orcid and email may sit inside an author.",
    "empty_front_matter_marker": "Wrap printed source text inside the marker.",
    "affiliation_key_required": "Give every <pc-affil> its printed key attribute when there are several affiliations.",
    "duplicate_affiliation_key": "Each affiliation key may be used by one <pc-affil> only.",
    "invalid_affiliation_key": "Use the printed label only (digits, letters, *, a dagger ...), outside the marker text.",
    "unknown_affiliation_key": "Mark a <pc-affil key=...> for every key an author refers to, or fix the key.",
    "orphan_front_matter_marker": "Put <pc-orcid> and <pc-email> inside, or directly after, their author.",
    "invalid_orcid": "Mark the printed ORCID iD (0000-0000-0000-0000).",
    "missing_front_matter_authors": "Mark every printed author name with <pc-author>.",
    "missing_match_decision": "Submit one decision line for every assigned handle; resubmit the complete set.",
    "missing_identity_decision": "Submit one decision line for every offered pair handle; resubmit the complete set.",
    "malformed_identity_decision": "A line is @@pNN@@ [same] [exact|probable], @@pNN@@ [different] [reason] or @@pNN@@ [unsure].",
    "unknown_pair": "Use only the pair handles this task offered.",
    "invalid_identity_detail": "[same] takes exact|probable; [different] takes a reason; [unsure] takes nothing.",
    "duplicate_identity_decision": "Submit exactly one line per pair handle.",
}


# offered_at of a running task whose claim was kept after a rejected submission:
# that attempt is already counted, so releasing the claim must not count again.
_ATTEMPT_COUNTED = datetime(1970, 1, 1)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _timestamp(value: datetime | None) -> str | None:
    return value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None


_MAX_REPLY_DIAGNOSTICS = 12
_MAX_DIAGNOSTIC_STRING = 300


def _compact_diagnostics(
    items: list[dict[str, Any]], limit: int = _MAX_REPLY_DIAGNOSTICS
) -> list[dict[str, Any]]:
    """Group per-line diagnostics that share check, cause and instruction
    (code + collapsed line runs + count + two examples), then bound the list."""

    def short(value: Any) -> Any:
        if isinstance(value, str) and len(value) > _MAX_DIAGNOSTIC_STRING:
            return value[:_MAX_DIAGNOSTIC_STRING] + "..."
        if isinstance(value, list):
            return [short(v) for v in value[:8]]
        if isinstance(value, dict):
            return {
                k: v if k == "instruction" else short(v)
                for k, v in value.items()
            }
        return value

    groups: dict[str, list[dict[str, Any]]] = {}
    out: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("line"), str):
            key = json.dumps(
                [item.get("check"), item.get("cause"), item.get("instruction")],
                sort_keys=True,
                default=str,
            )
            groups.setdefault(key, []).append(item)
        else:
            out.append(item)
    for members in groups.values():
        if len(members) == 1:
            out.append(members[0])
            continue
        first = members[0]
        entry: dict[str, Any] = {
            k: first[k] for k in ("check", "cause") if k in first
        }
        entry["lines"] = _line_runs([m["line"] for m in members])
        entry["count"] = len(members)
        entry["examples"] = [
            {
                k: v
                for k, v in m.items()
                if k
                in (
                    "line",
                    "source_line",
                    "expected_text",
                    "diverges_at",
                    "expected_around",
                    "submitted_around",
                    "matches_at",
                    "citation",
                    "closest_source_text",
                    "closest_at",
                    "note",
                    "nearest_nonempty",
                )
            }
            for m in members[:2]
        ]
        if "instruction" in first:
            entry["instruction"] = first["instruction"]
        out.append(entry)
    kept = [short(item) for item in out[:limit]]
    if len(out) > limit:
        kept.append(
            {
                "omitted_diagnostics": len(out) - limit,
                "total_diagnostics": len(out),
                "note": "Fix these first, then resubmit; more may appear.",
            }
        )
    return kept


_ANCHOR_WINDOW = 40
_ANCHOR_CODES = frozenset({"source_anchor_missing", "source_anchor_ambiguous"})


def _anchor_detail(diagnostic: dict[str, Any]) -> dict[str, Any]:
    """Where a submitted fragment stops matching (or where it matches twice)."""
    source = diagnostic.get("source_text")
    received = diagnostic.get("received")
    units = diagnostic.get("units") or []
    if not isinstance(source, str) or not isinstance(received, str) or not received:
        return {}
    first_line = (
        int(units[0][1:])
        if units and isinstance(units[0], str) and units[0][1:].isdigit()
        else 1
    )
    if diagnostic.get("code") == "source_anchor_ambiguous":
        places = []
        position = source.find(received)
        while position >= 0 and len(places) < 20:
            line = source.count("\n", 0, position)
            column = position - (source.rfind("\n", 0, position) + 1)
            places.append(f"L{first_line + line}:{column}")
            position = source.find(received, position + 1)
        return {"matches_at": places}
    low, high = 0, len(received)
    while low < high:  # longest prefix of the submission found in the source
        mid = (low + high + 1) // 2
        if received[:mid] in source:
            low = mid
        else:
            high = mid - 1
    at = source.find(received[:low]) + low if low else 0
    line = source.count("\n", 0, at)
    column = at - (source.rfind("\n", 0, at) + 1)
    return {
        "diverges_at": f"submitted char {low}, source L{first_line + line}:{column}",
        "expected_around": source[max(0, at - _ANCHOR_WINDOW) : at + _ANCHOR_WINDOW],
        "submitted_around": received[
            max(0, low - _ANCHOR_WINDOW) : low + _ANCHOR_WINDOW
        ],
    }


def _closest_detail(diagnostic: dict[str, Any]) -> dict[str, Any]:
    """Closest source text to a submitted quote that matches nowhere exactly."""
    source = diagnostic.get("source_text")
    received = diagnostic.get("received")
    units = diagnostic.get("units") or []
    if not isinstance(source, str) or not isinstance(received, str):
        return {}
    if not source.strip() or not received:
        return {}
    first_line = (
        int(units[0][1:])
        if units and isinstance(units[0], str) and units[0][1:].isdigit()
        else 1
    )
    match = difflib.SequenceMatcher(None, source, received, autojunk=False
                                    ).find_longest_match(0, len(source), 0, len(received))
    start = max(0, min(match.a - match.b, len(source) - 1))
    closest = source[start : start + len(received)]
    common = 0
    while (
        common < min(len(closest), len(received))
        and closest[common] == received[common]
    ):
        common += 1
    at = start + common
    line = source.count("\n", 0, start)
    column = start - (source.rfind("\n", 0, start) + 1)
    return {
        "closest_source_text": closest[:300],
        "closest_at": f"L{first_line + line}:{column}",
        "diverges_at": f"submitted char {common}",
        "expected_around": source[max(0, at - _ANCHOR_WINDOW) : at + _ANCHOR_WINDOW],
        "submitted_around": received[
            max(0, common - _ANCHOR_WINDOW) : common + _ANCHOR_WINDOW
        ],
    }


def _nearest_nonempty(source_lines: list[str], index: int) -> tuple[int, str] | None:
    for distance in range(0, len(source_lines)):
        for candidate in (index - distance, index + distance):
            if 0 <= candidate < len(source_lines):
                text = strip_markers(source_lines[candidate])
                if text.strip():
                    return candidate + 1, text
    return None


def _worker_diagnostics(
    diagnostics: list[dict[str, Any]],
    source_lines: list[str],
    *,
    can_retry: bool,
    atomic_structure: bool = False,
    structured: bool = False,
    decision_lines: bool = False,
) -> list[dict[str, Any]]:
    items: dict[str | None, dict[str, Any]] = {}
    fixes: dict[str | None, list[str]] = {}
    details: dict[str | None, list[str]] = {}
    for diagnostic in diagnostics:
        code = diagnostic.get("code")
        fix = _DIAGNOSTIC_FIXES.get(code, "Correct the submitted markup.")
        marker = (
            diagnostic.get("received")
            if isinstance(code, str) and code.startswith("marker_not_allowed_")
            else None
        )
        units = diagnostic.get("units") or [None]
        anchor = _anchor_detail(diagnostic) if code in _ANCHOR_CODES else {}
        if code in _VISIBLE_TEXT_CODES:
            anchor = _closest_detail(diagnostic)
        for position, unit in enumerate(units):
            item = items.setdefault(unit, {})
            if anchor and position == 0:
                item.update(anchor)
            if code == "citation_dropped" and diagnostic.get("received"):
                item["citation"] = diagnostic["received"]
            line_text = None
            if unit is not None:
                item["line"] = unit
                if (
                    isinstance(unit, str)
                    and unit.startswith("L")
                    and unit[1:].isdigit()
                ):
                    index = int(unit[1:]) - 1
                    if code in _VISIBLE_TEXT_CODES and not (
                        0 <= index < len(source_lines)
                    ):
                        item["note"] = f"{unit} is outside the source."
                        near = _nearest_nonempty(
                            source_lines, max(0, min(index, len(source_lines) - 1))
                        )
                        if near:
                            item["nearest_nonempty"] = f"L{near[0]}: {near[1][:80]}"
                    if 0 <= index < len(source_lines):
                        line_text = source_lines[index]
                        if code in _VISIBLE_TEXT_CODES:
                            # Structured responses quote visible text, never tags.
                            visible = strip_markers(line_text)
                            if visible.strip():
                                item["expected_text"] = visible
                            else:
                                item["note"] = f"{unit} is empty."
                                near = _nearest_nonempty(source_lines, index)
                                if near:
                                    item["nearest_nonempty"] = (
                                        f"L{near[0]}: {near[1][:80]}"
                                    )
                        elif code not in _ANCHOR_CODES:
                            item["source_line"] = line_text
            field = diagnostic.get("field")
            if isinstance(field, str):
                blocks = item.setdefault("blocks", [])
                if field not in blocks:
                    blocks.append(field)
            line_details = details.setdefault(unit, [])
            if isinstance(marker, str) and marker:
                markers = item.setdefault("offending_markers", [])
                if marker not in markers:
                    markers.append(marker)
                where = f" at {unit}" if unit is not None else ""
                if line_text is not None and marker in line_text:
                    detail = (
                        f"`{marker}`{where} is already in the source; "
                        "do not repeat it."
                    )
                else:
                    detail = f"`{marker}`{where} is not allowed in this stage."
                if detail not in line_details:
                    line_details.append(detail)
            line_fixes = fixes.setdefault(unit, [])
            if isinstance(code, str):
                checks = item.setdefault("check", [])
                if code not in checks:
                    checks.append(code)
            message = diagnostic.get("message")
            if isinstance(message, str) and message:
                causes = item.setdefault("cause", [])
                if message not in causes:
                    causes.append(message)
            if fix not in line_fixes:
                line_fixes.append(fix)
            if can_retry and code in CONFIRMABLE_CODES:
                hint = (
                    "Use confirm=true only if "
                    + _CONFIRM_WHEN.get(
                        code, "your submission is correct for this paper"
                    )
                    + ": resubmit it unchanged with "
                    "confirm=true and the same claim_token. Otherwise change the markup as described."
                )
                if hint not in line_fixes:
                    line_fixes.append(hint)

    result = []
    for unit, item in items.items():
        if can_retry and atomic_structure:
            suffix = (
                "Submit the complete corrected structure markup on every retry; "
                "no structure fragments are retained. Preserve exact contiguous "
                "source text and include complete title and bibliography markers."
            )
        elif can_retry and decision_lines:
            suffix = (
                "Submit the complete set of decision lines again, one per "
                "assigned handle; a rejected attempt accepts nothing new."
            )
        elif can_retry and structured:
            suffix = (
                'Send only {"patch":...} with the corrected blocks (summaries: '
                '[{"section_id":..., fields to replace}], paper: {fields}); the '
                "server merges it into your last submission and revalidates the "
                "whole. A full corrected JSON object is also accepted."
            )
        elif can_retry:
            suffix = "Correct only unresolved fragments; accepted fragments are retained."
        else:
            suffix = "The server preserved the safest valid result; do not retry."
        item["instruction"] = " ".join([*details[unit], *fixes[unit], suffix])
        result.append(item)
    return result


def _compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _merge_ranges(scope: list[dict[str, int]]) -> list[dict[str, int]]:
    """Sort allowed ranges and merge overlapping or touching ones."""
    merged: list[dict[str, int]] = []
    for item in sorted(scope, key=lambda r: (r["start"], r["end"])):
        if merged and item["start"] <= merged[-1]["end"] + 1:
            merged[-1]["end"] = max(merged[-1]["end"], item["end"])
        else:
            merged.append({"start": item["start"], "end": item["end"]})
    return merged


def _line_runs(units: list[str] | list[int]) -> str:
    """["L3","L4","L5","L9"] -> "3-5,9"."""
    numbers = sorted({int(str(u).lstrip("L")) for u in units})
    runs: list[str] = []
    index = 0
    while index < len(numbers):
        end = index
        while end + 1 < len(numbers) and numbers[end + 1] == numbers[end] + 1:
            end += 1
        runs.append(
            str(numbers[index])
            if end == index
            else f"{numbers[index]}-{numbers[end]}"
        )
        index = end + 1
    return ",".join(runs)


def _short_ids(ids: list[str]) -> tuple[str, dict[str, str]]:
    """Common prefix (cut after an underscore) and full id -> short id."""
    if not ids:
        return "", {}
    prefix = os.path.commonprefix(ids)
    prefix = prefix[: prefix.rfind("_") + 1]
    shorts = {full: full[len(prefix):] for full in ids}
    if len(set(shorts.values())) != len(ids) or "" in shorts.values():
        return "", {full: full for full in ids}
    return prefix, shorts


def _assignment_ids(assignment: dict[str, Any]) -> dict[str, Any]:
    """Task-local short ids for the whole assignment (stable across pages)."""
    if assignment.get("kind") != "citation_contexts":
        return {}
    occ_prefix, occ = _short_ids([o["occurrence_id"] for o in assignment["occurrences"]])
    ref_prefix, ref = _short_ids([r["reference_id"] for r in assignment.get("references", [])])
    return {"occ_prefix": occ_prefix, "occ": occ, "ref_prefix": ref_prefix, "ref": ref}


def _view_assignment(
    assignment: dict[str, Any], version: int, ids: dict[str, Any]
) -> dict[str, Any]:
    """Wire form of an assignment (v1: unchanged internal shape)."""
    if version < 2:
        return assignment
    if assignment["kind"] != "citation_contexts":
        rows = []
        for section in assignment["sections"]:
            rows.append(
                [
                    section["section_id"],
                    section.get("heading") or "",
                    section.get("role") or "",
                    _line_runs(section.get("source_units") or []),
                ]
            )
        return {
            "kind": assignment["kind"],
            "secs": {"cols": ["section_id", "heading", "role", "lines"], "rows": rows},
        }
    references = {r["reference_id"]: r for r in assignment.get("references", [])}
    handle_of = {rid: r.get("handle") for rid, r in references.items()}
    ctx_rows: list[list[str]] = []
    ctx_index: dict[tuple[str, str], int] = {}

    def ctx(block: Any) -> int | None:
        if not isinstance(block, dict) or not block.get("text"):
            return None
        key = (_line_runs(block.get("source_units") or []), block["text"])
        if key not in ctx_index:
            ctx_index[key] = len(ctx_rows)
            ctx_rows.append(list(key))
        return ctx_index[key]

    rows = []
    unresolved_any = reason_any = False
    for occurrence in assignment["occurrences"]:
        context = occurrence.get("context") or {}
        resolved = occurrence.get("reference_ids") or []
        resolved_handles = {handle_of.get(r) for r in resolved}
        unresolved = [
            h for h in occurrence.get("handles") or [] if h not in resolved_handles
        ]
        status = occurrence.get("status") or "resolved"
        reason = status.removeprefix("unresolved").lstrip("_")
        unresolved_any = unresolved_any or bool(unresolved)
        reason_any = reason_any or bool(reason)
        rows.append(
            [
                ids["occ"].get(occurrence["occurrence_id"], occurrence["occurrence_id"]),
                _line_runs(occurrence.get("source_units") or []),
                occurrence.get("visible_text") or "",
                ",".join(ids["ref"].get(r, r) for r in resolved),
                " ".join(unresolved),
                reason,
                ctx(context.get("current")),
                ctx(context.get("before")),
                ctx(context.get("after")),
            ]
        )
    columns = ["id", "line", "cited", "refs", "unres", "why", "cur", "bef", "aft"]
    keep = [
        i
        for i, name in enumerate(columns)
        if not (name == "unres" and not unresolved_any)
        and not (name == "why" and not reason_any)
    ]
    view: dict[str, Any] = {
        "kind": "citation_contexts",
        "occ_prefix": ids["occ_prefix"],
        "occ": {
            "cols": [columns[i] for i in keep],
            "rows": [[row[i] for i in keep] for row in rows],
        },
        "ctx": {"cols": ["lines", "text"], "rows": ctx_rows},
    }
    if references:
        view["ref_prefix"] = ids["ref_prefix"]
        view["refs"] = {
            "cols": ["n", "handle", "printed"],
            "rows": [
                [
                    ids["ref"].get(rid, rid),
                    r.get("handle") or "",
                    (r.get("printed_text") or "")[:200],
                ]
                for rid, r in references.items()
            ],
        }
    return view


def _expand_occurrence_ids(content: str, occurrences: list[dict[str, Any]]) -> str:
    """Map short / prefixed ids in a submitted contexts object to full ids."""
    try:
        payload = json.loads(content)
    except (TypeError, ValueError):
        return content
    if not isinstance(payload, dict) or not isinstance(payload.get("contexts"), list):
        return content
    fulls = [o["occurrence_id"] for o in occurrences]
    prefix, shorts = _short_ids(fulls)
    by_short = {short: full for full, short in shorts.items()}
    changed = False
    for item in payload["contexts"]:
        if not isinstance(item, dict):
            continue
        value = item.get("occurrence_id")
        if isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        if not isinstance(value, str) or value in shorts:
            continue
        key = value.strip()
        for candidate in (key, key.removeprefix("occ_"), key.removeprefix(prefix)):
            if candidate in by_short:
                item["occurrence_id"] = by_short[candidate]
                changed = True
                break
    return _compact(payload) if changed else content


def _capped(method: Callable[..., Any]) -> Callable[..., Any]:
    """Hard-cap the serialized size of a task-tool response (last-resort safety net)."""

    @wraps(method)
    def call(self: IngestService, *args: Any, **kwargs: Any) -> Any:
        return self._enforce_cap(method(self, *args, **kwargs))

    return call


def _traced(method: Callable[..., Any]) -> Callable[..., Any]:
    method_signature = signature(method)

    @wraps(method)
    def call(self: IngestService, *args: Any, **kwargs: Any) -> Any:
        arguments = dict(method_signature.bind(self, *args, **kwargs).arguments)
        arguments.pop("self")
        targets = self._trace_targets(arguments)
        return self._execute(
            method.__name__, arguments, targets, lambda: method(self, *args, **kwargs)
        )

    return call


_IMPORT_SUFFIXES = frozenset({".pdf", ".md", ".txt", ".tex", ".gz", ".tgz"})
_LATEX_SUFFIXES = frozenset({".tex", ".gz", ".tgz"})
# PDF page count runs in a short child, never in the server process; the default
# child is pdfconvert.py run by file path (the package __init__ imports all of service).
_PDF_PAGES_TIMEOUT = 20.0
_PDF_PAGE_COUNT_SNIPPET = (
    "import sys\n"
    "import pypdfium2\n"
    "document = pypdfium2.PdfDocument(sys.argv[1])\n"
    "with open(sys.argv[2], 'w', encoding='utf-8') as handle:\n"
    "    handle.write(str(len(document)))\n"
    "document.close()\n"
)
_PDF_CONVERT_SCRIPT = Path(__file__).with_name("pdfconvert.py")


@dataclass(frozen=True)
class ExtractedPdf:
    text: str
    page_count: int
    extractor: str
    extractor_version: str


class IngestService(ServerModeMixin, RerunMixin):
    def __init__(
        self, settings: Settings, background_imports: bool = False
    ) -> None:
        self.settings = settings
        self._server_init()
        settings.prepare()
        self.store = ArtifactStore(settings.artifacts)
        # background_imports=False drains the import queue inside ingest() and
        # ingest_resume(); True converts one file at a time on a daemon thread.
        self._background_imports = background_imports
        self._thread_lock = threading.Lock()
        # Wire format given to NEW structured tasks; existing tasks keep theirs.
        self.task_format = int(os.environ.get("PAPERCLAW_TASK_FORMAT", "2"))
        self._converter_thread: threading.Thread | None = None
        self._import_changed = threading.Event()
        self._owner = f"{os.getpid()}:{id(self):x}"
        self._converter_backoff = 0.5
        self.offer_seconds = settings.offer_seconds
        # A deferred matching (corpus locked) is retried by ingest_continue at
        # most this often per revision; ingest and ingest_resume retry at once.
        self.matching_retry_seconds = _MATCHING_RETRY_SECONDS
        self._matching_attempts: dict[str, float] = {}
        if background_imports:
            try:
                with self._database() as database:
                    self._reset_stale_imports(database, None)
                    queued = database.execute(
                        "SELECT count(*) FROM run_imports WHERE state = 'queued'"
                    ).fetchone()[0]
                if queued:
                    self._ensure_converter()
            except Exception:
                logging.getLogger(__name__).exception("import queue recovery failed")

    def _database(self):
        return locked_connection(self.settings.database)

    @staticmethod
    def _format_of(database: Any, task_id: str) -> int:
        row = database.execute(
            "SELECT format_version FROM tasks WHERE task_id = ?", [task_id]
        ).fetchone()
        return int(row[0]) if row and row[0] else 1

    def _corpus(self) -> CorpusStore:
        return CorpusStore(self.settings.corpus_database)

    @staticmethod
    def _identifier(prefix: str) -> str:
        alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
        return prefix + "_" + "".join(secrets.choice(alphabet) for _ in range(12))

    def _task_id(self, database: Any) -> str:
        while True:
            task_id = "t_" + "".join(
                secrets.choice(
                    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
                )
                for _ in range(6)
            )
            if (
                database.execute(
                    "SELECT 1 FROM tasks WHERE task_id = ?", [task_id]
                ).fetchone()
                is None
            ):
                return task_id


    def _trace_targets(self, arguments: dict[str, Any]) -> list[tuple[str | None, Any]]:
        with self._database() as database:
            if arguments.get("run_id") is not None:
                rows = database.execute(
                    "SELECT run_id, debug FROM ingest_runs WHERE run_id = ?",
                    [arguments["run_id"]],
                ).fetchall()
            elif "task_id" in arguments:
                rows = database.execute(
                    "SELECT r.run_id, r.debug FROM ingest_runs r JOIN run_tasks rt ON rt.run_id = r.run_id WHERE rt.task_id = ?",
                    [arguments["task_id"]],
                ).fetchall()
            else:
                rows = database.execute(
                    "SELECT run_id, debug FROM ingest_runs WHERE state <> 'completed'"
                ).fetchall()
        targets = [
            (run_id, self.settings.run_debug_trace(run_id))
            for run_id, enabled in rows
            if enabled
        ]
        if not targets and self.settings.debug_trace is not None:
            targets.append((None, self.settings.debug_trace))
        return targets

    @staticmethod
    def _execute(
        tool: str,
        arguments: dict[str, Any],
        targets: list[tuple[str | None, Any]],
        operation: Callable[[], Any],
    ) -> Any:
        request_id = IngestService._identifier("req")
        for run_id, path in targets:
            append_trace(
                path,
                "tool.request",
                {"tool": tool, "arguments": arguments},
                run_id=run_id,
                request_id=request_id,
            )
        try:
            result = operation()
        except BaseException as exc:
            for run_id, path in targets:
                append_trace(
                    path,
                    "tool.error",
                    {
                        "tool": tool,
                        "error": {"type": type(exc).__name__, "message": str(exc)},
                    },
                    run_id=run_id,
                    request_id=request_id,
                )
            raise
        for run_id, path in targets:
            append_trace(
                path,
                "tool.result",
                {"tool": tool, "result": result},
                run_id=run_id,
                request_id=request_id,
            )
        return result

    @staticmethod
    def _normalize(raw: str, *, unescape_entities: bool = False) -> str:
        """Return the clean text workers see; callers keep ``raw.txt`` untouched.

        Docling (PDF) export escapes markup, so ``&amp;`` arrives literally and
        ``unescape_entities`` decodes it (well-formed ``&name;`` and ``&#...;``
        only). Other sources keep entity text as written. Non-breaking spaces
        (U+00A0, U+202F, U+2007) become plain spaces for every source, because
        models cannot type them.
        """
        import html
        import re

        # addressed_view numbers lines by "\n" alone, so a line break decoded
        # from an entity (e.g. "&#10;") must become a space, not a new line.
        line_breaks = "\n\r\x0b\x0c\x1c\x1d\x1e\x85  "

        def decode(match: re.Match[str]) -> str:
            return "".join(
                " " if character in line_breaks else character
                for character in html.unescape(match.group(0))
            )

        normalized = raw
        if unescape_entities:
            normalized = re.sub(
                r"&(?:#[xX][0-9A-Fa-f]+|#[0-9]+|[A-Za-z][A-Za-z0-9]*);",
                decode,
                normalized,
            )
        normalized = normalized.translate({0xA0: " ", 0x202F: " ", 0x2007: " "})
        normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
        normalized = "\n".join(line.rstrip() for line in normalized.split("\n"))
        return normalized.rstrip("\n") + "\n"

    def _extract_pdf(self, content: bytes) -> ExtractedPdf:
        """Convert in a child process under a hard timeout (see pdfconvert.py).

        A PDF that hangs or crashes docling costs only its own child: on timeout
        the child's process group is killed and the import row fails with the reason.
        """
        workdir = Path(tempfile.mkdtemp(prefix="paperclaw-pdf-"))
        try:
            source = workdir / "source.pdf"
            source.write_bytes(content)
            pages = self._pdf_page_count(source, workdir)
            limit = self._pdf_time_limit(pages)
            self._run_pdf_convert(workdir, source, limit, pages)
            try:
                payload = json.loads((workdir / "result.json").read_text(encoding="utf-8"))
                text = str(payload["text"])
                page_count = int(payload["page_count"])
                status = str(payload["status"])
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise ValidationError("PDF conversion produced no result") from exc
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
        if status != "SUCCESS":
            raise ValidationError(f"PDF conversion incomplete (status {status})")
        if not text.strip():
            raise ValidationError("PDF has no extractable text; OCR is deferred")
        return ExtractedPdf(
            text=text,
            page_count=page_count,
            extractor="Docling",
            extractor_version=version("docling"),
        )

    def _pdf_page_count(self, source: Path, workdir: Path) -> int | None:
        """Page count from a short child; None on any failure, timeout or garbage."""
        override = env_value("PAPERCLAW_PDF_PAGES_CMD")
        command = (
            shlex.split(override)
            if override
            else [sys.executable, "-I", "-c", _PDF_PAGE_COUNT_SNIPPET]
        )
        out = workdir / "pages.txt"
        try:
            code, _ = self._run_pdf_child(
                [*command, str(source), str(out)], "pages", workdir, _PDF_PAGES_TIMEOUT
            )
        except OSError:
            return None
        if code != 0:  # None means the child timed out and was killed
            return None
        try:
            pages = int(out.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None
        return pages if pages >= 1 else None

    def _pdf_time_limit(self, pages: int | None) -> float:
        """min(MAX, BASE + PER_PAGE * pages); BASE * 5 when the page count is unknown."""
        base = self.settings.pdf_timeout_base
        if pages is None:
            estimate = base * 5
        else:
            estimate = base + self.settings.pdf_timeout_per_page * pages
        return min(self.settings.pdf_timeout_max, estimate)

    def _run_pdf_convert(
        self, workdir: Path, source: Path, limit: float, pages: int | None
    ) -> None:
        """Run the converter child; on success it has written workdir/result.json.

        PAPERCLAW_PDF_CONVERT_CMD (test hook) replaces the child command.
        """
        override = env_value("PAPERCLAW_PDF_CONVERT_CMD")
        command = (
            shlex.split(override)
            if override
            else [sys.executable, "-I", str(_PDF_CONVERT_SCRIPT)]
        )
        code, tail = self._run_pdf_child(
            [*command, str(source), str(workdir / "result.json")],
            "convert",
            workdir,
            limit,
        )
        if code is None:
            known = "page count unknown" if pages is None else f"{pages} pages"
            raise ValidationError(
                f"PDF conversion timed out after {limit:.0f} s ({known})"
            )
        if code != 0:
            raise ValidationError(
                "source is not a readable PDF" + (f": {tail}" if tail else "")
            )

    def _run_pdf_child(
        self, command: list[str], label: str, workdir: Path, limit: float
    ) -> tuple[int | None, str]:
        """Run one child in its own session under a hard limit.

        Returns (exit code, stderr tail); the code is None on timeout, after the
        whole process group was killed. stdout and stderr go to files: the MCP
        server talks over stdio, so a child must never inherit it.
        """
        stderr_path = workdir / f"{label}.stderr"
        with (workdir / f"{label}.stdout").open("wb") as out, stderr_path.open("wb") as err:
            proc = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                start_new_session=True,
            )
        try:
            code = proc.wait(timeout=limit)
        except subprocess.TimeoutExpired:
            self._kill_pdf_child(proc)
            return None, ""
        except BaseException:
            self._kill_pdf_child(proc)
            raise
        # Best effort: grandchildren that outlived a normal exit are still in the group.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        tail = stderr_path.read_bytes().decode("utf-8", errors="replace")[-300:].strip()
        return code, tail

    @staticmethod
    def _kill_pdf_child(proc: subprocess.Popen) -> None:
        # Same pattern as dispatch.py: SIGKILL the whole session, then reap.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            proc.kill()
        proc.wait()

    @staticmethod
    def _extract_latex(content: bytes) -> ExtractedPdf:
        """LaTeX source (``.tex``, gzip, arXiv tarball) through pylatexenc; offline."""
        from .latex import LatexError, extract_latex

        try:
            converted = extract_latex(content)
        except LatexError as exc:
            raise ValidationError(str(exc)) from exc
        return ExtractedPdf(
            text=converted.text,
            page_count=0,
            extractor="pylatexenc LaTeX",
            extractor_version=converted.converter,
        )

    @staticmethod
    def _read_sidecar(path: Path, digest: str) -> str | None:
        """The ``arxiv_fetch`` sidecar (``<file>.meta.json``) when it describes exactly these bytes."""
        sidecar = path.with_name(path.name + ".meta.json")
        try:
            if sidecar.is_symlink() or not sidecar.is_file() or sidecar.stat().st_size > 65536:
                return None
            text = sidecar.read_text(encoding="utf-8")
            meta = json.loads(text)
        except (OSError, ValueError):
            return None
        if not isinstance(meta, dict) or meta.get("sha256") != digest:
            return None
        return text

    @staticmethod
    def _extract_text(content: bytes) -> ExtractedPdf:
        try:
            # "utf-8-sig" is strict UTF-8 that also drops one leading byte-order
            # mark. Editors such as Windows Notepad prepend a BOM; leaving it in
            # would put U+FEFF at the start of line 1 in raw.txt and every
            # downstream addressed view (and a BOM-only file would not look empty).
            text = content.decode("utf-8-sig", errors="strict")
        except UnicodeDecodeError as exc:
            raise ValidationError("source text is not valid UTF-8") from exc
        # Text files commonly use CRLF or legacy CR line endings. Keep the
        # original bytes as the source artifact, while giving downstream stages
        # one predictable newline convention.
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        if not text.strip():
            raise ValidationError("text source is empty")
        return ExtractedPdf(
            text=text,
            page_count=0,
            extractor="UTF-8 text",
            extractor_version="1",
        )

    @staticmethod
    def _stage_kind(stage: str) -> str:
        return stage.split(":", 1)[0]

    @staticmethod
    def _prompt(stage: str, phase: str = "main") -> str:
        kind = IngestService._stage_kind(stage)
        name = (
            f"bibliography_{phase}"
            if kind == "bibliography"
            else kind
        )
        return (
            files("paperclaw_mcp")
            .joinpath("prompts", f"{name}.md")
            .read_text(encoding="utf-8")
        )

    def _create_bibliography_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
    ) -> str:
        records = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        ranges = [
            {
                "start": int(region["content_start"][1:]),
                "end": int(region["content_end"][1:]),
            }
            for region in records["bibliographies"]
        ]
        task_id = self._task_id(database)
        if not ranges:
            self._skip_bibliography(
                database, run_id, revision_id, structure_task_id, task_id
            )
            return task_id
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, 'bibliography', 'pending', ?, ?, 'index', ?, ?, CAST(? AS JSON),
                   'normalized.structure.txt', 'normalized.bibliography.txt', ?
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                min(item["start"] for item in ranges),
                max(item["end"] for item in ranges),
                json.dumps(ranges),
                sha256(self._prompt("bibliography", "index").encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        return task_id

    def _create_front_matter_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        structure_text: str,
        structure_records: dict[str, Any],
    ) -> str | None:
        """Plan the parallel authors/affiliations task over the front matter of
        ``normalized.txt``: the paper start plus any footnote affiliation ranges
        (no task when the structure leaves no front region)."""
        spans = front_matter_scope(structure_text, structure_records)
        if not spans:
            return None
        task_id = self._task_id(database)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, 'front_matter', 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                   'normalized.txt', 'normalized.front_matter.txt', ?
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                min(start for start, _ in spans),
                max(end for _, end in spans),
                json.dumps([{"start": start, "end": end} for start, end in spans]),
                sha256(self._prompt("front_matter").encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        return task_id

    def _skip_bibliography(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        task_id: str,
    ) -> None:
        """Complete the bibliography stage for a paper without a reference list."""
        issues = [
            {
                "stage": "bibliography",
                "phase": "index",
                "code": "no_bibliography",
                "units": [],
                "resolution": "stage_skipped",
            }
        ]
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_ranges, input_artifact,
                   output_artifact, prompt_sha256, warning_count, issues,
                   accepted_at
               ) VALUES (
                   ?, ?, 'bibliography', 'accepted_with_warnings', ?, ?,
                   'enrich', CAST('[]' AS JSON), 'normalized.structure.txt',
                   'normalized.bibliography.txt', ?, 1, CAST(? AS JSON),
                   current_timestamp
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                sha256(self._prompt("bibliography", "index").encode()),
                json.dumps(issues),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        self.store.write_once_text(
            revision_id,
            "normalized.bibliography.txt",
            self.store.read_text(revision_id, "normalized.structure.txt"),
        )
        records = {
            "document": {
                "revision_id": revision_id,
                "stage": "bibliography",
                "status": "skipped_no_bibliography",
            },
            "bibliography_type": {
                "declared": "unknown",
                "observed": "unknown",
                "resolved": "unknown",
                "regions": {},
            },
            "references": [],
            "warnings": [],
        }
        self.store.write_once_text(
            revision_id,
            "bibliography.records.json",
            json.dumps(records, indent=2, sort_keys=True) + "\n",
        )
        citation_tasks = self._create_citation_tasks(
            database, run_id, revision_id, task_id
        )
        self._plan_matching(database, run_id, revision_id, task_id)
        if not citation_tasks:
            self._aggregate_citations(database, revision_id)

    def _create_citation_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> list[str]:
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        line_count = len(
            addressed_units(
                self.store.read_text(revision_id, "normalized.bibliography.txt")
            )
        )
        excluded: set[int] = set()
        for region in structure["bibliographies"]:
            first = int(
                (region.get("start_unit") or region["heading_unit"])[1:]
            )
            last = int(region["content_end"][1:])
            excluded.update(range(first, last + 1))

        units = addressed_units(
            self.store.read_text(revision_id, "normalized.bibliography.txt")
        )
        table = json.loads(self.store.read_text(revision_id, "bibliography.records.json"))
        fixed = len(self._prompt("citations")) + sum(
            len(ref["printed_text"]) + 12 for ref in table["references"]
        )
        # Context-only reads: each worker also reads the reference region.
        fixed += sum(len(units[n - 1]) + 6 for n in excluded if n <= len(units))
        budget = self._shard_budget_chars("citations", fixed)
        starts = {
            self._unit_line(section["source_units"][0])
            for section in structure["sections"]
            if section.get("source_units")
        }
        ranges = self._plan_shards(
            [len(unit) + 6 for unit in units],
            [line not in excluded for line in range(1, line_count + 1)],
            budget,
            starts,
        )

        task_ids: list[str] = []
        for ordinal, (first, last) in enumerate(ranges, 1):
            task_id = self._task_id(database)
            stage = f"citations:{ordinal:04d}"
            database.execute(
                """INSERT INTO tasks(
                       task_id, revision_id, stage, state, dependency_task_id,
                       max_attempts, phase, scope_start, scope_end, scope_ranges,
                       input_artifact, output_artifact, prompt_sha256
                   ) VALUES (
                       ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                       'normalized.bibliography.txt', 'normalized.citations.txt', ?
                   )""",
                [
                    task_id,
                    revision_id,
                    stage,
                    bibliography_task_id,
                    _MAX_ATTEMPTS,
                    first,
                    last,
                    json.dumps([{"start": first, "end": last}]),
                    sha256(self._prompt("citations").encode()),
                ],
            )
            database.execute(
                "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
                [run_id, task_id],
            )
            task_ids.append(task_id)
        return task_ids

    def _shard_budget_chars(self, kind: str, fixed_chars: int) -> int:
        """Source chars one worker may be given: context tokens minus fixed
        overhead minus margin, divided by the stage's re-emit factor."""
        tokens = min(self.settings.worker_context_tokens, _PEAK_TARGET_TOKENS)
        overhead = (fixed_chars + _SYSTEM_PROMPT_CHARS) / _CHARS_PER_TOKEN
        usable = max((tokens - overhead) * (1 - _CONTEXT_MARGIN), tokens * 0.1)
        return int(usable / _STAGE_FACTOR.get(kind, 1.0) * _CHARS_PER_TOKEN)

    @staticmethod
    def _plan_shards(
        costs: list[int], available: list[bool], budget: int, boundaries: set[int]
    ) -> list[tuple[int, int]]:
        """Line ranges (1-based, inclusive) of at most `budget` chars over the
        available lines; one range per contiguous block when it fits. A cut
        prefers the last section start in the second half of the shard."""
        ranges: list[tuple[int, int]] = []
        start: int | None = None
        used = 0
        for line in range(1, len(costs) + 2):
            ok = line <= len(costs) and available[line - 1]
            if start is not None and ok and used + costs[line - 1] > budget and line > start:
                cut = line
                for candidate in range(line, (start + line) // 2, -1):
                    if candidate in boundaries:
                        cut = candidate
                        break
                ranges.append((start, cut - 1))
                start = cut
                used = sum(costs[start - 1 : line - 1])
            if not ok:
                if start is not None:
                    ranges.append((start, line - 1))
                start, used = None, 0
                continue
            if start is None:
                start, used = line, 0
            used += costs[line - 1]
        return ranges

    @staticmethod
    def _decode_ranges(value: Any) -> list[dict[str, int]]:
        ranges = json.loads(value) if isinstance(value, str) else value
        return list(ranges or [])

    @staticmethod
    def _unit_line(unit: str) -> int:
        return int(unit[1:])

    @classmethod
    def _record_in_ranges(
        cls,
        record: dict[str, Any],
        ranges: list[dict[str, int]],
    ) -> bool:
        lines = [cls._unit_line(unit) for unit in record["source_units"]]
        return bool(lines) and any(
            item["start"] <= min(lines) and max(lines) <= item["end"]
            for item in ranges
        )

    def _create_structured_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        *,
        stage: str,
        dependency_task_id: str,
        ranges: list[dict[str, int]],
        output_artifact: str,
    ) -> str:
        task_id = self._task_id(database)
        kind = self._stage_kind(stage)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                   'normalized.citations.txt', ?, ?
               )""",
            [
                task_id,
                revision_id,
                stage,
                dependency_task_id,
                _MAX_ATTEMPTS,
                min(item["start"] for item in ranges),
                max(item["end"] for item in ranges),
                json.dumps(ranges),
                output_artifact,
                sha256(self._prompt(kind).encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        database.execute(
            "UPDATE tasks SET format_version = ? WHERE task_id = ?",
            [self.task_format, task_id],
        )
        return task_id

    def _create_enrichment_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        dependency_task_id: str,
        citations: dict[str, Any],
    ) -> list[str]:
        created: list[str] = []
        citation_rows = database.execute(
            """SELECT task_id, scope_ranges
               FROM tasks
               WHERE revision_id = ? AND stage LIKE 'citations:%'
               ORDER BY scope_start, stage""",
            [revision_id],
        ).fetchall()
        all_ranges: list[dict[str, int]] = []
        context_ordinal = 0
        for citation_task_id, scope_value in citation_rows:
            ranges = self._decode_ranges(scope_value)
            all_ranges.extend(ranges)
            assigned = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            if not assigned:
                continue
            context_ordinal += 1
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"citation_contexts:{context_ordinal:04d}",
                    dependency_task_id=citation_task_id,
                    ranges=ranges,
                    output_artifact="citation_contexts.json",
                )
            )

        if not all_ranges:
            line_count = len(
                addressed_units(
                    self.store.read_text(revision_id, "normalized.citations.txt")
                )
            )
            all_ranges = [{"start": 1, "end": line_count}]

        created.append(
            self._create_structured_task(
                database,
                run_id,
                revision_id,
                stage="summaries:paper",
                dependency_task_id=dependency_task_id,
                ranges=all_ranges,
                output_artifact="summaries.json",
            )
        )

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        sections = [
            section
            for section in structure["sections"]
            if section.get("role") not in {"references", "bibliography", "front_matter"}
            and section.get("source_units")
        ]
        text_units = addressed_units(
            self.store.read_text(revision_id, "normalized.citations.txt")
        )
        budget = self._shard_budget_chars(
            "summaries", len(self._prompt("summaries"))
        )
        batches: list[list[dict[str, Any]]] = []
        current: list[dict[str, Any]] = []
        current_size = 0
        for section in sections:
            section_size = sum(
                len(text_units[self._unit_line(u) - 1]) + 6
                for u in section["source_units"]
            )
            if current and current_size + section_size > budget:
                batches.append(current)
                current, current_size = [], 0
            current.append(section)
            current_size += section_size
        if current:
            batches.append(current)

        for ordinal, batch in enumerate(batches, 1):
            ranges = [
                {
                    "start": self._unit_line(section["source_units"][0]),
                    "end": self._unit_line(section["source_units"][-1]),
                }
                for section in batch
            ]
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"summaries:sections:{ordinal:04d}",
                    dependency_task_id=dependency_task_id,
                    ranges=ranges,
                    output_artifact="summaries.json",
                )
            )
        return created

    def _structured_assignment(
        self,
        revision_id: str,
        stage: str,
        ranges: list[dict[str, int]],
    ) -> dict[str, Any]:
        kind = self._stage_kind(stage)
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        if kind == "citation_contexts":
            citations = json.loads(
                self.store.read_text(revision_id, "citations.json")
            )
            occurrences = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            wanted = {
                reference_id
                for occurrence in occurrences
                for reference_id in occurrence.get("reference_ids", [])
            }
            return {
                "kind": "citation_contexts",
                "occurrences": occurrences,
                "references": [
                    {
                        "reference_id": reference["reference_id"],
                        "handle": reference["handle"],
                        "printed_text": reference.get("printed_text"),
                    }
                    for reference in citations.get("references", [])
                    if reference["reference_id"] in wanted
                ],
            }
        if kind == "summaries":
            assignment_kind = "paper" if stage == "summaries:paper" else "sections"
            sections = [
                section
                for section in structure["sections"]
                if section.get("role") not in {"references", "bibliography", "front_matter"}
                and self._record_in_ranges(section, ranges)
            ]
            return {
                "kind": assignment_kind,
                "revision_id": revision_id,
                "sections": sections,
            }
        raise ValidationError(f"unsupported structured task stage: {stage}")

    def _waiver_rejection(self) -> str | None:
        """Why an isolation waiver is not allowed for this root, or None if it is."""
        if load_synthetic_root_marker(self.settings.root) is None:
            return (
                "isolation_waiver is only allowed for a prepared synthetic "
                f"live-ingestion root; {SYNTHETIC_ROOT_MARKER} not found or invalid"
            )
        violation = synthetic_inbox_violation(self.settings.root)
        if violation is not None:
            return (
                "isolation_waiver is only allowed while the inbox holds only the "
                f"synthetic fixture: {violation}"
            )
        return None

    def _enqueue_imports(self, run_id: str) -> None:
        """Hash the inbox and queue every unknown file for conversion."""
        with self._database() as database:
            waiver = bool(self._require_run(database, run_id)[6])
        if waiver:
            # Every import path (start and resume) passes here; a waived run may
            # never import anything but the synthetic fixture.
            violation = synthetic_inbox_violation(self.settings.root)
            if violation is not None:
                raise ValidationError(
                    "isolation_waiver run refuses to import: the inbox no longer "
                    f"holds only the synthetic fixture: {violation}"
                )
        entries: list[tuple[str, str, int, int]] = []
        seen: set[str] = set()
        for source in sorted(self.settings.inbox.iterdir()):
            if (
                source.suffix.lower() not in _IMPORT_SUFFIXES
                or source.is_symlink()
                or not source.is_file()
            ):
                continue
            before = source.stat()
            content = source.read_bytes()
            after = source.stat()
            if (before.st_size, before.st_mtime_ns) != (
                after.st_size,
                after.st_mtime_ns,
            ):
                raise ValidationError(f"source changed while importing: {source.name}")
            digest = sha256(content)
            if waiver and digest != SYNTHETIC_FIXTURE_SHA256:
                raise ValidationError(
                    "isolation_waiver run refuses to import a file that is not "
                    f"the synthetic fixture: {source.name}"
                )
            if digest in seen:
                continue
            seen.add(digest)
            entries.append((source.name, digest, len(content), after.st_mtime_ns))
        with self._database() as database:
            # A resume retries earlier failures by re-reading the inbox.
            database.execute(
                "DELETE FROM run_imports WHERE run_id = ? AND state = 'failed'",
                [run_id],
            )
            active = {
                row[0]
                for row in database.execute(
                    "SELECT sha256 FROM run_imports WHERE run_id = ? AND state IN ('queued', 'converting')",
                    [run_id],
                ).fetchall()
            }
            for name, digest, size, mtime in entries:
                if digest in active or database.execute(
                    "SELECT 1 FROM sources WHERE sha256 = ?", [digest]
                ).fetchone() is not None:
                    continue
                database.execute(
                    "INSERT INTO run_imports(import_id, run_id, source_name, sha256, byte_count, mtime_ns) VALUES (?, ?, ?, ?, ?, ?)",
                    [self._identifier("imp"), run_id, name, digest, size, mtime],
                )
            self._finish_scan(database, run_id)

    @staticmethod
    def _finish_scan(database: Any, run_id: str) -> None:
        """Mark the scan complete once no file is queued or converting."""
        pending, failed = database.execute(
            """SELECT count(*) FILTER (WHERE state IN ('queued', 'converting')),
                      count(*) FILTER (WHERE state = 'failed')
               FROM run_imports WHERE run_id = ?""",
            [run_id],
        ).fetchone()
        if pending:
            return
        if failed:
            error = database.execute(
                "SELECT error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY updated_at, import_id LIMIT 1",
                [run_id],
            ).fetchone()[0]
            database.execute(
                "UPDATE ingest_runs SET scan_complete = false, last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
                [error.split(":", 1)[0], run_id],
            )
        else:
            database.execute(
                "UPDATE ingest_runs SET scan_complete = true, last_error = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )

    def _claim_import(self, run_id: str | None) -> tuple[Any, ...] | None:
        with self._database() as database:
            row = database.execute(
                """SELECT i.import_id, i.run_id, i.source_name, i.sha256, r.isolation_waiver
                   FROM run_imports i JOIN ingest_runs r ON r.run_id = i.run_id
                   WHERE i.state = 'queued' AND (? IS NULL OR i.run_id = ?)
                   ORDER BY i.created_at, i.source_name, i.import_id LIMIT 1""",
                [run_id, run_id],
            ).fetchone()
            if row is not None:
                database.execute(
                    "UPDATE run_imports SET state = 'converting', claimed_by = ?, claimed_at = ?, updated_at = current_timestamp WHERE import_id = ?",
                    [self._owner, _utcnow(), row[0]],
                )
            return row

    def _process_import(self, row: tuple[Any, ...]) -> Exception | None:
        """Convert one claimed file; the database lock is held only for writes."""
        import_id, run_id, name, digest, waiver = row
        try:
            path = self.settings.inbox / name
            if path.is_symlink() or not path.is_file():
                raise ValidationError(f"source disappeared while importing: {name}")
            before = path.stat()
            content = path.read_bytes()
            after = path.stat()
            if (
                (before.st_size, before.st_mtime_ns)
                != (after.st_size, after.st_mtime_ns)
                or sha256(content) != digest
            ):
                raise ValidationError(f"source changed while importing: {name}")
            if waiver and digest != SYNTHETIC_FIXTURE_SHA256:
                raise ValidationError(
                    "isolation_waiver run refuses to import a file that is not "
                    f"the synthetic fixture: {name}"
                )
            suffix = path.suffix.lower()
            if suffix == ".pdf":
                extracted = self._extract_pdf(content)
            elif suffix in _LATEX_SUFFIXES:
                extracted = self._extract_latex(content)
            else:
                extracted = self._extract_text(content)
            sidecar = self._read_sidecar(path, digest)
            with self._database() as database:
                if (
                    database.execute(
                        "SELECT source_id FROM sources WHERE sha256 = ?", [digest]
                    ).fetchone()
                    is not None
                ):
                    database.execute(
                        "UPDATE run_imports SET state = 'skipped', updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
                        [import_id],
                    )
                    self._finish_scan(database, run_id)
                    return None
                self._write_import(
                    database, import_id, run_id, name, suffix, digest, content, extracted, sidecar
                )
                self._finish_scan(database, run_id)
            return None
        except Exception as exc:
            try:
                with self._database() as database:
                    database.execute(
                        "UPDATE run_imports SET state = 'failed', error = ?, updated_at = current_timestamp WHERE import_id = ?",
                        [f"{type(exc).__name__}: {exc}", import_id],
                    )
                    self._finish_scan(database, run_id)
            except Exception:
                logging.getLogger(__name__).exception("could not record import failure")
            return exc
        finally:
            self._import_changed.set()

    def _write_import(
        self,
        database: Any,
        import_id: str,
        run_id: str,
        name: str,
        suffix: str,
        digest: str,
        content: bytes,
        extracted: ExtractedPdf,
        sidecar: str | None = None,
    ) -> None:
        source_id, ingest_id, revision_id = (
            self._identifier("src"),
            self._identifier("ing"),
            self._identifier("rev"),
        )
        normalized = addressed_view(
            self._normalize(
                extracted.text, unescape_entities=extracted.extractor == "Docling"
            )
        )
        self.store.write_once_bytes(revision_id, f"source{suffix}", content)
        self.store.write_once_text(revision_id, "raw.txt", extracted.text)
        if sidecar is not None:
            self.store.write_once_text(revision_id, "source.meta.json", sidecar)
        self.store.write_once_text(revision_id, "normalized.txt", normalized)
        database.execute(
            "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
            [source_id, digest, name, len(content)],
        )
        database.execute(
            "INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version, page_count, source_complete, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                revision_id,
                source_id,
                ingest_id,
                extracted.extractor,
                extracted.extractor_version,
                extracted.page_count,
                True,
                "processing",
            ],
        )
        structure_task = self._task_id(database)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, max_attempts,
                   phase, input_artifact, output_artifact,
                   input_sha256, prompt_sha256
               ) VALUES (
                   ?, ?, 'structure', 'pending', ?, 'main',
                   'normalized.txt', 'normalized.structure.txt', ?, ?
               )""",
            [
                structure_task,
                revision_id,
                _MAX_ATTEMPTS,
                sha256(normalized.encode()),
                sha256(self._prompt("structure").encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, structure_task],
        )
        database.execute(
            "UPDATE run_imports SET state = 'imported', revision_id = ?, updated_at = current_timestamp WHERE import_id = ?",
            [revision_id, import_id],
        )

    def _drain_imports(self, run_id: str) -> None:
        """Synchronous mode: convert this run's queue; the first failure raises."""
        while (row := self._claim_import(run_id)) is not None:
            error = self._process_import(row)
            if error is not None:
                with self._database() as database:
                    database.execute(
                        "DELETE FROM run_imports WHERE run_id = ? AND state = 'queued'",
                        [run_id],
                    )
                raise error

    def _ensure_converter(self) -> None:
        with self._thread_lock:
            if self._converter_thread is None or not self._converter_thread.is_alive():
                self._converter_thread = threading.Thread(
                    target=self._converter_loop,
                    name="paperclaw-import-converter",
                    daemon=True,
                )
                self._converter_thread.start()

    def _converter_loop(self) -> None:
        failures = 0
        delay = self._converter_backoff
        while True:
            with self._thread_lock:
                try:
                    row = self._claim_import(None)
                    failed = False
                except Exception:
                    logging.getLogger(__name__).exception("import claim failed")
                    row, failed = None, True
                if row is None and (not failed or failures >= _CONVERTER_RETRY_LIMIT):
                    self._converter_thread = None
                    return
            if failed:
                # Rows may still be queued: back off and retry instead of
                # leaving them with no converter.
                failures += 1
                time.sleep(delay)
                delay = min(delay * 2, 5.0)
                continue
            failures, delay = 0, self._converter_backoff
            self._process_import(row)

    def _start_imports(self, run_id: str) -> None:
        if self._background_imports:
            self._ensure_converter()
        else:
            self._drain_imports(run_id)

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _reset_stale_imports(self, database: Any, run_id: str | None) -> int:
        """Requeue converting rows whose owner is gone; never touch a live claim.

        A row is stale when this instance owns it but its converter thread is
        not running, when its owner process is dead, when it has no recorded
        owner (legacy), or when the claim is older than the claim timeout.
        """
        thread = self._converter_thread
        local_alive = (
            self._background_imports and thread is not None and thread.is_alive()
        )
        cutoff = _utcnow() - timedelta(seconds=_IMPORT_CLAIM_TIMEOUT_SECONDS)
        query = "SELECT import_id, claimed_by, claimed_at FROM run_imports WHERE state = 'converting'"
        params: list[Any] = []
        if run_id is not None:
            query += " AND run_id = ?"
            params.append(run_id)
        stale: list[str] = []
        for import_id, owner, claimed_at in database.execute(query, params).fetchall():
            if owner is None or claimed_at is None or claimed_at < cutoff:
                stale.append(import_id)
            elif owner == self._owner:
                if not local_alive:
                    stale.append(import_id)
            else:
                try:
                    pid = int(owner.split(":", 1)[0])
                except ValueError:
                    stale.append(import_id)
                    continue
                if not self._pid_alive(pid):
                    stale.append(import_id)
        for import_id in stale:
            database.execute(
                "UPDATE run_imports SET state = 'queued', claimed_by = NULL, claimed_at = NULL, updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
                [import_id],
            )
        return len(stale)

    def _recover_imports(self, run_id: str) -> None:
        """Rows left converting by a dead owner go back to the queue."""
        with self._database() as database:
            self._reset_stale_imports(database, run_id)

    def _revive_converter(self, run_id: str) -> None:
        """Background mode: restart a dead converter while this run has queued files."""
        if not self._background_imports:
            return
        thread = self._converter_thread
        if thread is not None and thread.is_alive():
            return
        with self._database() as database:
            self._reset_stale_imports(database, run_id)
            queued = database.execute(
                "SELECT count(*) FROM run_imports WHERE run_id = ? AND state = 'queued'",
                [run_id],
            ).fetchone()[0]
        if queued:
            self._ensure_converter()

    def ingest(
        self,
        debug: bool = True,
        isolation_waiver: bool = False,
        dispatch: str = "host",
        autopilot: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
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
            with self._database() as database:
                database.execute(
                    "INSERT INTO ingest_runs(run_id, debug, isolation_waiver) VALUES (?, ?, ?)",
                    [run_id, enabled, isolation_waiver],
                )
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
            database.execute(
                "UPDATE ingest_runs SET state = 'blocked', last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
                [type(error).__name__, run_id],
            )

    @_traced
    def inbox_scan(self) -> list[dict[str, str]]:
        """Compatibility import entry point; each scan still creates a resumable run."""
        return self.ingest()["imported"]

    @staticmethod
    def _require_run(database: Any, run_id: str) -> tuple[Any, ...]:
        row = database.execute(
            "SELECT state, debug, scan_complete, blocked_reason, last_error, created_at, isolation_waiver FROM ingest_runs WHERE run_id = ?",
            [run_id],
        ).fetchone()
        if row is None:
            raise ValidationError("unknown run_id")
        return row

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
        marks = ", ".join("?" * len(revision_ids))
        for revision_id, task_id, value in database.execute(
            f"""SELECT revision_id, task_id, issues FROM tasks
                WHERE revision_id IN ({marks}) AND issues IS NOT NULL
                ORDER BY created_at, task_id""",
            revision_ids,
        ).fetchall():
            found[revision_id][0].extend(
                {"task_id": task_id, **issue} for issue in json.loads(value)
            )
        self._ensure_comments(database)
        for revision_id, task_id, kind, comment in database.execute(
            f"""SELECT revision_id, task_id, kind, comment FROM revision_comments
                WHERE revision_id IN ({marks}) ORDER BY created_at, comment_id""",
            revision_ids,
        ).fetchall():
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
        run = self._require_run(database, run_id)
        waiver = bool(run[6])
        now = _utcnow()
        # Load: the only reads; derive and render below work on these values.
        rows = self._snapshot_task_rows(database, run_id)
        revisions = database.execute(
            """SELECT DISTINCT r.source_id, r.ingest_id, r.revision_id, r.status
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions r ON r.revision_id = t.revision_id WHERE rt.run_id = ?
                 AND r.status <> 'superseded'
               ORDER BY r.revision_id""",
            [run_id],
        ).fetchall()
        imports, failed_files = self._load_imports(database, run_id)
        review_inputs = self._load_review_inputs(database, revisions)
        worker_rows = database.execute(
            "SELECT task_id, worker_id, outcome FROM run_workers WHERE run_id = ? ORDER BY created_at, association_id",
            [run_id],
        ).fetchall()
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
        return database.execute(
            f"""SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts,
                      t.max_attempts, t.lease_expires_at,
                      t.claim_token IS NOT NULL, t.phase,
                      t.scope_start, t.scope_end, t.warning_count, t.offered_at,
                      COALESCE({_READY_PREDICATE}, false)
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions rev ON rev.revision_id = t.revision_id
               LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
               WHERE rt.run_id = ? AND rev.status NOT IN ('not_a_paper', 'superseded')
               ORDER BY (t.stage = 'front_matter'), t.created_at, t.task_id""",
            [run_id],
        ).fetchall()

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
        for import_state, import_count in database.execute(
            "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state",
            [run_id],
        ).fetchall():
            if import_state in imports:
                imports[import_state] = import_count
        failed_files = (
            database.execute(
                "SELECT source_name, error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY source_name",
                [run_id],
            ).fetchall()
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
                database.execute(
                    "UPDATE tasks SET offered_at = ? WHERE task_id = ?",
                    [now, item["task_id"]],
                )
        if state != run[0] and not peek:
            database.execute(
                "UPDATE ingest_runs SET state = ?, updated_at = current_timestamp, finished_at = CASE WHEN ? = 'completed' THEN current_timestamp ELSE NULL END WHERE run_id = ?",
                [state, state, run_id],
            )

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
                for row in database.execute(
                    f"""SELECT t.task_id
                       FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                       LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
                       WHERE rt.run_id = ? AND {_READY_PREDICATE}
                         AND (t.offered_at IS NULL OR t.offered_at <= ?)""",
                    [run_id, _utcnow() - timedelta(seconds=self.offer_seconds)],
                ).fetchall()
            )
            imports = tuple(
                database.execute(
                    "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state ORDER BY state",
                    [run_id],
                ).fetchall()
            )
            tasks = tuple(
                database.execute(
                    """SELECT t.state, count(*) FROM run_tasks rt
                       JOIN tasks t ON t.task_id = rt.task_id
                       WHERE rt.run_id = ? GROUP BY t.state ORDER BY t.state""",
                    [run_id],
                ).fetchall()
            )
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

    @_traced
    def ingest_status(
        self,
        run_id: str | None = None,
        verbose: bool = False,
        wait_seconds: float = 0,
        full_review: bool = False,
    ) -> dict[str, Any]:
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
            run_ids = [
                row[0]
                for row in database.execute(
                    "SELECT run_id FROM ingest_runs WHERE state <> 'completed' ORDER BY created_at, run_id"
                ).fetchall()
            ]
            snapshots = [
                self._snapshot(database, item, peek=True) for item in run_ids
            ]
            completed = database.execute(
                "SELECT count(*) FROM ingest_runs WHERE state = 'completed'"
            ).fetchone()[0]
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
                database.execute("UPDATE revisions SET status = 'removed' WHERE revision_id = ?", [result["revision_id"]])
                database.execute("DELETE FROM finalize_outcomes WHERE revision_id = ?", [result["revision_id"]])
                database.execute(
                    "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, 'removed', CAST(? AS JSON))",
                    [result["revision_id"], json.dumps({"publication_id": publication_id, "reason": reason, "repoint_to": repoint_to})],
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
            row = database.execute(
                "SELECT target_publication_id FROM revisions WHERE revision_id = ?", [revision_id]
            ).fetchone()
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
            **extra,
        )
        if result["state"] == "skipped_duplicate":
            with self._database() as database:
                database.execute(
                    "DELETE FROM finalize_outcomes WHERE revision_id = ?", [revision_id]
                )
                database.execute(
                    "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, 'skipped_duplicate', CAST(? AS JSON))",
                    [revision_id, json.dumps({"duplicate_of": result["duplicate_of"]})],
                )
        hold_close: dict[str, Any] = {}
        if result["state"] != "skipped_duplicate":
            try:  # manual path only; the corpus commit is done, so never raise from here
                self._close_holds_on_finalize(revision_id)
            except Exception as exc:
                _LOG.warning("closing holds of %s after finalize failed: %s", revision_id, exc)
                hold_close["hold_close_error"] = f"{type(exc).__name__}: {exc}"
        return {
            **result,
            **hold_close,
            "revision_id": revision_id,
            "ingestion_state": "completed",
            "publication_state": result["state"],
            "source_archive": self._archive_source(revision_id),
        }

    def _close_holds_on_finalize(self, revision_id: str) -> None:
        """A published revision no longer counts as held in its autopilot run: resolve its open
        escalations ('finalized_manually') and mark it finalized for run_status. Run DB only."""
        with self._database() as database:
            open_ = database.execute(
                "SELECT escalation_id FROM run_escalations WHERE revision_id = ? AND scope = 'revision' AND resolved_at IS NULL",
                [revision_id],
            ).fetchall()
            if not open_:
                return
            database.execute(
                "UPDATE run_escalations SET resolved_at = ?, resolution = 'finalized_manually' "
                "WHERE revision_id = ? AND scope = 'revision' AND resolved_at IS NULL",
                [_utcnow(), revision_id],
            )
            self._add_comment(database, revision_id, "auto_finalize_done", "finalized manually: published")

    def _archive_source(self, revision_id: str) -> dict[str, Any]:
        """Move a finalized revision's inbox file to processed/<source_id>_<name>.

        Runs after the corpus commit, so it never fails finalization: an inbox
        file that is gone or no longer matches the imported bytes stays put.
        """
        with self._database() as database:
            row = database.execute(
                """SELECT s.source_id, s.sha256, s.source_name, s.archived_path
                   FROM sources s JOIN revisions r ON r.source_id = s.source_id
                   WHERE r.revision_id = ?""",
                [revision_id],
            ).fetchone()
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
            database.execute(
                "UPDATE sources SET archived_path = ?, archived_at = ? WHERE source_id = ?",
                [relative, _utcnow(), source_id],
            )
        return {"state": "archived", "path": relative}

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

    # SET fragment that drops a task's claim, lease and offer (the old token is stale).
    _CLAIM_CLEARED = "claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL, offered_at = NULL"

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
        marker = database.execute(
            "SELECT offered_at FROM tasks WHERE task_id = ?", [task_id]
        ).fetchone()
        counted = bool(marker and marker[0] == _ATTEMPT_COUNTED)
        attempt = attempts if counted else attempts + 1
        state = "aborted" if attempt >= maximum else "retry_required"
        database.execute(
            f"UPDATE tasks SET attempts = ?, state = ?, {self._CLAIM_CLEARED} WHERE task_id = ?",
            [attempt, state, task_id],
        )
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
        previous = database.execute(
            "SELECT outcome FROM task_submissions WHERE task_id = ? ORDER BY created_at DESC, attempt DESC LIMIT 1",
            [task_id],
        ).fetchone()
        if code == "not_a_paper" and previous is not None and previous[0] == outcome:
            # A second independent worker agrees: exclude the revision.
            attempt = attempts + 1
            database.execute(
                f"UPDATE tasks SET attempts = ?, state = 'excluded', {self._CLAIM_CLEARED} WHERE task_id = ?",
                [attempt, task_id],
            )
            self._record_submission(
                database, task_id, attempt, reason, outcome,
                [{"code": code, "reason": reason}],
            )
            database.execute(
                f"""UPDATE tasks SET state = 'excluded', {self._CLAIM_CLEARED}
                    WHERE revision_id = ? AND task_id <> ?
                      AND state NOT IN ('accepted', 'accepted_with_warnings')""",
                [revision_id, task_id],
            )
            database.execute(
                "UPDATE revisions SET status = 'not_a_paper' WHERE revision_id = ?",
                [revision_id],
            )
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
        row = database.execute(
            "SELECT revision_id, state, issues, warning_count FROM tasks WHERE task_id = ? AND stage = 'front_matter'",
            [task_id],
        ).fetchone()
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
        database.execute(
            f"""UPDATE tasks
               SET state = 'accepted_with_warnings', accepted_at = current_timestamp,
                   accepted_content = '', warning_count = ?, issues = CAST(? AS JSON),
                   {self._CLAIM_CLEARED}
               WHERE task_id = ?""",
            [(warning_count or 0) + 1, json.dumps(merged), task_id],
        )
        self._complete_revision(database, revision_id)
        return "accepted_with_warnings"

    def _not_a_paper_reason(self, database: Any, revision_id: str) -> str | None:
        row = database.execute(
            """SELECT s.content FROM task_submissions s
               JOIN tasks t ON t.task_id = s.task_id
               WHERE t.revision_id = ? AND s.outcome = 'declined_not_a_paper'
               ORDER BY s.created_at DESC, s.attempt DESC LIMIT 1""",
            [revision_id],
        ).fetchone()
        return row[0] if row else None

    def _recover(self, database: Any, run_id: str) -> list[str]:
        rows = database.execute(
            """SELECT t.task_id, t.attempts, t.max_attempts, t.claim_token IS NOT NULL
               FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? AND t.state = 'running'
                 AND (t.claim_token IS NULL OR t.lease_expires_at IS NULL OR t.lease_expires_at <= ?)""",
            [run_id, _utcnow()],
        ).fetchall()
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
            database.execute(
                f"UPDATE tasks SET state = ?, {self._CLAIM_CLEARED} WHERE task_id = ?",
                [state, task_id],
            )
        database.execute(
            """UPDATE tasks SET state = 'pending' WHERE state = 'blocked'
               AND task_id IN (
                   SELECT child.task_id
                   FROM tasks child
                   JOIN tasks parent
                     ON parent.task_id = child.dependency_task_id
                   WHERE parent.state IN ('accepted', 'accepted_with_warnings')
               )"""
        )
        abandoned = database.execute(
            """SELECT t.task_id FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? AND t.stage = 'front_matter' AND t.state = 'aborted'""",
            [run_id],
        ).fetchall()
        for (task_id,) in abandoned:
            self._settle_front_matter(database, task_id)
        return [row[0] for row in rows]

    def _reopen_revision(
        self, database: Any, run_id: str, revision_id: str
    ) -> None:
        """Put an excluded not_a_paper revision back into the run (user's call)."""
        row = database.execute(
            """SELECT r.status FROM revisions r WHERE r.revision_id = ?
               AND r.revision_id IN (
                   SELECT t.revision_id FROM tasks t
                   JOIN run_tasks rt ON rt.task_id = t.task_id
                   WHERE rt.run_id = ?)""",
            [revision_id, run_id],
        ).fetchone()
        if row is None or row[0] != "not_a_paper":
            raise ValidationError(
                "reopen_revision must name a not_a_paper revision of this run"
            )
        for (task_id,) in database.execute(
            "SELECT task_id FROM tasks WHERE revision_id = ? AND state = 'excluded'",
            [revision_id],
        ).fetchall():
            database.execute(
                "UPDATE tasks SET state = 'pending', attempts = 0, offered_at = NULL WHERE task_id = ?",
                [task_id],
            )
            self._record_submission(database, task_id, 0, "", "reopened", [])
        database.execute(
            "UPDATE revisions SET status = 'processing' WHERE revision_id = ?",
            [revision_id],
        )

    # ---- failed-task settling, revision comments, auto-finalize ----------
    @staticmethod
    def _ensure_comments(database: Any) -> None:
        database.execute(
            """CREATE TABLE IF NOT EXISTS revision_comments (
                   comment_id VARCHAR PRIMARY KEY,
                   revision_id VARCHAR NOT NULL,
                   task_id VARCHAR,
                   kind VARCHAR NOT NULL,
                   comment VARCHAR NOT NULL,
                   created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
               )"""
        )

    def _add_comment(
        self,
        database: Any,
        revision_id: str,
        kind: str,
        comment: str,
        task_id: str | None = None,
    ) -> None:
        self._ensure_comments(database)
        database.execute(
            "INSERT INTO revision_comments(comment_id, revision_id, task_id, kind, comment) VALUES (?, ?, ?, ?, ?)",
            [self._identifier("cmt"), revision_id, task_id, kind, comment[:1000]],
        )

    def _settle_exhausted(self, run_id: str) -> list[str]:
        """Accept every exhausted (aborted) task of the run in degraded form.

        A failed, declined (cannot_complete) or lease-exhausted task must not
        hold its revision: the stage is accepted with the best usable result
        (see _degrade), a ``failed: <reason>`` comment is stored on the
        revision and the revision then reaches ready-to-finalize."""
        with self._database() as database:
            rows = database.execute(
                """SELECT t.task_id, t.revision_id, t.stage, t.max_attempts
                   FROM tasks t JOIN run_tasks rt ON rt.task_id = t.task_id
                   WHERE rt.run_id = ? AND t.state = 'aborted'
                     AND t.stage <> 'front_matter'
                   ORDER BY t.created_at, t.task_id""",
                [run_id],
            ).fetchall()
            plans = []
            for task_id, revision_id, stage, maximum in rows:
                last = database.execute(
                    "SELECT outcome, diagnostics FROM task_submissions WHERE task_id = ? ORDER BY created_at DESC, attempt DESC LIMIT 1",
                    [task_id],
                ).fetchone()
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
                database.execute(
                    """UPDATE tasks SET state = 'running', attempts = ?, claim_token = ?,
                           claimed_at = ?, lease_expires_at = ?
                       WHERE task_id = ?""",
                    [maximum - 1, token, _utcnow(), _utcnow() + timedelta(seconds=300), task_id],
                )
                plans.append((task_id, revision_id, stage, token, reason))
        settled = []
        for task_id, revision_id, stage, token, reason in plans:
            try:
                self.submit_task(task_id, "", token, failure_reason=reason)
            except Exception as exc:  # leave the task visibly exhausted
                reason = f"{reason} (settle error {type(exc).__name__})"
            with self._database() as database:
                state = database.execute(
                    "SELECT state FROM tasks WHERE task_id = ?", [task_id]
                ).fetchone()[0]
                if state in {"accepted", "accepted_with_warnings", "pending"}:
                    self._add_comment(
                        database, revision_id, "failed", f"failed: {reason}", task_id
                    )
                    settled.append(task_id)
                else:
                    database.execute(
                        "UPDATE tasks SET state = 'aborted', attempts = max_attempts, claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL WHERE task_id = ?",
                        [task_id],
                    )
                    self._record_submission(
                        database, task_id, self._attempts(database, task_id),
                        reason, "settle_failed", [{"code": "settle_failed", "reason": reason}],
                    )
        return settled

    @staticmethod
    def _attempts(database: Any, task_id: str) -> int:
        return database.execute(
            "SELECT attempts FROM tasks WHERE task_id = ?", [task_id]
        ).fetchone()[0]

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
            ready = [
                row[0]
                for row in database.execute(
                    """SELECT DISTINCT r.revision_id FROM run_tasks rt
                       JOIN tasks t ON t.task_id = rt.task_id
                       JOIN revisions r ON r.revision_id = t.revision_id
                       WHERE rt.run_id = ?
                         AND r.status IN ('ready_to_finalize', 'ready_to_finalize_with_warnings')
                         AND NOT EXISTS (SELECT 1 FROM revision_comments c
                                         WHERE c.revision_id = r.revision_id
                                           AND (c.kind LIKE 'auto_finalize%'
                                                OR c.kind = 'needs_review'))
                       ORDER BY r.revision_id""",
                    [run_id],
                ).fetchall()
            ]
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
            if database.execute(
                "SELECT count(*) FROM revision_comments WHERE revision_id = ? AND kind = 'finalize_deferred' "
                "AND created_at > current_timestamp::TIMESTAMP - to_seconds(CAST(? AS DOUBLE))",
                [revision_id, float(LOCK_RETRY_GATE_SECONDS)],
            ).fetchone()[0]:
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
            n = database.execute(
                "SELECT count(*) FROM revision_comments WHERE revision_id = ? AND kind = 'finalize_deferred'",
                [revision_id],
            ).fetchone()[0] + 1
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
        database.execute(
            "UPDATE revision_comments SET kind = 'finalize_deferred_closed' "
            "WHERE revision_id = ? AND kind = 'finalize_deferred'", [revision_id],
        )
        self._add_comment(database, revision_id, kind, text)
        return {"revision_id": revision_id, "result": kind}

    @staticmethod
    def _skipped_stages(database: Any, revision_id: str) -> list[str]:
        """Stages of the revision closed with a `stage_skipped` resolution."""
        found: list[str] = []
        for (value,) in database.execute(
            "SELECT issues FROM tasks WHERE revision_id = ? AND issues IS NOT NULL",
            [revision_id],
        ).fetchall():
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
        row = database.execute(
            "SELECT target_publication_id FROM revisions WHERE revision_id = ?", [revision_id]
        ).fetchone()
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
        return IngestService._collapse_units(lines + others)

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
                row = database.execute(
                    "SELECT revision_id FROM revisions WHERE status = 'maintenance' AND (revision_id = ? OR ingest_id = ?)",
                    [revision_id, revision_id],
                ).fetchone()
                if row is None:
                    raise ValidationError("unknown identity review run or revision")
                return self._identity_view(database, row[0])
            row = database.execute(
                "SELECT status FROM revisions WHERE revision_id = ?", [revision_id]
            ).fetchone()
            if row is None:
                raise ValidationError("unknown revision_id")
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
            database.execute(
                """CREATE TABLE IF NOT EXISTS run_review_fingerprints (
                       run_id VARCHAR NOT NULL,
                       revision_id VARCHAR NOT NULL,
                       fingerprint VARCHAR NOT NULL,
                       PRIMARY KEY (run_id, revision_id)
                   )"""
            )
            previous = {
                row[0]: row[1]
                for row in database.execute(
                    "SELECT revision_id, fingerprint FROM run_review_fingerprints WHERE run_id = ?",
                    [run_id],
                ).fetchall()
            }
            current = {
                item["revision_id"]: hashlib.sha1(
                    json.dumps(item, sort_keys=True, default=str).encode()
                ).hexdigest()
                for item in review
            }
            database.execute(
                "DELETE FROM run_review_fingerprints WHERE run_id = ?", [run_id]
            )
            if current:
                database.executemany(
                    "INSERT INTO run_review_fingerprints VALUES (?, ?, ?)",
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
                database.execute(
                    "CREATE TABLE IF NOT EXISTS run_last_action (run_id VARCHAR PRIMARY KEY, action VARCHAR)"
                )
                row = database.execute(
                    "SELECT action FROM run_last_action WHERE run_id = ?", [run_id]
                ).fetchone()
                database.execute(
                    "INSERT OR REPLACE INTO run_last_action VALUES (?, ?)",
                    [run_id, nxt["action"]],
                )
            if not fresh and row and row[0] == nxt["action"]:
                short = {"action": nxt["action"], "next_call": nxt.get("next_call")}
                if nxt.get("terminal"):
                    short["terminal"] = True
                out["next"] = short
        return out

    @_traced
    def ingest_resume(
        self,
        run_id: str,
        reopen_revision: str | None = None,
        full_review: bool = False,
        dispatch: str | None = None,
        instructions: bool = False,
    ) -> dict[str, Any]:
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
            database.execute(
                """UPDATE tasks SET offered_at = NULL
                   WHERE state IN ('pending', 'retry_required')
                     AND task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)""",
                [run_id],
            )
            database.execute(
                "UPDATE ingest_runs SET blocked_reason = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )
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
            if (
                database.execute(
                    "SELECT 1 FROM run_tasks WHERE run_id = ? AND task_id = ?",
                    [run_id, task_id],
                ).fetchone()
                is None
            ):
                raise ValidationError("worker task does not belong to this run")
            duplicate = (
                worker_id is not None
                and database.execute(
                    "SELECT 1 FROM run_workers WHERE run_id = ? AND task_id = ? AND worker_id = ?",
                    [run_id, task_id, worker_id],
                ).fetchone()
                is not None
            )
            database.execute(
                "INSERT INTO run_workers(association_id, run_id, task_id, worker_id, outcome) VALUES (?, ?, ?, ?, ?)",
                [self._identifier("worker"), run_id, task_id, worker_id, outcome],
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
                held = database.execute(
                    "SELECT state, attempts, max_attempts FROM tasks WHERE task_id = ?",
                    [task_id],
                ).fetchone()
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
                database.execute(
                    "UPDATE tasks SET offered_at = NULL WHERE task_id = ? AND state IN ('pending', 'retry_required')",
                    [task_id],
                )
            if outcome == "capability_unavailable":
                database.execute(
                    "UPDATE ingest_runs SET blocked_reason = 'worker_capability_unavailable' WHERE run_id = ?",
                    [run_id],
                )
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
        if self._is_server_run(run_id):
            return self.server_digest(run_id, wait_seconds)
        self._revive_converter(run_id)
        with self._database() as database:
            self._require_run(database, run_id)
            recorded, released = self._record_worker_outcomes(
                database, run_id, worker_outcomes
            )
            recovered = self._recover_and_plan(database, run_id, force_matching=False)
            total = database.execute(
                "SELECT count(*) FROM run_workers WHERE run_id = ?", [run_id]
            ).fetchone()[0]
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
        self, run_ids: list[str] | None = None, limit: int | None = None
    ) -> list[dict[str, str]]:
        """Ready tasks not offered recently, paper by paper (oldest revision first); marks the returned ones offered.
        `run_ids` restricts to those runs, `limit` caps (and marks) the first n."""
        with self._database() as database:
            now = _utcnow()
            rows = database.execute(
                f"""SELECT rt.run_id, t.task_id, t.revision_id, t.stage, t.phase,
                          r.isolation_waiver, t.attempts, t.max_attempts
                   FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   JOIN ingest_runs r ON r.run_id = rt.run_id
                   LEFT JOIN tasks parent
                     ON parent.task_id = t.dependency_task_id
                   LEFT JOIN revisions rv ON rv.revision_id = t.revision_id
                   WHERE {_READY_PREDICATE}
                     AND (t.offered_at IS NULL OR t.offered_at <= ?)
                   ORDER BY COALESCE(rv.created_at, t.created_at), t.revision_id,
                            (t.stage = 'front_matter'), t.created_at, t.task_id""",
                [now - timedelta(seconds=self.offer_seconds)],
            ).fetchall()
            if run_ids is not None:
                rows = [row for row in rows if row[0] in run_ids]
            rows, profiles = self.ap_filter_ready(database, rows)  # autopilot: holds, pause, caps
            if limit is not None:
                rows = rows[: max(limit, 0)]
            for row in rows:
                database.execute(
                    "UPDATE tasks SET offered_at = ? WHERE task_id = ?",
                    [now, row[1]],
                )
        return [
            {
                "run_id": row[0],
                "task_id": row[1],
                "revision_id": row[2],
                "stage": self._stage_kind(row[3]),
                "phase": row[4],
                "worker_agent": profiles.get(row[1])
                or _worker_agent_for(self._stage_kind(row[3]), row[6], row[7]),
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
            return database.execute(
                f"""SELECT count(*) FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
                   WHERE rt.run_id = ? AND {_READY_PREDICATE}""",
                [run_id],
            ).fetchone()[0]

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
        if isinstance(result, str):
            return len(result)
        if isinstance(result, dict) and isinstance(result.get("first_read"), str):
            rest = {k: v for k, v in result.items() if k != "first_read"}
            return cls._size(rest) + 1 + len(result["first_read"])
        return cls._size(result)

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

    @_traced
    @_capped
    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, state, attempts, max_attempts,
                          input_artifact, dependency_task_id, phase,
                          scope_ranges, accepted_content, warning_count,
                          claim_token, lease_expires_at, last_error_key
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
            # A rejected submission keeps its claim open (running, same token);
            # a repeated get_task then returns that same claim unchanged.
            reopened = (
                row is not None
                and row[2] == "running"
                and row[3] < row[4]
                and bool(row[11])
                and row[12] is not None
                and row[12] > _utcnow()
                and bool(row[13])
            )
            if row is None or row[3] >= row[4] or (
                row[2] not in {"pending", "retry_required"} and not reopened
            ):
                return {
                    "error": "task_unavailable",
                    "next": {
                        "action": "coordinator_check_run",
                        "instructions": "Call ingest_status or ingest_resume through the coordinator. Do not reset the task or reuse a stale token.",
                    },
                }
            (
                revision_id,
                stage,
                _,
                attempts,
                maximum,
                input_artifact,
                dependency_id,
                phase,
                scope_value,
                accepted_content,
                warning_count,
                open_token,
                open_expires,
                _,
            ) = row
            if dependency_id is not None:
                parent = database.execute(
                    "SELECT state FROM tasks WHERE task_id = ?",
                    [dependency_id],
                ).fetchone()
                if parent is None or parent[0] not in {
                    "accepted",
                    "accepted_with_warnings",
                }:
                    return {"error": "task_unavailable"}
            kind = self._stage_kind(stage)
            if kind == "identity_review":
                return self._identity_get_task(
                    database, task_id,
                    (revision_id, stage, attempts, maximum, reopened, open_token, open_expires),
                )
            paper_text = self.store.read_text(
                revision_id,
                input_artifact or _STAGE_ARTIFACTS[kind][0],
            )
            units = addressed_units(paper_text)
            scope = (
                json.loads(scope_value)
                if isinstance(scope_value, str)
                else scope_value
            ) or [{"start": 1, "end": len(units)}]
            previous = database.execute(
                "SELECT diagnostics FROM task_submissions WHERE task_id = ? AND outcome NOT IN ('released_on_report', 'declined_cannot_complete', 'declined_not_a_paper', 'reopened') ORDER BY attempt DESC, created_at DESC LIMIT 1",
                [task_id],
            ).fetchone()
            prior = None
            if previous is not None:
                diagnostics = (
                    json.loads(previous[0])
                    if isinstance(previous[0], str)
                    else previous[0]
                )
                prior = {
                    "diagnostics": _compact_diagnostics(
                        _worker_diagnostics(
                            diagnostics,
                            units,
                            can_retry=True,
                            atomic_structure=kind == "structure",
                            structured=kind in {"citation_contexts", "summaries"},
                            decision_lines=kind == "matching",
                        )
                    )
                }
            if not reopened:
                self.note_host_get_task(database, task_id)
            if reopened:
                token, expires = open_token, open_expires
            else:
                token = secrets.token_urlsafe(32)
                now = _utcnow()
                expires = now + timedelta(
                    seconds=self.settings.task_lease_seconds
                )
                database.execute(
                    "UPDATE tasks SET state = 'running', input_sha256 = ?, claim_token = ?, claimed_at = ?, lease_expires_at = ?, offered_at = NULL WHERE task_id = ?",
                    [sha256(paper_text.encode()), token, now, expires, task_id],
                )
            version = self._format_of(database, task_id)
            raw_scope = scope
            scope = _merge_ranges(scope)
            ids: dict[str, Any] = {}
            instructions = self._prompt(stage, phase)
            if kind == "citation_contexts" and version < 2:
                instructions = _LEGACY_FORMAT_NOTE + "\n\n" + instructions
            result: dict[str, Any] = {
                "task_id": task_id,
                "stage": kind,
                "phase": phase,
                "attempt": attempts + 1,
                "max_attempts": maximum,
                "claim_token": token,
                "lease_expires_at": _timestamp(expires),
                "lease_seconds": self.settings.task_lease_seconds,
                "lease_left": max(int((expires - _utcnow()).total_seconds()), 0),
                "instructions": instructions,
                "source": {
                    "line_count": len(units),
                    "allowed_ranges": [
                        {
                            "start_line": item["start"],
                            "end_line": item["end"],
                        }
                        for item in scope
                    ],
                },
                "response_format": (
                    "json_object"
                    if kind in {"citation_contexts", "summaries"}
                    else "decision_lines"
                    if kind == "matching"
                    else "anchored_pc_markup_fragments"
                ),
                "next": {"action": "read_source_ranges"},
            }
            if kind not in _STANDARD_TIER_KINDS:
                fragments = len(split_fragments(accepted_content or ""))
                if fragments:
                    result["accepted_fragment_count"] = fragments
            if warning_count:
                result["warning_count"] = warning_count
            if prior is not None:
                result["previous_attempt"] = prior
            first_window: tuple[int, int, dict[str, Any] | None] | None = None
            if kind == "citations":
                bibliography = json.loads(
                    self.store.read_text(
                        revision_id,
                        "bibliography.records.json",
                    )
                )
                structure = json.loads(
                    self.store.read_text(revision_id, "structure.records.json")
                )
                several = len(structure["bibliographies"]) > 1
                result["bibliography"] = {
                    "type": bibliography["bibliography_type"]["resolved"],
                    "references": [
                        {
                            "id": reference["handle"],
                            "printed_text": reference["printed_text"],
                            **(
                                {"region_id": reference.get("region_id")}
                                if several
                                else {}
                            ),
                        }
                        for reference in bibliography["references"]
                    ],
                }
                if several:
                    result["bibliography"]["regions"] = [
                        {
                            "region_id": region["region_id"],
                            "heading": region.get("heading"),
                            "start_line": int(
                                (
                                    region.get("start_unit")
                                    or region["heading_unit"]
                                )[1:]
                            ),
                            "end_line": int(region["content_end"][1:]),
                        }
                        for region in structure["bibliographies"]
                    ]
                if self._size(result) > int(
                    self.settings.max_task_payload_chars * 0.5
                ):
                    regions = [
                        {
                            "start_line": int(
                                (r.get("start_unit") or r["heading_unit"])[1:]
                            ),
                            "end_line": int(r["content_end"][1:]),
                        }
                        for r in structure["bibliographies"]
                    ]
                    ref_ids = [r["id"] for r in result["bibliography"]["references"]]
                    count = len(ref_ids)
                    result["bibliography"] = {
                        "type": result["bibliography"]["type"],
                        "paged": True,
                        "reference_count": count,
                        "ids_in_order": ref_ids,
                        "regions": regions,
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
            elif kind == "matching":
                result.update(
                    self._matching_payload(database, revision_id, stage)
                )
            elif kind in {"citation_contexts", "summaries"}:
                assignment = self._structured_assignment(
                    revision_id,
                    stage,
                    raw_scope,
                )
                ids = _assignment_ids(assignment)
                if self._assignment_paged(assignment, version, ids):
                    pages = self._plan_pages(assignment, scope, version, ids)
                    key = self._items_key(assignment)
                    result["assignment"] = {
                        "kind": assignment["kind"],
                        "paged": True,
                        "item_count": len(assignment[key]),
                        "pages": pages,
                    }
                    result["instructions"] = (
                        _PAGED_ASSIGNMENT_RULE + "\n\n" + result["instructions"]
                    )
                    result["next"]["action"] = "read_assignment_pages"
                    if pages:
                        first_window = (pages[0]["start_line"], pages[0]["end_line"], assignment)
                else:
                    result["assignment"] = _view_assignment(assignment, version, ids)
                    if kind == "summaries":
                        first_window = (scope[0]["start"], scope[-1]["end"], None)
            if kind not in {"citation_contexts", "summaries"}:
                first_window = (scope[0]["start"], scope[-1]["end"], None)
            if first_window is not None:
                lines = paper_text.removesuffix("\n").split("\n")
                remaining = (
                    self.settings.max_task_payload_chars - self._size(result) - 40
                )
                if remaining >= 1500:
                    result["first_read"] = self._render_read(
                        task_id, version, scope, lines, first_window[2], ids,
                        first_window[0], first_window[1], cap=remaining,
                    )
                else:
                    result["omitted"] = ["first_read"]
            return result

    @_traced
    @_capped
    def renew_task_lease(self, task_id: str, claim_token: str) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                "SELECT state, claim_token, lease_expires_at, claimed_at FROM tasks WHERE task_id = ?",
                [task_id],
            ).fetchone()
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
                database.execute(
                    "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ? AND lease_expires_at > ?",
                    [cap, task_id, cap],
                )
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
            database.execute(
                "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ?",
                [expires, task_id],
            )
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
            row = database.execute(
                """SELECT revision_id, stage, input_artifact, state,
                          claim_token, lease_expires_at, scope_ranges
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
            if row is None or not self._valid_claim(*row[3:6], claim_token):
                return self._stale_claim(task_id)
            left = self._renew_claim(task_id, claim_token, database)
            revision_id, stage, input_artifact = row[:3]
            kind = self._stage_kind(stage)
            paper_text = self.store.read_text(
                revision_id,
                input_artifact or _STAGE_ARTIFACTS[kind][0],
            )
            units = addressed_units(paper_text)
            scope_value = row[6]
            scope = (
                json.loads(scope_value)
                if isinstance(scope_value, str)
                else scope_value
            ) or [{"start": 1, "end": len(units)}]
            raw_scope = scope
            scope = _merge_ranges(scope)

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
            version = self._format_of(database, task_id)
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

    @staticmethod
    def _apply_summary_patch(database: Any, task_id: str, content: str) -> str:
        """Merge {"patch": ...} into the task's last stored submission."""
        try:
            payload = json.loads(content)
        except (TypeError, ValueError):
            return content
        if not isinstance(payload, dict) or set(payload) != {"patch"}:
            return content
        row = database.execute(
            "SELECT content FROM task_submissions WHERE task_id = ? AND outcome = 'retry_required' ORDER BY attempt DESC, created_at DESC LIMIT 1",
            [task_id],
        ).fetchone()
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
        database.execute(
            "INSERT INTO task_submissions(submission_id, task_id, attempt, content, outcome, diagnostics, created_at) VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), current_timestamp)",
            [
                self._identifier("sub"),
                task_id,
                attempt,
                content,
                outcome,
                json.dumps(diagnostics),
            ],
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
        row = database.execute(
            "SELECT run_id FROM run_tasks WHERE task_id = ?",
            [task_id],
        ).fetchone()
        if row is None:
            raise ValidationError("task is not attached to an ingest run")
        return row[0]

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
        for (other,) in database.execute(
            "SELECT revision_id FROM revisions WHERE revision_id <> ? ORDER BY revision_id",
            [revision_id],
        ).fetchall():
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

    # ---- step 5b: legacy re-run ------------------------------------------------

    def _legacy_targets(self, publication_ids: list[str] | None) -> tuple[list[str], list[str], list[str]]:
        """(candidates, no_text, missing). Candidates: pubs whose representative is still 'legacy:...' and
        that have a legacy text by the rule of corpus ``_legacy_raw_text`` (own legacy_papers.raw_text,
        else the archive row named by manifest.legacy_text_from, else the archive row with the same id);
        picked in SQL, ordered by id. no_text: wanted legacy pubs without one (only when publication_ids
        is given). missing: wanted ids that are not legacy pubs. Refuses below corpus schema 10."""
        if not self.settings.corpus_database.exists():
            raise ValidationError("no corpus database")
        with self._corpus()._read_connection() as con:
            if schema_version(con) < 10:
                raise ValidationError("legacy re-run needs corpus schema >= 10")
            tables = {r[0] for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_name IN ('legacy_papers', 'legacy_papers_archive')").fetchall()}
            readable = []
            if "legacy_papers" in tables:
                readable.append("EXISTS (SELECT 1 FROM legacy_papers l WHERE l.paper_id = substr(p.publication_id, 12) "
                                "AND l.raw_text IS NOT NULL AND length(trim(l.raw_text)) > 0)")
            if "legacy_papers_archive" in tables:
                readable.append("EXISTS (SELECT 1 FROM legacy_papers_archive a WHERE (a.paper_id = substr(p.publication_id, 12) "
                                "OR a.paper_id = json_extract_string(p.manifest, '$.legacy_text_from')) "
                                "AND a.raw_text IS NOT NULL AND length(trim(a.raw_text)) > 0)")
            base = "FROM publications p WHERE p.representative_revision_id LIKE 'legacy:%' AND p.publication_id LIKE 'legacy_pub_%'"
            cond = " AND (" + " OR ".join(readable) + ")" if readable else " AND false"
            if publication_ids is None:
                rows = con.execute(f"SELECT p.publication_id {base}{cond} ORDER BY 1").fetchall()
                return [r[0] for r in rows], [], []
            wanted = list(dict.fromkeys(publication_ids))  # caller's order, deduplicated
            marks = ",".join("?" * len(wanted))
            legacy = {r[0] for r in con.execute(f"SELECT p.publication_id {base} AND p.publication_id IN ({marks})", wanted).fetchall()}
            readable_ids = {r[0] for r in con.execute(f"SELECT p.publication_id {base}{cond} AND p.publication_id IN ({marks})", wanted).fetchall()}
        return ([p for p in wanted if p in readable_ids], sorted(legacy - readable_ids), sorted(set(wanted) - legacy))

    def _legacy_text(self, publication_id: str) -> str | None:
        from .corpus import _legacy_raw_text

        with self._corpus()._read_connection() as con:
            text = _legacy_raw_text(con, publication_id)
        return text if text and text.strip() else None

    def _target_revision(self, database: Any, publication_id: str, sha: str | None = None) -> str | None:
        """A live target revision of this pub, optionally with this text sha. Not live: removed, not_a_paper,
        recorded 'undone' in the run DB, or 'retired' in the corpus (the corpus decides, whatever the run DB says)."""
        query = """SELECT r.revision_id FROM revisions r JOIN sources s ON s.source_id = r.source_id
                   WHERE r.target_publication_id = ? AND r.status NOT IN ('removed', 'not_a_paper')
                     AND r.revision_id NOT IN (SELECT revision_id FROM finalize_outcomes WHERE outcome = 'undone')"""
        params: list[Any] = [publication_id]
        if sha is not None:
            query += " AND s.sha256 = ?"
            params.append(sha)
        ids = [r[0] for r in database.execute(query + " ORDER BY r.created_at DESC", params).fetchall()]
        if not ids:
            return None
        retired: set[str] = set()
        if self.settings.corpus_database.exists():
            with self._corpus()._read_connection() as con:
                if schema_version(con) >= 10:
                    marks = ",".join("?" * len(ids))
                    retired = {r[0] for r in con.execute(
                        f"SELECT revision_id FROM publication_revisions WHERE status = 'retired' AND revision_id IN ({marks})", ids).fetchall()}
        return next((i for i in ids if i not in retired), None)

    def _import_legacy_target(self, publication_id: str, text: str, run_id: str) -> str:
        """Create the run-DB revision (no inbox file) carrying the legacy text, plus its structure task."""
        content = text.encode("utf-8")
        digest = sha256(content)
        with self._database() as database:
            existing = self._target_revision(database, publication_id, digest)
            if existing is not None:
                return existing
        with self._corpus()._read_connection() as con:
            legacy_revision = con.execute(
                "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [publication_id]
            ).fetchone()[0]
        revision_id = self._identifier("rev")
        source_id, ingest_id = self._identifier("src"), run_id
        normalized = addressed_view(self._normalize(text))
        meta = json.dumps({"kind": "legacy_rerun", "publication_id": publication_id, "legacy_revision_id": legacy_revision}, sort_keys=True)
        self.store.write_once_text(revision_id, "raw.txt", text)
        self.store.write_once_text(revision_id, "source.meta.json", meta)
        self.store.write_once_text(revision_id, "normalized.txt", normalized)
        with self._database() as database:
            known = database.execute("SELECT source_id FROM sources WHERE sha256 = ?", [digest]).fetchone()
            if known:
                source_id = known[0]
            else:
                database.execute(
                    "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
                    [source_id, digest, f"legacy:{publication_id}", len(content)],
                )
            database.execute(
                """INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version,
                       page_count, source_complete, status, target_publication_id)
                   VALUES (?, ?, ?, 'legacy_rerun', '1', 0, true, 'processing', ?)""",
                [revision_id, source_id, ingest_id, publication_id],
            )
            task_id = self._task_id(database)
            database.execute(
                """INSERT INTO tasks(task_id, revision_id, stage, state, max_attempts, phase,
                       input_artifact, output_artifact, input_sha256, prompt_sha256)
                   VALUES (?, ?, 'structure', 'pending', ?, 'main',
                           'normalized.txt', 'normalized.structure.txt', ?, ?)""",
                [task_id, revision_id, _MAX_ATTEMPTS, sha256(normalized.encode()), sha256(self._prompt("structure").encode())],
            )
            database.execute("INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)", [run_id, task_id])
        return revision_id

    def import_legacy_target(self, publication_id: str, run_id: str | None = None) -> str:
        """Import one legacy pub's text as a target-mode revision (idempotent); returns its revision id."""
        candidates, _, _ = self._legacy_targets([publication_id])
        text = self._legacy_text(publication_id) if publication_id in candidates else None
        if not text:
            raise ValidationError(f"{publication_id}: not a legacy publication with readable text")
        if run_id is None:
            run_id = self._identifier("run")
        with self._database() as database:
            database.execute(
                "INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true) ON CONFLICT (run_id) DO NOTHING", [run_id]
            )
        return self._import_legacy_target(publication_id, text, run_id)

    def legacy_rerun(
        self,
        publication_ids: list[str] | None = None,
        limit: int | None = None,
        autopilot: bool = True,
        dispatch: str = "server",
    ) -> dict[str, Any]:
        if dispatch not in {"host", "server"}:
            raise ValidationError('dispatch must be "server" or "host"')
        policy = self._ap_policy_arg({"hold_probable_links": False} if autopilot else None, dispatch)
        candidates, no_text, missing = self._legacy_targets(publication_ids)
        skipped: list[dict[str, str]] = [{"publication_id": p, "reason": "not a legacy publication"} for p in missing]
        skipped += [{"publication_id": p, "reason": "no readable text"} for p in no_text]
        chosen: list[tuple[str, str]] = []
        with self._database() as database:
            for pub in candidates:
                if limit is not None and len(chosen) >= limit:
                    break
                if self._target_revision(database, pub) is not None:
                    skipped.append({"publication_id": pub, "reason": "re-run already in flight"})
                    continue
                text = self._legacy_text(pub)
                if text is None:
                    skipped.append({"publication_id": pub, "reason": "no readable text"})
                else:
                    chosen.append((pub, text))
        if not chosen:
            return {"run_id": None, "revision_ids": [], "skipped": skipped}
        run_id = self._identifier("run")
        with self._database() as database:
            database.execute("INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true)", [run_id])
            if policy is not None:
                self.ap_store_policy(database, run_id, policy)
        revisions = [self._import_legacy_target(pub, text, run_id) for pub, text in chosen]
        with self._database() as database:
            self._plan_pending_matching(database, run_id, only_run=False)
        reply: dict[str, Any] = {"run_id": run_id, "revision_ids": revisions, "skipped": skipped}
        if dispatch == "server":
            self.register_server_run(run_id)
            if policy is not None:
                reply = self.ap_reply(reply, run_id)
        else:
            self.set_run_mode(run_id, "host")
            reply["next"] = "host dispatch: ingest_status(run_id) lists ready tasks"
        return reply

    def legacy_rerun_undo(self, publication_ids: list[str]) -> dict[str, Any]:
        """Switch pubs back to their legacy text; the new revision is retired, nothing deleted."""
        results: dict[str, Any] = {}
        for pub in publication_ids:
            try:
                with self._corpus()._read_connection() as con:
                    row = con.execute(
                        "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [pub]
                    ).fetchone()
                if row is None:
                    raise ValidationError("unknown publication")
                revision_id = row[0]
                with self._database() as database:
                    target = database.execute(
                        "SELECT target_publication_id FROM revisions WHERE revision_id = ?", [revision_id]
                    ).fetchone()
                tracked = bool(target)
                if tracked and target[0] != pub:
                    raise ValidationError(f"representative {revision_id} is not a legacy re-run revision")
                if not tracked:  # transplanted from a copy: the run DB never saw it; the corpus row decides
                    with self._corpus()._read_connection() as con:
                        origin = con.execute(
                            "SELECT json_extract_string(provenance, '$.origin') FROM publication_revisions "
                            "WHERE publication_id = ? AND revision_id = ?", [pub, revision_id],
                        ).fetchone()
                    if not origin or origin[0] != "legacy_rerun":
                        raise ValidationError(f"representative {revision_id} is not a legacy re-run revision")
                from .corpus import undo_target_revision

                with self._corpus()._connection() as con:
                    result = undo_target_revision(con, pub, revision_id)
                if not result.get("undone"):
                    results[pub] = {"ok": False, "revision_id": revision_id, "result": result}
                    continue
                if not tracked:
                    results[pub] = {"ok": True, "revision_id": revision_id, "result": result, "run_db": "not tracked"}
                    continue
                with self._database() as database:
                    database.execute("DELETE FROM finalize_outcomes WHERE revision_id = ? AND outcome = 'undone'", [revision_id])
                    database.execute(
                        "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, 'undone', CAST(? AS JSON))",
                        [revision_id, json.dumps({"publication_id": pub})],
                    )
                results[pub] = {"ok": True, "revision_id": revision_id, "result": result}
            except Exception as exc:
                results[pub] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"results": results}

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
        queues: dict[str, int] = {}
        bands: dict[str, int] = {}
        routes: dict[str, int] = {}
        flags: dict[str, int] = {}
        for item in items:
            queues[item["queue"]] = queues.get(item["queue"], 0) + 1
            bands[item["band"]] = bands.get(item["band"], 0) + 1
            routes[item["route"]] = routes.get(item["route"], 0) + 1
            for flag in item.get("flags") or ():
                flags[flag] = flags.get(flag, 0) + 1
        llm = [item for item in items if item["queue"] == "llm"]
        report = {
            "pairs": len(items),
            "queues": queues,
            "bands": bands,
            "routes": routes,
            "flags": flags,
            "escalate_if_not_same": sum(1 for i in items if i.get("escalate_if_not_same")),
            "high_impact": sum(1 for i in items if i.get("high_impact")),
            "llm_tasks": -(-len(llm) // _IDENTITY_SHARD),
        }
        if dry_run:
            report["dry_run"] = True
            return report
        if not items:
            return {**report, "run_id": None, "next": "nothing to review"}
        token = self._identifier("im")[3:]
        run_id = "run_" + token
        revision_id = "rev_maint_identity_" + token
        batch_id = "identity_" + run_id
        prompt_sha = sha256(self._prompt("identity_review").encode())
        with self._database() as database:
            source_id = "src_maint_identity_" + token
            database.execute(
                "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, 'identity-review', 0)",
                [source_id, sha256(revision_id.encode())],
            )
            database.execute(
                """INSERT INTO revisions(revision_id, source_id, ingest_id, extractor,
                       extractor_version, page_count, source_complete, status)
                   VALUES (?, ?, ?, 'identity_review', '1', 0, true, 'maintenance')""",
                [revision_id, source_id, run_id],
            )
            database.execute(
                "INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true)", [run_id]
            )
            if policy is not None:
                self.ap_store_policy(database, run_id, policy)
            for item in items:
                a, b = item["a"], item["b"]
                database.execute(
                    """INSERT INTO identity_candidates(revision_id, pair_id, a, b, route,
                           band, queue, features, flags, sides, high_impact, escalate_if_not_same)
                       VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON),
                               CAST(? AS JSON), CAST(? AS JSON), ?)""",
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
                    database.execute(
                        """INSERT INTO identity_decisions(revision_id, pair_id, decision,
                               confidence, reason, origin) VALUES (?, ?, ?, ?, ?, 'auto')""",
                        [revision_id, item["pair_id"], auto["decision"],
                         auto.get("confidence"), auto.get("reason")],
                    )
            for first in range(0, len(llm), _IDENTITY_SHARD):
                stage = f"identity_review:{first // _IDENTITY_SHARD + 1:04d}"
                task_id = self._task_id(database)
                database.execute(
                    """INSERT INTO tasks(task_id, revision_id, stage, state, max_attempts,
                           phase, prompt_sha256)
                       VALUES (?, ?, ?, 'pending', ?, 'main', ?)""",
                    [task_id, revision_id, stage, _MAX_ATTEMPTS, prompt_sha],
                )
                database.execute(
                    "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)", [run_id, task_id]
                )
                shard = llm[first : first + _IDENTITY_SHARD]
                _, handles = ir.build_payload(shard, with_text=False)
                for ordinal, (handle, pair_id) in enumerate(handles.items()):
                    database.execute(
                        """INSERT INTO identity_assignments(revision_id, stage, pair_id, handle, ordinal)
                           VALUES (?, ?, ?, ?, ?)""",
                        [revision_id, stage, pair_id, handle, ordinal],
                    )
        reply: dict[str, Any] = {
            **report,
            "run_id": run_id,
            "revision_id": revision_id,
            "batch_id": batch_id,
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
            rows = database.execute(
                """SELECT pair_id, a, b, route, band, queue, features, flags, sides,
                          high_impact, escalate_if_not_same, NULL
                   FROM identity_candidates WHERE revision_id = ? ORDER BY pair_id""",
                [revision_id],
            ).fetchall()
        else:
            rows = database.execute(
                """SELECT c.pair_id, c.a, c.b, c.route, c.band, c.queue, c.features, c.flags,
                          c.sides, c.high_impact, c.escalate_if_not_same, s.handle
                   FROM identity_assignments s JOIN identity_candidates c
                     ON c.revision_id = s.revision_id AND c.pair_id = s.pair_id
                   WHERE s.revision_id = ? AND s.stage = ? ORDER BY s.ordinal""",
                [revision_id, stage],
            ).fetchall()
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

    def _identity_get_task(self, database: Any, task_id: str, row: tuple[Any, ...]) -> dict[str, Any]:
        from . import identity_review as ir

        revision_id, stage, attempts, maximum, reopened, open_token, open_expires = row
        pairs = self._identity_pairs(database, revision_id, stage)
        text, _ = ir.build_payload(pairs, with_text=True)
        previous = database.execute(
            "SELECT diagnostics FROM task_submissions WHERE task_id = ? AND outcome NOT IN ('released_on_report', 'declined_cannot_complete', 'reopened') ORDER BY attempt DESC, created_at DESC LIMIT 1",
            [task_id],
        ).fetchone()
        if reopened:
            token, expires = open_token, open_expires
        else:
            self.note_host_get_task(database, task_id)
            token = secrets.token_urlsafe(32)
            now = _utcnow()
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            database.execute(
                "UPDATE tasks SET state = 'running', input_sha256 = ?, claim_token = ?, claimed_at = ?, lease_expires_at = ?, offered_at = NULL WHERE task_id = ?",
                [sha256(text.encode()), token, now, expires, task_id],
            )
        result: dict[str, Any] = {
            "task_id": task_id,
            "stage": "identity_review",
            "attempt": attempts + 1,
            "max_attempts": maximum,
            "claim_token": token,
            "lease_expires_at": _timestamp(expires),
            "lease_seconds": self.settings.task_lease_seconds,
            "lease_left": max(int((expires - _utcnow()).total_seconds()), 0),
            "instructions": self._prompt(stage),
            "response_format": "decision_lines",
            "handles": [p["handle"] for p in pairs],
            "assignment": text,
            "next": {"action": "submit_decision_lines"},
        }
        if previous is not None:
            diagnostics = self._json_value(previous[0])
            result["previous_attempt"] = {
                "diagnostics": self._identity_diagnostics(diagnostics, can_retry=True)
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
                database.execute(
                    """UPDATE tasks SET attempts = ?, state = 'running', accepted_content = ?,
                           last_error_key = 'identity_decisions', offered_at = ? WHERE task_id = ?""",
                    [attempt, content, _ATTEMPT_COUNTED, task_id],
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
            database.execute(
                """INSERT INTO identity_decisions(revision_id, pair_id, decision, confidence,
                       reason, origin) VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT (revision_id, pair_id) DO UPDATE SET decision = excluded.decision,
                       confidence = excluded.confidence, reason = excluded.reason,
                       origin = excluded.origin, created_at = now()
                   WHERE identity_decisions.origin <> 'manual'""",
                [revision_id, pair["pair_id"], *record],
            )
        state = "accepted_with_warnings" if degraded else "accepted"
        database.execute(
            """UPDATE tasks SET attempts = ?, state = ?, accepted_at = current_timestamp,
                   accepted_content = ?, warning_count = ?, claim_token = NULL,
                   claimed_at = NULL, lease_expires_at = NULL WHERE task_id = ?""",
            [attempt, state, content, 1 if degraded else 0, task_id],
        )
        self._record_submission(database, task_id, attempt, content, state, diagnostics if degraded else [])
        return {
            "outcome": state,
            "artifact": None,
            "warnings": self._identity_diagnostics(diagnostics, can_retry=False) if degraded else [],
            "next": {"action": "report_accepted", "next_call": None, "claim_token_invalidated": True},
        }

    def _identity_revision(self, database: Any, run_id: str) -> str:
        row = database.execute(
            "SELECT revision_id FROM revisions WHERE ingest_id = ? AND status = 'maintenance'",
            [run_id],
        ).fetchone()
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
            rows = database.execute(
                """SELECT c.revision_id FROM identity_candidates c
                   JOIN revisions r ON r.revision_id = c.revision_id
                   WHERE c.pair_id = ? AND (? IS NULL OR r.ingest_id = ?)
                   ORDER BY r.created_at DESC, r.revision_id DESC LIMIT 1""",
                [pair_id, run_id, run_id],
            ).fetchall()
            if not rows:
                raise ValidationError("unknown pair_id")
            revision_id = rows[0][0]
            database.execute(
                """INSERT INTO identity_decisions(revision_id, pair_id, decision, confidence,
                       reason, origin) VALUES (?, ?, ?, ?, ?, 'manual')
                   ON CONFLICT (revision_id, pair_id) DO UPDATE SET decision = excluded.decision,
                       confidence = excluded.confidence, reason = excluded.reason,
                       origin = 'manual', created_at = now()""",
                [revision_id, pair_id, decision, confidence, reason],
            )
        return {"pair_id": pair_id, "decision": decision, "origin": "manual"}

    def _identity_records(self, database: Any, revision_id: str) -> tuple[list[dict[str, Any]], list[str]]:
        """Decision records for apply plus the llm pairs still undecided."""
        decided = {
            row[0]: row[1:]
            for row in database.execute(
                "SELECT pair_id, decision, confidence, reason, origin FROM identity_decisions WHERE revision_id = ?",
                [revision_id],
            ).fetchall()
        }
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
                database.execute("DELETE FROM identity_batches WHERE batch_id = ?", [batch_id])
                database.execute(
                    "INSERT INTO identity_batches(batch_id, run_id, revision_id, state, result) VALUES (?, ?, ?, 'applied', CAST(? AS JSON))",
                    [batch_id, run_id, revision_id, json.dumps(counts, default=str)],
                )
        return {"batch_id": batch_id, "dry_run": dry_run, "decisions": len(records), "counts": counts}

    def identity_review_undo(self, batch_id: str, dry_run: bool = False) -> dict[str, Any]:
        """Supersede everything the batch wrote (relations, re-pointed links, new pubs)."""
        counts = self._corpus().undo_identity_batch(batch_id, dry_run=dry_run)
        if not dry_run:
            with self._database() as database:
                database.execute(
                    "UPDATE identity_batches SET state = 'undone' WHERE batch_id = ?", [batch_id]
                )
        return {"batch_id": batch_id, "dry_run": dry_run, "counts": counts}

    def _identity_view(self, database: Any, revision_id: str) -> dict[str, Any]:
        """Human queue of one identity run, one compact line per pair."""
        decided = {
            row[0]: row[1:]
            for row in database.execute(
                "SELECT pair_id, decision, confidence, reason, origin FROM identity_decisions WHERE revision_id = ?",
                [revision_id],
            ).fetchall()
        }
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

    def _plan_matching(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> str:
        """Score references and the paper itself, write frozen offers and the
        auto/none decisions, and create ``matching:NNNN`` tasks for the review
        band. Returns ``planned`` or ``pending`` (corpus locked)."""
        if (
            database.execute(
                "SELECT 1 FROM match_decisions WHERE revision_id = ? AND direction = 'self'",
                [revision_id],
            ).fetchone()
            is not None
        ):
            return "planned"
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        references = matching.reference_records(catalog)
        own = matching.metadata_record(structure, target_id="self")
        probes = [*references, *([own] if own else [])]
        try:
            corpus_targets, published = self._corpus_targets(probes)
        except (duckdb.IOException, duckdb.ConnectionException) as error:
            _LOG.warning(
                "corpus unavailable for matching of %s: %s", revision_id, error
            )
            database.execute(
                "UPDATE revisions SET status = 'matching_pending' WHERE revision_id = ?",
                [revision_id],
            )
            return "pending"
        index = matching.TargetIndex(
            [*corpus_targets, *self._run_targets(database, revision_id, published)]
        )

        items: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is not None:
            items.append(("self", "self", "self", own))
        items.extend(
            ("forward", ref["reference_id"], ref["handle"], ref)
            for ref in references
        )
        review: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is None:
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, origin, score, signals)
                   VALUES (?, 'self', 'self', 'none', 'auto', 0, CAST('{}' AS JSON))""",
                [revision_id],
            )
        for direction, item_id, handle, record in items:
            result = matching.match_reference(record, index)
            for offer in result["offers"]:
                stored = matching.stored_offer(offer)
                database.execute(
                    """INSERT INTO match_candidates(revision_id, direction,
                           item_id, target_id, score, signals, target, rank)
                       VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?)""",
                    [
                        revision_id,
                        direction,
                        item_id,
                        stored["target_id"],
                        stored["score"],
                        json.dumps(stored["signals"]),
                        json.dumps(
                            {
                                "title": offer["title"],
                                "authors": offer["authors"],
                                "year": offer["year"],
                                "doi": offer["doi"],
                            }
                        ),
                        stored["rank"],
                    ],
                )
            if result["decision"] == "review":
                review.append((direction, item_id, handle, record))
                continue
            best = result["candidates"][0] if result["candidates"] else None
            auto = result["decision"] == "auto" and best is not None
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, target_id, origin, confidence, score, signals)
                   VALUES (?, ?, ?, ?, ?, 'auto', ?, ?, CAST(? AS JSON))""",
                [
                    revision_id,
                    direction,
                    item_id,
                    "match" if auto else "none",
                    best["target_id"] if auto else None,
                    matching.auto_confidence(best["signals"]) if auto else None,
                    result["score"],
                    json.dumps(matching.signal_payload(best) if best else {}),
                ],
            )

        first_stage = 0
        for ordinal in range(0, len(review), matching.MAX_SHARD_REFERENCES):
            first_stage += 1
            shard = review[ordinal : ordinal + matching.MAX_SHARD_REFERENCES]
            stage = f"matching:{first_stage:04d}"
            lines = sorted(
                bounds
                for _, _, _, record in shard
                if (bounds := matching.source_line_bounds(record.get("source_units") or ()))
            )
            ranges: list[dict[str, int]] = []
            for start, end in lines:
                if ranges and start <= ranges[-1]["end"] + 1:
                    ranges[-1]["end"] = max(ranges[-1]["end"], end)
                else:
                    ranges.append({"start": start, "end": end})
            task_id = self._task_id(database)
            database.execute(
                """INSERT INTO tasks(
                       task_id, revision_id, stage, state, dependency_task_id,
                       max_attempts, phase, scope_start, scope_end, scope_ranges,
                       input_artifact, output_artifact, prompt_sha256
                   ) VALUES (
                       ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                       'normalized.bibliography.txt', 'matches.json', ?
                   )""",
                [
                    task_id,
                    revision_id,
                    stage,
                    bibliography_task_id,
                    _MAX_ATTEMPTS,
                    ranges[0]["start"] if ranges else None,
                    ranges[-1]["end"] if ranges else None,
                    json.dumps(ranges),
                    sha256(self._prompt("matching").encode()),
                ],
            )
            database.execute(
                "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
                [run_id, task_id],
            )
            for position, (direction, item_id, handle, _) in enumerate(shard):
                database.execute(
                    """INSERT INTO match_assignments(revision_id, stage,
                           direction, item_id, handle, ordinal)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    [revision_id, stage, direction, item_id, handle, position],
                )
        database.execute(
            "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status = 'matching_pending'",
            [revision_id],
        )
        if not review:
            self._aggregate_matching(database, revision_id)
        return "planned"

    def _plan_pending_matching(
        self, database: Any, run_id: str, *, only_run: bool, force: bool = True
    ) -> None:
        """Plan (or retry) matching for revisions that have no self decision yet:
        ready revisions from before the matching stage and revisions deferred
        because the corpus was locked."""
        rows = database.execute(
            f"""SELECT r.revision_id, r.status FROM revisions r
                WHERE r.status IN ('ready_to_finalize',
                                   'ready_to_finalize_with_warnings',
                                   'matching_pending')
                  AND NOT EXISTS (
                      SELECT 1 FROM match_decisions d
                      WHERE d.revision_id = r.revision_id AND d.direction = 'self')
                  {"AND EXISTS (SELECT 1 FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE t.revision_id = r.revision_id AND rt.run_id = ?)" if only_run else ""}
                ORDER BY r.revision_id""",
            [run_id] if only_run else [],
        ).fetchall()
        for revision_id, status in rows:
            bibliography = database.execute(
                """SELECT task_id FROM tasks
                   WHERE revision_id = ? AND stage = 'bibliography'
                     AND state IN ('accepted', 'accepted_with_warnings')""",
                [revision_id],
            ).fetchone()
            if bibliography is None or not self.store.revision_path(
                revision_id, "bibliography.records.json"
            ).is_file():
                continue
            if status == "matching_pending" and not force:
                last = self._matching_attempts.get(revision_id)
                if (
                    last is not None
                    and time.monotonic() - last < self.matching_retry_seconds
                ):
                    continue
            self._matching_attempts[revision_id] = time.monotonic()
            if status != "matching_pending":
                database.execute(
                    "UPDATE revisions SET status = 'matching_pending' WHERE revision_id = ?",
                    [revision_id],
                )
            self._plan_matching(database, run_id, revision_id, bibliography[0])

    @staticmethod
    def _shard_items(
        database: Any, revision_id: str, stage: str
    ) -> tuple[list[tuple[str, str, str]], dict[str, list[dict[str, Any]]]]:
        """Assigned ``(direction, item_id, handle)`` rows and their frozen offers."""
        assigned = [
            (row[0], row[1], row[2])
            for row in database.execute(
                """SELECT direction, item_id, handle FROM match_assignments
                   WHERE revision_id = ? AND stage = ? ORDER BY ordinal""",
                [revision_id, stage],
            ).fetchall()
        ]
        offers: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            offers[handle] = [
                {
                    "target_id": row[0],
                    "score": row[1],
                    "signals": json.loads(row[2]) if isinstance(row[2], str) else row[2],
                    "target": json.loads(row[3]) if isinstance(row[3], str) else row[3],
                    "rank": row[4],
                }
                for row in database.execute(
                    """SELECT target_id, score, signals, target, rank
                       FROM match_candidates
                       WHERE revision_id = ? AND direction = ? AND item_id = ?
                       ORDER BY rank""",
                    [revision_id, direction, item_id],
                ).fetchall()
            ]
        return assigned, offers

    def _validate_matching(
        self,
        database: Any,
        revision_id: str,
        stage: str,
        content: str,
        *,
        require_coverage: bool = True,
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        assigned, offers = self._shard_items(database, revision_id, stage)
        return matching.accept_match_decisions(
            [{"handle": handle, "reference_id": item_id} for _, item_id, handle in assigned],
            content,
            revision_id,
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
            require_coverage=require_coverage,
        )

    def _degrade_matching(
        self, database: Any, revision_id: str, stage: str, content: str
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        """Out of attempts: keep every valid worker line; the server decides the
        rest from the stored top score (>= 6.0 match, else no link)."""
        assigned, offers = self._shard_items(database, revision_id, stage)
        decisions, _ = matching.validate_decisions(
            matching.split_decision_lines(content),
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
            require_coverage=False,
        )
        records: list[dict[str, Any]] = []
        lines: list[str] = []
        for _, item_id, handle in assigned:
            decision = decisions.get(handle)
            if decision is not None:
                origin = "worker"
            else:
                kind, target_id = matching.degraded_decision(offers.get(handle, ()))
                best = matching._best_offer(offers.get(handle, ()))
                top = next(
                    (o for o in offers.get(handle, ()) if o["target_id"] == target_id),
                    best,
                )
                decision = {
                    "decision": kind,
                    "target_id": target_id,
                    "confidence": None,
                    "score": float(top.get("score", 0.0)) if top else 0.0,
                    "signals": dict(top.get("signals") or {}) if top else {},
                }
                origin = "degraded"
            records.append(
                {
                    "reference_id": item_id,
                    "handle": handle,
                    "decision": decision["decision"],
                    "target_id": decision["target_id"],
                    "confidence": decision["confidence"],
                    "score": decision["score"],
                    "signals": decision["signals"],
                    "origin": origin,
                }
            )
            lines.append(
                matching.decision_line(
                    handle,
                    decision["decision"],
                    decision["target_id"],
                    decision["confidence"],
                )
            )
        matched = sum(item["decision"] == "match" for item in records)
        result = {
            "document": {
                "revision_id": revision_id,
                "stage": "matching",
                "status": "complete_with_degraded",
            },
            "decisions": records,
        }
        metrics = {
            "assigned_references": len(assigned),
            "match_decisions": len(records),
            "matched": matched,
            "unmatched": len(records) - matched,
        }
        return "".join(f"{line}\n" for line in lines), result, metrics

    @staticmethod
    def _record_match_decisions(
        database: Any, revision_id: str, records: list[dict[str, Any]]
    ) -> None:
        for record in records:
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, target_id, origin, confidence, score, signals)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))
                   ON CONFLICT DO NOTHING""",
                [
                    revision_id,
                    "self" if record["handle"] == "self" else "forward",
                    record["reference_id"],
                    record["decision"],
                    record["target_id"],
                    record["origin"],
                    record["confidence"],
                    record["score"],
                    json.dumps(record["signals"]),
                ],
            )

    def _matching_payload(
        self, database: Any, revision_id: str, stage: str
    ) -> dict[str, Any]:
        """``references`` and per-handle ``candidates`` for a ``get_task``."""
        assigned, offers = self._shard_items(database, revision_id, stage)
        catalog = {
            item["reference_id"]: item
            for item in matching.reference_records(
                json.loads(
                    self.store.read_text(revision_id, "bibliography.records.json")
                )
            )
        }
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        own = matching.metadata_record(structure, target_id="self")
        references: list[dict[str, Any]] = []
        candidates: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            if direction == "self":
                references.append(
                    {
                        "handle": "self",
                        "kind": "this_paper",
                        "title": own["title"] if own else "",
                        "authors": own["authors"] if own else [],
                        "year": own["year"] if own else None,
                        "doi": own["doi"] if own else None,
                        "arxiv": own["arxiv"] if own else None,
                    }
                )
            else:
                record = catalog.get(item_id, {})
                references.append(
                    {
                        "handle": handle,
                        "reference_id": item_id,
                        "printed_text": record.get("printed_text", ""),
                        "fields": record.get("fields", {}),
                        "source_units": record.get("source_units", []),
                    }
                )
            candidates[handle] = [
                {
                    "target_id": offer["target_id"],
                    "rank": offer["rank"],
                    "score": offer["score"],
                    "signals": (offer["signals"] or {}).get("flags", []),
                    "title_sim_band": (offer["signals"] or {}).get("title_sim_band"),
                    "authors_shared": (offer["signals"] or {}).get("authors_shared", []),
                    "year_diff": (offer["signals"] or {}).get("year_diff"),
                    **(offer["target"] or {}),
                }
                for offer in offers[handle]
            ]
        return {"references": references, "candidates": candidates}

    def _aggregate_matching(
        self, database: Any, revision_id: str
    ) -> tuple[bool, dict[str, int] | None]:
        """Write the write-once ``matches.json`` once every item is decided."""
        states = [
            row[0]
            for row in database.execute(
                "SELECT state FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%'",
                [revision_id],
            ).fetchall()
        ]
        if any(state not in {"accepted", "accepted_with_warnings"} for state in states):
            return False, None
        if (
            database.execute(
                """SELECT 1 FROM match_assignments a
                   WHERE a.revision_id = ? AND NOT EXISTS (
                       SELECT 1 FROM match_decisions d
                       WHERE d.revision_id = a.revision_id
                         AND d.direction = a.direction AND d.item_id = a.item_id)""",
                [revision_id],
            ).fetchone()
            is not None
        ):
            return False, None
        rows = database.execute(
            """SELECT direction, item_id, decision, target_id, origin,
                      confidence, score, signals
               FROM match_decisions WHERE revision_id = ?""",
            [revision_id],
        ).fetchall()
        if not any(row[0] == "self" for row in rows):
            return False, None
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        order = {
            item["reference_id"]: ordinal
            for ordinal, item in enumerate(catalog["references"])
        }
        handles = {item["reference_id"]: item["handle"] for item in catalog["references"]}
        rows.sort(key=lambda row: (row[0] != "self", order.get(row[1], 0)))
        decisions = [
            {
                "direction": direction,
                "item_id": item_id,
                "handle": "self" if direction == "self" else handles.get(item_id),
                "decision": decision,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
                "signals": json.loads(signals) if isinstance(signals, str) else signals,
            }
            for direction, item_id, decision, target_id, origin, confidence, score, signals in rows
        ]
        forward = [item for item in decisions if item["direction"] == "forward"]
        self_item = next(item for item in decisions if item["direction"] == "self")
        summary = {
            "forward_items": len(forward),
            "matched": sum(item["decision"] == "match" for item in forward),
            "unmatched": sum(item["decision"] == "none" for item in forward),
            "auto": sum(item["origin"] == "auto" for item in forward),
            "worker": sum(item["origin"] == "worker" for item in forward),
            "degraded": sum(item["origin"] == "degraded" for item in forward),
            "probable": sum(
                item["decision"] == "match" and item["confidence"] == "probable"
                for item in forward
            ),
            "self_match": self_item["target_id"] if self_item["decision"] == "match" else None,
        }
        output = {
            "document": {
                "revision_id": revision_id,
                "stage": "matching",
                "status": "complete_with_degraded" if summary["degraded"] or self_item["origin"] == "degraded" else "complete",
            },
            "summary": summary,
            "decisions": decisions,
        }
        self.store.write_once_text(
            revision_id,
            "matches.json",
            json.dumps(output, indent=2, sort_keys=True) + "\n",
        )
        self._complete_revision(database, revision_id)
        return True, {
            "match_decisions": len(decisions),
            "matched": summary["matched"],
            "unmatched": summary["unmatched"],
        }

    def _complete_revision(self, database: Any, revision_id: str) -> bool:
        """Write the manifest and mark the revision ready, but only once the
        context, summary and match artifacts all exist."""
        names = (
            "citations.json",
            "citation_contexts.json",
            "summaries.json",
            "matches.json",
        )
        if self._is_superseded(database, revision_id):
            return False
        if not all(self.store.revision_path(revision_id, name).is_file() for name in names):
            return False
        front_matter = database.execute(
            "SELECT state, issues FROM tasks WHERE revision_id = ? AND stage = 'front_matter'",
            [revision_id],
        ).fetchall()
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
            return False
        citation_records, context_output, summary_output, match_output = (
            json.loads(self.store.read_text(revision_id, name)) for name in names
        )
        stage_warnings: dict[str, int] = {}
        for task_stage, count in database.execute(
            "SELECT stage, warning_count FROM tasks WHERE revision_id = ?",
            [revision_id],
        ).fetchall():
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
                for task_id, value in database.execute(
                    """SELECT task_id, issues FROM tasks
                       WHERE revision_id = ? AND issues IS NOT NULL
                       ORDER BY created_at, task_id""",
                    [revision_id],
                ).fetchall()
                for issue in json.loads(value)
            ],
        }
        text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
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
        database.execute(
            "UPDATE revisions SET status = ? WHERE revision_id = ?",
            [status, revision_id],
        )
        return True

    @staticmethod
    def _match_review(database: Any, revision_id: str) -> dict[str, Any] | None:
        """Counts by origin/decision, every probable match and the self result."""
        rows = database.execute(
            """SELECT direction, item_id, decision, target_id, origin, confidence, score
               FROM match_decisions WHERE revision_id = ? ORDER BY direction, item_id""",
            [revision_id],
        ).fetchall()
        if not rows:
            return None
        counts: dict[str, int] = {}
        probable: list[dict[str, Any]] = []
        self_match: dict[str, Any] | None = None
        for direction, item_id, decision, target_id, origin, confidence, score in rows:
            key = f"{origin}_{decision}"
            counts[key] = counts.get(key, 0) + 1
            entry = {
                "item_id": item_id,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
            }
            if direction == "self":
                self_match = {"decision": decision, **entry}
            elif decision == "match" and confidence == "probable":
                probable.append(entry)
        return {
            "counts": counts,
            "probable": probable,
            "self": self_match,
        }

    def _aggregate_citations(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        rows = database.execute(
            """SELECT task_id, accepted_content, state, warning_count
               FROM tasks
               WHERE revision_id = ? AND stage LIKE 'citations:%'
               ORDER BY scope_start, stage""",
            [revision_id],
        ).fetchall()
        successful = {"accepted", "accepted_with_warnings"}
        if any(row[2] not in successful for row in rows):
            return False, None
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
        self.store.write_once_text(
            revision_id,
            "citations.json",
            json.dumps(records, indent=2, sort_keys=True) + "\n",
        )
        run_row = database.execute(
            """SELECT rt.run_id
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               WHERE t.revision_id = ? LIMIT 1""",
            [revision_id],
        ).fetchone()
        if run_row is None:
            raise ValidationError("revision is not attached to an ingest run")
        if rows:
            dependency_task_id = rows[-1][0]
        else:
            dependency = database.execute(
                "SELECT task_id FROM tasks WHERE revision_id = ? AND stage = 'bibliography'",
                [revision_id],
            ).fetchone()
            if dependency is None:
                raise ValidationError("citation aggregation has no upstream task")
            dependency_task_id = dependency[0]
        existing = database.execute(
            """SELECT 1 FROM tasks
               WHERE revision_id = ?
                 AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
               LIMIT 1""",
            [revision_id],
        ).fetchone()
        if existing is None:
            self._create_enrichment_tasks(
                database,
                run_row[0],
                revision_id,
                dependency_task_id,
                records,
            )
        database.execute(
            "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status <> 'matching_pending'",
            [revision_id],
        )
        return True, metrics

    def _aggregate_enrichment(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        rows = database.execute(
            """SELECT task_id, stage, state, accepted_content, scope_ranges
               FROM tasks
               WHERE revision_id = ?
                 AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
               ORDER BY stage, scope_start, task_id""",
            [revision_id],
        ).fetchall()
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
        seen_contexts: set[str] = set()
        contexts = [
            item
            for item in contexts
            if item["occurrence_id"] in occurrence_order
            and item["occurrence_id"] not in seen_contexts
            and not seen_contexts.add(item["occurrence_id"])
        ]
        contexts.sort(key=lambda item: occurrence_order[item["occurrence_id"]])

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        section_order = {
            section["section_id"]: ordinal
            for ordinal, section in enumerate(structure["sections"])
            if section.get("role") not in {"references", "bibliography", "front_matter"}
            and section.get("source_units")
        }
        seen_sections: set[str] = set()
        sections = [
            item
            for item in sections
            if item["section_id"] in section_order
            and item["section_id"] not in seen_sections
            and not seen_sections.add(item["section_id"])
        ]
        sections.sort(key=lambda item: section_order[item["section_id"]])

        uncertain_contexts = sum(
            item["confidence"] == "low" or item["uncertainty"] is not None
            for item in contexts
        )
        context_output = {
            "document": {
                "revision_id": revision_id,
                "stage": "citation_contexts",
                "status": (
                    "complete_with_uncertainty"
                    if uncertain_contexts
                    else "complete"
                ),
            },
            "contexts": contexts,
        }
        summary_output = {
            "document": {
                "revision_id": revision_id,
                "stage": "summaries",
                "status": "complete",
            },
            "paper": paper,
            "sections": sections,
        }
        if paper is None or len(sections) < len(section_order):
            summary_output["document"]["status"] = "incomplete"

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
        self.store.write_once_text(
            revision_id,
            "citation_contexts.json",
            json.dumps(context_output, indent=2, sort_keys=True) + "\n",
        )
        self.store.write_once_text(
            revision_id,
            "summaries.json",
            json.dumps(summary_output, indent=2, sort_keys=True) + "\n",
        )
        self._complete_revision(database, revision_id)
        return True, metrics

    def _reported_concerns(self, database: Any, task_id: str) -> frozenset[str]:
        codes: set[str] = set()
        for (value,) in database.execute(
            "SELECT diagnostics FROM task_submissions WHERE task_id = ?",
            [task_id],
        ).fetchall():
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
        database: Any = None,
    ) -> tuple[tuple[str, dict[str, Any], dict[str, int]] | None, str]:
        """Return the best acceptable result once a task is out of attempts."""
        if kind == "matching":
            result = self._degrade_matching(database, revision_id, stage, content)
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
        row = database.execute(
            "SELECT state, claim_token, lease_expires_at, claimed_at FROM tasks WHERE task_id = ?",
            [task_id],
        ).fetchone()
        if row is None or not self._valid_claim(*row[:3], claim_token):
            return None
        now = _utcnow()
        expires = now + timedelta(seconds=self.settings.task_lease_seconds)
        if row[3] is not None:
            expires = min(expires, row[3] + timedelta(seconds=self.settings.max_attempt_seconds))
        if expires > row[2]:
            database.execute(
                "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ?",
                [expires, task_id],
            )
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
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, attempts, max_attempts, state,
                          claim_token, lease_expires_at, input_artifact, phase,
                          accepted_content, last_error_key, same_error_count,
                          warning_count, scope_ranges, issues
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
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
            if lines_task:
                working = content
                try:
                    validated = self._validate_matching(
                        database, revision_id, stage, content
                    )
                    diagnostics = []
                except ProposalValidationError as exc:
                    validated = None
                    diagnostics = [
                        item.as_dict() for item in exc.diagnostics
                    ]
            elif structured:
                working = content
                try:
                    structured_records, structured_metrics = (
                        self._validate_structured_task(
                            revision_id,
                            stage,
                            content,
                            decoded_ranges,
                            waived,
                        )
                    )
                    validated = (content, structured_records, structured_metrics)
                    diagnostics = []
                except ProposalValidationError as exc:
                    validated = None
                    diagnostics = [
                        item.as_dict() for item in exc.diagnostics
                    ]
            else:
                working, validated, diagnostics = self._validate_fragments(
                    revision_id,
                    kind,
                    phase,
                    accepted_content or "",
                    content,
                    decoded_ranges,
                    waived,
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
                        database,
                    )
                    degraded = validated is not None
                if validated is None:
                    state = (
                        "aborted"
                        if attempt >= maximum
                        else "retry_required"
                    )
                    source_lines = addressed_units(
                        self.store.read_text(revision_id, input_artifact)
                    )
                    worker_diagnostics = _worker_diagnostics(
                        diagnostics,
                        source_lines,
                        can_retry=state == "retry_required",
                        atomic_structure=kind == "structure",
                        structured=structured,
                        decision_lines=lines_task,
                    )
                    confirmable = bool(diagnostics) and all(
                        item.get("code") in CONFIRMABLE_CODES
                        for item in diagnostics
                    )
                    # A retry keeps the claim (state stays running, same
                    # token and lease); only an abort releases it.
                    keep_claim = state == "retry_required"
                    database.execute(
                        """UPDATE tasks
                           SET attempts = ?, state = ?, accepted_content = ?,
                               last_error_key = ?, same_error_count = ?,
                               claim_token = CASE WHEN ? THEN claim_token END,
                               claimed_at = CASE WHEN ? THEN claimed_at END,
                               lease_expires_at = CASE WHEN ? THEN lease_expires_at END,
                               offered_at = ?
                           WHERE task_id = ?""",
                        [
                            attempt,
                            "running" if keep_claim else state,
                            working,
                            error_key,
                            repeats,
                            keep_claim,
                            keep_claim,
                            keep_claim,
                            _ATTEMPT_COUNTED if keep_claim else None,
                            task_id,
                        ],
                    )
                    self._record_submission(
                        database,
                        task_id,
                        attempt,
                        content,
                        state,
                        diagnostics,
                    )
                    if kind == "front_matter" and state == "aborted":
                        # Out of attempts: close the authors task without records.
                        state = self._settle_front_matter(database, task_id)
                    return {
                        "outcome": state,
                        "attempt": attempt,
                        "remaining_attempts": maximum - attempt,
                        "accepted_fragment_count": (
                            0
                            if structured or lines_task
                            else len(split_fragments(working))
                        ),
                        "diagnostics": _compact_diagnostics(worker_diagnostics),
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

            assert validated is not None
            marked, records, metrics = validated
            issues = self._issues(
                json.loads(prior_issues) if prior_issues else [],
                stage=kind,
                phase=phase,
                diagnostics=diagnostics if (fallback or degraded) else [],
                resolution="retries_exhausted" if degraded else "server_fallback",
                warnings=records.get("warnings") or [],
                confirmed_by_worker=confirm and not (fallback or degraded),
            )
            warning_count += len(issues) - (
                len(json.loads(prior_issues)) if prior_issues else 0
            )
            accepted_state = (
                "accepted_with_warnings"
                if warning_count
                else "accepted"
            )
            run_id = self._run_id_for_task(database, task_id)

            if kind == "structure":
                self.store.write_once_text(
                    revision_id,
                    "normalized.structure.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "structure.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                self._create_bibliography_task(
                    database,
                    run_id,
                    revision_id,
                    task_id,
                )
                # Parallel to bibliography; the revision cannot complete before
                # its citation, summary and match workers run, so creating it
                # here is early enough. Listed after the other ready tasks.
                self._create_front_matter_task(
                    database, run_id, revision_id, task_id, marked, records
                )
                outcome = accepted_state
                artifact = "normalized.structure.txt"
                next_action = "report_accepted"
            elif kind == "bibliography" and phase == "index":
                self.store.write_once_text(
                    revision_id,
                    "normalized.bibliography.indexed.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "bibliography.indexed.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = 0, state = 'pending', phase = 'enrich',
                           input_artifact = 'normalized.bibliography.indexed.txt',
                           accepted_content = '', last_error_key = NULL,
                           same_error_count = 0, warning_count = ?,
                           prompt_sha256 = ?, claim_token = NULL,
                           claimed_at = NULL, lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        warning_count,
                        sha256(
                            self._prompt("bibliography", "enrich").encode()
                        ),
                        task_id,
                    ],
                )
                outcome = "continue"
                artifact = "normalized.bibliography.indexed.txt"
                next_action = "acquire_next_phase"
            elif kind == "bibliography":
                self.store.write_once_text(
                    revision_id,
                    "normalized.bibliography.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "bibliography.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                citation_tasks = self._create_citation_tasks(
                    database,
                    run_id,
                    revision_id,
                    task_id,
                )
                self._plan_matching(database, run_id, revision_id, task_id)
                if not citation_tasks:
                    self._aggregate_citations(database, revision_id)
                outcome = accepted_state
                artifact = "normalized.bibliography.txt"
                next_action = "report_accepted"
            elif kind == "front_matter":
                self.store.write_once_text(
                    revision_id, "normalized.front_matter.txt", marked
                )
                self.store.write_once_text(
                    revision_id,
                    "front_matter.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [attempt, accepted_state, working, warning_count, task_id],
                )
                self._complete_revision(database, revision_id)
                outcome = accepted_state
                artifact = "front_matter.records.json"
                next_action = "report_accepted"
            elif kind == "citations":
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_citations(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = (
                    "normalized.citations.txt" if aggregated else None
                )
                next_action = "report_accepted"
            elif lines_task:
                self._record_match_decisions(
                    database, revision_id, records["decisions"]
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        marked,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_matching(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = "matches.json" if aggregated else None
                next_action = "report_accepted"
            else:
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_enrichment(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = (
                    "citation_contexts.json"
                    if aggregated and kind == "citation_contexts"
                    else "summaries.json"
                    if aggregated
                    else None
                )
                next_action = "report_accepted"

            database.execute(
                "UPDATE tasks SET issues = CAST(? AS JSON) WHERE task_id = ?",
                [json.dumps(issues), task_id],
            )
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
                "accepted_fragment_count": (
                    0
                    if structured or lines_task
                    else len(split_fragments(working))
                ),
                "warnings": _compact_diagnostics(
                    _worker_diagnostics(
                        diagnostics,
                        addressed_units(
                            self.store.read_text(revision_id, input_artifact)
                        ),
                        can_retry=False,
                    )
                )
                if fallback or degraded
                else [],
                "next": {
                    "action": next_action,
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

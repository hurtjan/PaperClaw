"""Summaries stage: source-grounded paper and section summaries.

Unlike the markup stages the worker answers with one JSON object.  `accept_summaries`
validates it for either a `paper` assignment (exactly `{"paper": {...}}`, null allowed only as
a confirmable `missing_paper_summary` concern) or a `sections` assignment (exactly
`{"sections": [...]}`, one record per assigned `section_id`).  Every record has exactly
`summary`, `evidence` and `limitations` (plus `section_id` for sections); each evidence block
is `{source_units, quote}` with contiguous `L<n>` units inside the task's ranges, and the quote
must be one unambiguous substring of the visible text (markers stripped), which is stored in
its canonical source form.  All failing records are reported together so one retry can fix
them.  Returns `(records, metrics)`; it never touches a database.
"""
from __future__ import annotations

import re
from typing import Any

from .diagnostics import Concerns, Diagnostic, ProposalValidationError, reject
from .markup import strip_markers
from .patch import addressed_units, canonical_substring
from .stage import document_header, parse_json_object


def _unit_number(unit: Any) -> int | None:
    if not isinstance(unit, str) or not re.fullmatch(r"L[1-9][0-9]*", unit):
        return None
    return int(unit[1:])


def _evidence_block(
    block: Any,
    *,
    visible_lines: list[str],
    allowed_lines: set[int],
    field: str,
) -> dict[str, Any]:
    """Validate one evidence block (consecutive allowed source units plus a quote found in their
    text) and return it with the quote in its canonical source form."""
    if not isinstance(block, dict) or set(block) != {"source_units", "quote"}:
        reject(
            "invalid_summary_evidence",
            "Each evidence block must contain exactly source_units and quote.",
        )
    raw_units = block["source_units"]
    if not isinstance(raw_units, list) or not raw_units:
        reject(
            "invalid_source_units",
            "Evidence source_units must be a non-empty list.",
        )
    numbers = [_unit_number(unit) for unit in raw_units]
    if any(number is None for number in numbers):
        reject(
            "invalid_source_units",
            "Evidence source_units must contain L-number anchors.",
        )
    line_numbers = [number for number in numbers if number is not None]
    if line_numbers != list(range(line_numbers[0], line_numbers[-1] + 1)):
        reject(
            "noncontiguous_source_units",
            "Evidence source_units must be unique and contiguous.",
            units=tuple(str(unit) for unit in raw_units),
        )
    if any(number not in allowed_lines for number in line_numbers):
        reject(
            "source_evidence_outside_task_scope",
            "Summary evidence uses source units outside this task's ranges.",
            units=tuple(str(unit) for unit in raw_units),
        )
    source_text = "\n".join(visible_lines[number - 1] for number in line_numbers)
    quote = block["quote"]
    canonical = (
        canonical_substring(
            source_text, quote, first_occurrence=len(line_numbers) == 1
        )
        if isinstance(quote, str)
        else None
    )
    occurrences = (
        source_text.count(quote) if isinstance(quote, str) and quote else 0
    )
    if canonical is None:
        reject(
            "source_evidence_mismatch",
            "Evidence quote must be one exact, unambiguous substring of its source units.",
            units=tuple(str(unit) for unit in raw_units),
            source_text=source_text,
            received=quote if isinstance(quote, str) else None,
            hint=(
                f"The quote occurs {occurrences} times in these lines; use a "
                "longer quote (or address a single line). "
                if occurrences > 1
                else ""
            )
            + (
                "Remove all pc-* tags (keep their inner text) and any [L#] "
                "prefix; quote an exact substring of the visible source text."
            ),
            field=field,
        )
    return {"source_units": list(raw_units), "quote": canonical}


def _evidence(
    value: Any,
    *,
    visible_lines: list[str],
    allowed_lines: set[int],
    label: str = "evidence",
) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not value:
        reject(
            "missing_summary_evidence",
            "Every summary must cite at least one exact source evidence block.",
        )
    result: list[dict[str, Any]] = []
    failures: list[Diagnostic] = []
    for index, block in enumerate(value, 1):
        try:
            result.append(
                _evidence_block(
                    block,
                    visible_lines=visible_lines,
                    allowed_lines=allowed_lines,
                    field=f"{label} #{index}",
                )
            )
        except ProposalValidationError as exc:
            # Keep scanning so one retry can fix every failing evidence block.
            failures.extend(exc.diagnostics)
    if failures:
        raise ProposalValidationError(*failures)
    return result


def _summary_record(
    value: Any,
    *,
    visible_lines: list[str],
    allowed_lines: set[int],
    expected_section_id: str | None,
) -> dict[str, Any]:
    """Validate one summary record (summary text, grounded evidence, limitations, and the
    assigned section_id for a section summary) and return it normalized."""
    expected_keys = {"summary", "evidence", "limitations"}
    if expected_section_id is not None:
        expected_keys.add("section_id")
    if not isinstance(value, dict) or set(value) != expected_keys:
        reject(
            "invalid_summary_record",
            "A summary record has missing or unsupported fields.",
        )
    if expected_section_id is not None and value["section_id"] != expected_section_id:
        reject(
            "summary_section_mismatch",
            "The section_id must match the assigned server section.",
            expected=expected_section_id,
            received=(
                value["section_id"] if isinstance(value["section_id"], str) else None
            ),
        )
    summary = value["summary"]
    if not isinstance(summary, str) or not summary.strip():
        reject(
            "invalid_summary_text",
            "summary must be a non-empty source-grounded string.",
        )
    limitations = value["limitations"]
    if not isinstance(limitations, list) or any(
        not isinstance(item, str) or not item.strip() for item in limitations
    ):
        reject(
            "invalid_summary_limitations",
            "limitations must be a list of non-empty strings; use [] only when none are supported by the source.",
        )
    result = {
        "summary": summary.strip(),
        "evidence": _evidence(
            value["evidence"],
            visible_lines=visible_lines,
            allowed_lines=allowed_lines,
            label=(
                f"{expected_section_id} evidence"
                if expected_section_id is not None
                else "paper evidence"
            ),
        ),
        "limitations": [item.strip() for item in limitations],
    }
    if expected_section_id is not None:
        result["section_id"] = expected_section_id
    return result


def accept_summaries(
    addressed_citations: str,
    assignment_kind: str,
    assigned_sections: list[dict[str, Any]],
    allowed_ranges: list[dict[str, int]],
    content: str,
    revision_id: str,
    *,
    waived: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], dict[str, int]]:
    """Validate one paper or bounded section-summary task."""
    concerns = Concerns(waived)
    payload = parse_json_object(content, "summary")
    visible_lines = [
        strip_markers(line)
        for line in addressed_units(addressed_citations)
    ]
    allowed_lines = {
        line
        for item in allowed_ranges
        for line in range(item["start"], item["end"] + 1)
    }
    if assignment_kind == "paper":
        if set(payload) != {"paper"}:
            reject(
                "invalid_summary_payload",
                "The paper-summary task must return exactly one paper object.",
            )
        if payload["paper"] is None:
            concerns.flag(
                "missing_paper_summary",
                "The paper summary is null. Return a source-grounded paper "
                "summary; confirm only if the paper cannot be summarized.",
            )
            paper = None
        else:
            paper = _summary_record(
                payload["paper"],
                visible_lines=visible_lines,
                allowed_lines=allowed_lines,
                expected_section_id=None,
            )
        warnings = concerns.settle()
        return (
            {
                "document": document_header(
                    revision_id,
                    "summaries",
                    "complete" if paper is not None else "missing",
                ),
                "paper": paper,
                "sections": [],
                "warnings": warnings,
            },
            {"paper_summaries": int(paper is not None), "section_summaries": 0},
        )

    if assignment_kind != "sections":
        reject("invalid_summary_assignment", "Unknown summary assignment kind.")
    if set(payload) != {"sections"} or not isinstance(payload["sections"], list):
        reject(
            "invalid_summary_payload",
            "The section-summary task must return exactly one sections array.",
        )
    expected_ids = [section["section_id"] for section in assigned_sections]
    submitted_by_id: dict[str, Any] = {}
    duplicated = False
    for item in payload["sections"]:
        if not isinstance(item, dict) or not isinstance(item.get("section_id"), str):
            reject(
                "invalid_summary_record",
                "Every section summary must include its assigned section_id.",
            )
        if item["section_id"] in submitted_by_id:
            duplicated = True
            continue
        submitted_by_id[item["section_id"]] = item
    if duplicated or set(submitted_by_id) != set(expected_ids):
        concerns.flag(
            "summary_section_coverage_mismatch",
            "Return exactly one summary for each assigned section_id and no others.",
            expected=" ".join(expected_ids),
            received=" ".join(submitted_by_id),
        )

    records: list[dict[str, Any]] = []
    failures: list[Diagnostic] = []
    for section_id in expected_ids:
        if section_id not in submitted_by_id:
            continue
        try:
            records.append(
                _summary_record(
                    submitted_by_id[section_id],
                    visible_lines=visible_lines,
                    allowed_lines=allowed_lines,
                    expected_section_id=section_id,
                )
            )
        except ProposalValidationError as exc:
            # Report every failing section at once so one retry can fix them all.
            failures.extend(exc.diagnostics)
    if failures:
        raise ProposalValidationError(*failures)
    return (
        {
            "document": document_header(revision_id, "summaries"),
            "paper": None,
            "sections": records,
            "warnings": concerns.settle(),
        },
        {"paper_summaries": 0, "section_summaries": len(records)},
    )

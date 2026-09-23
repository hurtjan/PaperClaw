from __future__ import annotations

import json
import re
from typing import Any

from .diagnostics import reject
from .markup import (
    TOKEN,
    added_markers,
    ensure_preserved,
    parse_elements,
    strip_markers,
)
from .patch import addressed_units, apply_fragments, render_addressed

_HANDLE = re.compile(r"bib_[a-z0-9][a-z0-9_:-]*")


def _marker_name(marker: str) -> str:
    match = TOKEN.fullmatch(marker)
    if match is None:
        return ""
    return match.group("open") or match.group("close") or ""


def _section_at(
    sections: list[dict[str, Any]],
    unit: str,
) -> dict[str, Any] | None:
    containing = [
        section for section in sections if unit in section["source_units"]
    ]
    return (
        min(containing, key=lambda section: len(section["source_units"]))
        if containing
        else None
    )


def accept_citations(
    addressed_bibliography: str,
    structure_records: dict[str, Any],
    bibliography_records: dict[str, Any],
    content: str,
    revision_id: str,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    before = addressed_units(addressed_bibliography)
    after = apply_fragments(
        content,
        before,
        allow_empty=True,
        allow_whitespace_variance=True,
    )
    ensure_preserved(before, after)
    for marker in added_markers(before, after):
        if _marker_name(marker) != "cite":
            reject(
                "marker_not_allowed_in_citations",
                "The citations stage may add only <pc-cite> markers.",
                received=marker,
            )

    elements = parse_elements(after)
    citations = [element for element in elements if element.name == "cite"]
    reference_ids = {
        reference["handle"]: reference["reference_id"]
        for reference in bibliography_records["references"]
    }
    records: list[dict[str, Any]] = []
    for ordinal, citation in enumerate(citations, 1):
        if citation.parent in {"bibliography", "bib"}:
            reject(
                "citation_inside_bibliography",
                "An in-text citation cannot appear inside a bibliography region.",
                units=(f"L{citation.first + 1}",),
            )
        if not citation.text.strip():
            reject(
                "empty_citation_span",
                "An in-text citation must contain printed source text.",
                units=(f"L{citation.first + 1}",),
            )

        attributes = citation.attributes
        handles = (
            [attributes["ref"]]
            if attributes.get("ref")
            else attributes.get("refs", "").split()
        )
        invalid = [handle for handle in handles if not _HANDLE.fullmatch(handle)]
        if invalid:
            reject(
                "invalid_citation_reference",
                "Citation references must use canonical bib_* IDs.",
                units=(f"L{citation.first + 1}",),
                received=" ".join(invalid),
            )
        resolved_ids = [
            reference_ids[handle]
            for handle in handles
            if handle in reference_ids
        ]
        if handles and len(resolved_ids) == len(handles):
            status = "resolved"
        else:
            reason = attributes.get("resolution")
            status = (
                f"unresolved_{reason}"
                if reason in {"ambiguous", "missing_reference"}
                else "unresolved"
            )
        record: dict[str, Any] = {
            "occurrence_id": f"occ_{revision_id}_{ordinal}",
            "visible_text": citation.text,
            "source_units": [
                f"L{index + 1}"
                for index in range(citation.first, citation.last + 1)
            ],
            "start": len(
                strip_markers(
                    after[citation.first][: citation.open_start]
                )
            ),
            "end": len(
                strip_markers(
                    after[citation.last][: citation.close_start]
                )
            ),
            "status": status,
            "handles": handles,
            "reference_ids": resolved_ids,
        }
        section = _section_at(
            structure_records["sections"],
            f"L{citation.first + 1}",
        )
        if section is not None:
            record["section_id"] = section["section_id"]
        records.append(record)

    result = {
        "document": {
            "revision_id": revision_id,
            "stage": "citations",
            "status": (
                "unresolved"
                if any(item["status"].startswith("unresolved") for item in records)
                else "complete"
            ),
        },
        "bibliography_type": bibliography_records["bibliography_type"],
        "references": bibliography_records["references"],
        "occurrences": records,
    }
    metrics = {
        "bibliography_entries": len(bibliography_records["references"]),
        "citation_occurrences": len(records),
        "resolved": sum(item["status"] == "resolved" for item in records),
        "unresolved": sum(
            item["status"].startswith("unresolved") for item in records
        ),
    }
    return render_addressed(after), result, metrics


def _structured_object(content: str, *, stage: str) -> dict[str, Any]:
    try:
        value = json.loads(content)
    except (TypeError, json.JSONDecodeError):
        reject(
            "invalid_json_response",
            f"The {stage} response must be one complete JSON object.",
        )
    if not isinstance(value, dict):
        reject(
            "invalid_json_response",
            f"The {stage} response must be one complete JSON object.",
        )
    return value


def _unit_number(unit: Any) -> int | None:
    if not isinstance(unit, str) or not re.fullmatch(r"L[1-9][0-9]*", unit):
        return None
    return int(unit[1:])


def _source_block(
    value: Any,
    *,
    field: str,
    visible_lines: list[str],
    allowed_lines: set[int],
    required: bool,
) -> dict[str, Any] | None:
    if value is None and not required:
        return None
    if not isinstance(value, dict):
        reject(
            "invalid_source_block",
            f"{field} must be an exact source block or null when optional.",
        )
    if set(value) != {"source_units", "text"}:
        reject(
            "invalid_source_block",
            f"{field} must contain exactly source_units and text.",
        )
    raw_units = value.get("source_units")
    if not isinstance(raw_units, list) or not raw_units:
        reject(
            "invalid_source_units",
            f"{field}.source_units must be a non-empty list.",
        )
    numbers = [_unit_number(unit) for unit in raw_units]
    if any(number is None for number in numbers):
        reject(
            "invalid_source_units",
            f"{field}.source_units must contain L-number anchors.",
        )
    line_numbers = [number for number in numbers if number is not None]
    if line_numbers != list(range(line_numbers[0], line_numbers[-1] + 1)):
        reject(
            "noncontiguous_source_units",
            f"{field}.source_units must be unique and contiguous.",
            units=tuple(str(unit) for unit in raw_units),
        )
    if any(number not in allowed_lines for number in line_numbers):
        reject(
            "source_evidence_outside_task_scope",
            f"{field} uses source units outside this task's allowed ranges.",
            units=tuple(str(unit) for unit in raw_units),
        )
    source_text = "\n".join(visible_lines[number - 1] for number in line_numbers)
    submitted_text = value.get("text")
    if (
        not isinstance(submitted_text, str)
        or not submitted_text
        or source_text.count(submitted_text) != 1
    ):
        reject(
            "source_evidence_mismatch",
            f"{field}.text must be one exact, unambiguous substring of its source units.",
            units=tuple(str(unit) for unit in raw_units),
            source_text=source_text,
            received=submitted_text if isinstance(submitted_text, str) else None,
        )
    return {"source_units": list(raw_units), "text": submitted_text}


def accept_citation_contexts(
    addressed_citations: str,
    assigned_occurrences: list[dict[str, Any]],
    allowed_ranges: list[dict[str, int]],
    content: str,
    revision_id: str,
) -> tuple[dict[str, Any], dict[str, int]]:
    """Validate one bounded context shard without changing citation identity."""
    payload = _structured_object(content, stage="citation context")
    if set(payload) != {"contexts"} or not isinstance(payload["contexts"], list):
        reject(
            "invalid_context_payload",
            "Return exactly one contexts array in the JSON object.",
        )

    expected_by_id = {
        occurrence["occurrence_id"]: occurrence for occurrence in assigned_occurrences
    }
    received_ids = [
        item.get("occurrence_id") if isinstance(item, dict) else None
        for item in payload["contexts"]
    ]
    if (
        any(not isinstance(item, str) for item in received_ids)
        or len(received_ids) != len(set(received_ids))
        or set(received_ids) != set(expected_by_id)
    ):
        reject(
            "citation_context_coverage_mismatch",
            "Return exactly one context for every assigned occurrence_id and no others.",
            expected=" ".join(expected_by_id),
            received=" ".join(str(item) for item in received_ids),
        )

    visible_lines = [
        strip_markers(line)
        for line in addressed_units(addressed_citations)
    ]
    allowed_lines = {
        line
        for item in allowed_ranges
        for line in range(item["start"], item["end"] + 1)
    }
    records: list[dict[str, Any]] = []
    uncertain = 0
    for submitted in payload["contexts"]:
        assert isinstance(submitted, dict)
        if set(submitted) != {
            "occurrence_id",
            "context",
            "summary",
            "uncertainty",
        }:
            reject(
                "invalid_context_record",
                "Each context record must contain occurrence_id, context, summary, and uncertainty.",
            )
        occurrence = expected_by_id[submitted["occurrence_id"]]
        context = submitted["context"]
        if not isinstance(context, dict) or set(context) != {
            "before",
            "current",
            "after",
        }:
            reject(
                "invalid_context_record",
                "context must contain exactly before, current, and after.",
            )
        before = _source_block(
            context["before"],
            field="context.before",
            visible_lines=visible_lines,
            allowed_lines=allowed_lines,
            required=False,
        )
        current = _source_block(
            context["current"],
            field="context.current",
            visible_lines=visible_lines,
            allowed_lines=allowed_lines,
            required=True,
        )
        after = _source_block(
            context["after"],
            field="context.after",
            visible_lines=visible_lines,
            allowed_lines=allowed_lines,
            required=False,
        )
        assert current is not None
        if not set(occurrence["source_units"]).issubset(current["source_units"]):
            reject(
                "citation_missing_from_current_context",
                "context.current must include every source unit of the assigned citation occurrence.",
                units=tuple(occurrence["source_units"]),
            )
        if occurrence["visible_text"] not in current["text"]:
            reject(
                "citation_missing_from_current_context",
                "context.current text must contain the assigned visible citation text.",
                units=tuple(occurrence["source_units"]),
            )
        summary = submitted["summary"]
        uncertainty = submitted["uncertainty"]
        if summary is not None and (not isinstance(summary, str) or not summary.strip()):
            reject(
                "invalid_context_summary",
                "summary must be a non-empty string or null when the citation use is unclear.",
            )
        if uncertainty is not None and (
            not isinstance(uncertainty, str) or not uncertainty.strip()
        ):
            reject(
                "invalid_context_uncertainty",
                "uncertainty must be a non-empty string or null.",
            )
        if summary is None and uncertainty is None:
            reject(
                "missing_context_uncertainty",
                "When summary is null, explain why the citation use is unclear in uncertainty.",
            )
        uncertain += summary is None or uncertainty is not None
        records.append(
            {
                **occurrence,
                "context": {
                    "before": before,
                    "current": current,
                    "after": after,
                },
                "summary": summary.strip() if isinstance(summary, str) else None,
                "uncertainty": (
                    uncertainty.strip() if isinstance(uncertainty, str) else None
                ),
            }
        )

    result = {
        "document": {
            "revision_id": revision_id,
            "stage": "citation_contexts",
            "status": "complete_with_uncertainty" if uncertain else "complete",
        },
        "contexts": records,
    }
    return result, {"citation_contexts": len(records), "uncertain_contexts": uncertain}

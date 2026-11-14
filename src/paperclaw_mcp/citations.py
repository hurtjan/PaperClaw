from __future__ import annotations

import json
import re
from typing import Any

from .diagnostics import Concerns, Diagnostic, ProposalValidationError, reject
from .markup import (
    ensure_preserved,
    parse_elements,
    reject_disallowed_markers,
    strip_markers,
)
from .patch import (
    addressed_units,
    apply_fragments,
    render_addressed,
)

_HANDLE = re.compile(r"bib_[a-z0-9][a-z0-9_:-]*")
# Printed bracketed numeric citations such as [16], [16, 96] or [3-5]; a
# following "(", "[" or ":" means a Markdown link or reference definition.
_NUMERIC_CITATION = re.compile(
    r"(?<![\w\]])\[\s*\d{1,3}(?:\s*[,;\u2013\u2014-]\s*\d{1,3})*\s*\](?![(\[:])"
)


def _dropped_citations(
    after: list[str],
    elements: list[Any],
    structure_records: dict[str, Any],
    scope: list[dict[str, int]] | None = None,
) -> list[tuple[int, str]]:
    """Printed numeric citations outside bibliography regions that no
    <pc-cite> span covers. With a non-empty ``scope`` (the task's inclusive
    one-based ``start``/``end`` line ranges) only lines inside it are reported;
    other shards own those lines."""
    skipped: set[int] = set()
    for region in structure_records.get("bibliographies", []):
        first = int(region["content_start"][1:]) - 1
        last = int(region["content_end"][1:]) - 1
        skipped.update(range(first, last + 1))
    covered: dict[int, list[tuple[int, int]]] = {}
    for element in elements:
        if element.name != "cite":
            continue
        for index in range(element.first, element.last + 1):
            start = (
                len(strip_markers(after[index][: element.open_start]))
                if index == element.first
                else 0
            )
            end = (
                len(strip_markers(after[index][: element.close_start]))
                if index == element.last
                else len(strip_markers(after[index]))
            )
            covered.setdefault(index, []).append((start, end))
    found: list[tuple[int, str]] = []
    for index, line in enumerate(after):
        if index in skipped:
            continue
        if scope and not any(
            item["start"] <= index + 1 <= item["end"] for item in scope
        ):
            continue
        visible = strip_markers(line)
        for match in _NUMERIC_CITATION.finditer(visible):
            if not any(
                start <= match.start() and match.end() <= end
                for start, end in covered.get(index, [])
            ):
                found.append((index, match.group(0)))
    return found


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
    *,
    require_coverage: bool = True,
    waived: frozenset[str] = frozenset(),
    scope: list[dict[str, int]] | None = None,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    # Partial candidates and the server fallback cannot judge coverage, so the
    # concern is downgraded to a recorded warning there. ``scope`` limits the
    # coverage check to this task's shard of the document.
    concerns = Concerns(
        waived if require_coverage else waived | {"citation_dropped"}
    )
    before = addressed_units(addressed_bibliography)
    after = apply_fragments(
        content,
        before,
        allow_empty=True,
        allow_whitespace_variance=True,
    )
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before,
        after,
        allowed={"cite"},
        code="marker_not_allowed_in_citations",
        message="The citations stage may add only <pc-cite> markers.",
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

    for index, text in _dropped_citations(
        after, elements, structure_records, scope
    ):
        concerns.flag(
            "citation_dropped",
            f"The source prints the citation {text} on this line but it is "
            "not marked with <pc-cite>.",
            units=(f"L{index + 1}",),
            received=text,
        )

    visible_lines = [strip_markers(line) for line in after]
    for record in records:
        record["context"] = cut_context(
            visible_lines, record, structure_records
        )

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
        "warnings": concerns.settle(),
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


_ABBREVIATIONS = frozenset(
    {
        "al", "e.g", "i.e", "fig", "figs", "eq", "eqs", "ref", "refs", "vs",
        "cf", "dr", "mr", "mrs", "ms", "prof", "sec", "secs", "tab", "no",
        "approx", "ca", "resp", "vol", "ed", "eds", "pp", "p", "st", "inc",
        "ltd", "co", "jr", "sr", "etc", "viz", "ch", "ph.d", "u.s", "u.k",
    }
)
_CLOSERS = "\"'”’)]}"
_OPENERS = "\"'“‘([{"
_BOUNDARY = re.compile(r"[.!?]+[" + re.escape(_CLOSERS) + r"]*(?=\s)")


def _is_abbreviation(text: str, dot: int) -> bool:
    """Whether the period at ``dot`` ends an abbreviation or an initial."""
    start = dot
    while start > 0 and not text[start - 1].isspace():
        start -= 1
    token = text[start:dot].lstrip(_OPENERS)
    if not token:
        return False
    if len(token) == 1 and token.isalpha():
        return True  # initial such as "J." in "J. Smith"
    if token.lower() in _ABBREVIATIONS:
        return True
    return bool(re.fullmatch(r"(?:[A-Za-z]\.)+[A-Za-z]", token))


def sentence_spans(text: str) -> list[tuple[int, int]]:
    """Sentence ``(start, end)`` offsets of ``text`` with whitespace trimmed.

    A sentence ends at ``.``, ``!`` or ``?`` (plus closing quotes/brackets)
    followed by whitespace and a capital letter, digit or opening mark, unless
    the period closes an abbreviation (``et al.``, ``e.g.``, ``Fig.``) or an
    initial. Decimals never split because no whitespace follows their dot.
    """
    spans: list[tuple[int, int]] = []
    start = 0
    for match in _BOUNDARY.finditer(text):
        end = match.end()
        following = text[end:].lstrip()
        if not following:
            continue
        nxt = following[0]
        if not (nxt.isupper() or nxt.isdigit() or nxt in _OPENERS):
            continue
        punctuation = match.group(0).rstrip(_CLOSERS)
        if punctuation == "." and _is_abbreviation(text, match.start() + len(punctuation) - 1):
            continue
        spans.append((start, end))
        start = end
    spans.append((start, len(text)))
    trimmed: list[tuple[int, int]] = []
    for first, last in spans:
        chunk = text[first:last]
        lead = len(chunk) - len(chunk.lstrip())
        trail = len(chunk) - len(chunk.rstrip())
        if first + lead < last - trail:
            trimmed.append((first + lead, last - trail))
    return trimmed


def _unit_index(unit: str) -> int:
    return int(unit[1:]) - 1


def _heading_unit(section: dict[str, Any]) -> str | None:
    """The unit holding a section's heading line.

    Structure records start each section's source_units at its heading line and
    carry no heading_unit; an explicit heading_unit still wins when present.
    """
    if section.get("role") == "front_matter":
        return None  # no heading line: its first unit is ordinary text
    if section.get("heading_unit"):
        return section["heading_unit"]
    units = section.get("source_units") or []
    return units[0] if units else None


def cut_context(
    visible_lines: list[str],
    occurrence: dict[str, Any],
    structure: dict[str, Any],
) -> dict[str, Any]:
    """Cut before/current/after sentence blocks around one citation occurrence.

    The window never leaves the occurrence's paragraph (blank lines and section
    heading lines break paragraphs; so do title/author/year metadata lines) or its section; ``before``/``after`` are
    ``None`` at those boundaries. ``current`` is every sentence the marker
    touches, so a citation spanning sentences yields both.
    """
    first = _unit_index(occurrence["source_units"][0])
    last = _unit_index(occurrence["source_units"][-1])
    sections = structure.get("sections", [])
    metadata = structure.get("metadata") or {}
    metadata_lines = {
        str(value).strip()
        for value in (
            metadata.get("title"),
            metadata.get("year"),
            *(metadata.get("authors") or []),
        )
        if value
    }
    sec_lo, sec_hi = 0, len(visible_lines) - 1
    headings = {
        _unit_index(unit)
        for unit in map(_heading_unit, sections)
        if unit
    }
    section = next(
        (
            item
            for item in sections
            if item.get("section_id") == occurrence.get("section_id")
        ),
        None,
    )
    if section is not None and section.get("source_units"):
        sec_lo = max(sec_lo, _unit_index(section["source_units"][0]))
        sec_hi = min(sec_hi, _unit_index(section["source_units"][-1]))

    def breaks(index: int) -> bool:
        line = visible_lines[index].strip()
        return not line or index in headings or line in metadata_lines

    lo, hi = first, last
    while lo - 1 >= sec_lo and not breaks(lo - 1):
        lo -= 1
    while hi + 1 <= sec_hi and not breaks(hi + 1):
        hi += 1

    offsets: list[int] = []
    pieces: list[str] = []
    position = 0
    for index in range(lo, hi + 1):
        offsets.append(position)
        pieces.append(visible_lines[index])
        position += len(visible_lines[index]) + 1
    text = "\n".join(pieces)
    mark_start = offsets[first - lo] + occurrence["start"]
    mark_end = offsets[last - lo] + occurrence["end"]

    spans = sentence_spans(text)
    if not spans:
        return {"before": None, "current": None, "after": None}
    touched = [
        position
        for position, (begin, end) in enumerate(spans)
        if begin < max(mark_end, mark_start + 1) and end > mark_start
    ]
    if not touched:
        # Marker sits in whitespace between sentences: take the nearest one.
        touched = [
            min(
                range(len(spans)),
                key=lambda p: min(
                    abs(spans[p][0] - mark_start), abs(spans[p][1] - mark_start)
                ),
            )
        ]

    def block(begin: int, end: int) -> dict[str, Any]:
        def line_of(offset: int) -> int:
            number = 0
            for number_, base in enumerate(offsets):
                if base <= offset:
                    number = number_
            return lo + number

        units = range(line_of(begin), line_of(max(begin, end - 1)) + 1)
        return {
            "source_units": [f"L{index + 1}" for index in units],
            "text": re.sub(r"\s+", " ", text[begin:end]).strip(),
        }

    current = block(spans[touched[0]][0], spans[touched[-1]][1])
    previous = spans[touched[0] - 1] if touched[0] > 0 else None
    following = spans[touched[-1] + 1] if touched[-1] + 1 < len(spans) else None
    return {
        "before": block(*previous) if previous else None,
        "current": current,
        "after": block(*following) if following else None,
    }


PURPOSES = (
    "background", "method", "data", "tool_software", "result_comparison",
    "support", "contrast_critique", "extension", "definition", "other",
)
STANCES = ("supporting", "neutral", "contrasting")
CONFIDENCES = ("high", "medium", "low")
MAX_CLAIM_CHARS = 300
_REQUIRED_KEYS = {"occurrence_id", "purpose", "stance", "claim", "confidence"}


def _judgment_record(
    submitted: dict[str, Any],
    occurrence: dict[str, Any],
) -> tuple[dict[str, Any], bool]:
    occurrence_id = occurrence["occurrence_id"]
    keys = set(submitted)
    if not _REQUIRED_KEYS <= keys or not keys <= _REQUIRED_KEYS | {"uncertainty"}:
        reject(
            "invalid_context_record",
            "Each record must contain occurrence_id, purpose, stance, claim, "
            "confidence and optionally uncertainty.",
            units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} record",
            received=" ".join(sorted(keys)),
        )
    failures: list[Diagnostic] = []
    for name, allowed in (
        ("purpose", PURPOSES),
        ("stance", STANCES),
        ("confidence", CONFIDENCES),
    ):
        if submitted[name] not in allowed:
            failures.append(
                Diagnostic(
                    f"invalid_context_{name}",
                    f"{name} must be one of: {', '.join(allowed)}.",
                    units=tuple(occurrence["source_units"]),
                    field=f"{occurrence_id} {name}",
                    received=str(submitted[name]),
                )
            )
    claim = submitted["claim"]
    if not isinstance(claim, str) or not claim.strip():
        failures.append(
            Diagnostic(
                "invalid_context_claim",
                "claim must be a non-empty string.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} claim",
            )
        )
    elif len(claim.strip()) > MAX_CLAIM_CHARS:
        failures.append(
            Diagnostic(
                "context_claim_too_long",
                f"claim must be one short sentence of at most {MAX_CLAIM_CHARS} characters.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} claim",
                received=str(len(claim.strip())),
            )
        )
    uncertainty = submitted.get("uncertainty")
    if uncertainty is not None and (
        not isinstance(uncertainty, str) or not uncertainty.strip()
    ):
        failures.append(
            Diagnostic(
                "invalid_context_uncertainty",
                "uncertainty must be a non-empty string or omitted/null.",
                units=tuple(occurrence["source_units"]),
            field=f"{occurrence_id} uncertainty",
            )
        )
    if failures:
        raise ProposalValidationError(*failures)
    note = uncertainty.strip() if isinstance(uncertainty, str) else None
    return (
        {
            **occurrence,
            "purpose": submitted["purpose"],
            "stance": submitted["stance"],
            "claim": claim.strip(),
            "confidence": submitted["confidence"],
            "uncertainty": note,
        },
        submitted["confidence"] == "low" or note is not None,
    )


def accept_citation_contexts(
    addressed_citations: str,
    assigned_occurrences: list[dict[str, Any]],
    allowed_ranges: list[dict[str, int]],
    content: str,
    revision_id: str,
    *,
    waived: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any], dict[str, int]]:
    """Validate one shard of purpose/stance/claim judgments.

    The text contexts are server-cut (``cut_context``) and already part of each
    assigned occurrence; the worker returns only judgments about them.
    """
    concerns = Concerns(waived)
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
        concerns.flag(
            "citation_context_coverage_mismatch",
            "Return exactly one context for every assigned occurrence_id and no others.",
            expected=" ".join(expected_by_id),
            received=" ".join(str(item) for item in received_ids),
        )

    records: list[dict[str, Any]] = []
    uncertain = 0
    failures: list[Diagnostic] = []
    seen: set[str] = set()
    for submitted in payload["contexts"]:
        # Unassigned or repeated records only survive a confirmed coverage
        # concern; they are dropped rather than stored.
        occurrence_id = (
            submitted.get("occurrence_id") if isinstance(submitted, dict) else None
        )
        if occurrence_id not in expected_by_id or occurrence_id in seen:
            continue
        seen.add(occurrence_id)
        try:
            record, is_uncertain = _judgment_record(
                submitted, expected_by_id[occurrence_id]
            )
        except ProposalValidationError as exc:
            # Report every failing record at once so one retry can fix them all.
            failures.extend(exc.diagnostics)
            continue
        uncertain += is_uncertain
        records.append(record)
    if failures:
        raise ProposalValidationError(*failures)

    result = {
        "document": {
            "revision_id": revision_id,
            "stage": "citation_contexts",
            "status": "complete_with_uncertainty" if uncertain else "complete",
        },
        "contexts": records,
        "warnings": concerns.settle(),
    }
    return result, {"citation_contexts": len(records), "uncertain_contexts": uncertain}

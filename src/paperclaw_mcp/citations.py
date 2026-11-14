"""Citations stage: in-text `<pc-cite>` occurrences linked to indexed bibliography handles.

`accept_citations` takes the bibliography-stage text and the worker's `<pc-cite>` markers
(the only marker this stage may add) and returns `(addressed text, records, metrics)`.  Each
occurrence gets an `occ_<revision>_<n>` id, its visible text and span, the source units, the
enclosing section, a cut-out context sentence, and a status: `resolved` when every `ref`/`refs`
handle is a known `bib_*` handle, otherwise `unresolved` or `unresolved_<reason>`.  A citation
inside a bibliography region or with no text is a hard error.  A printed bracketed numeric
citation such as `[16]` left unmarked outside the bibliography regions is a confirmable
`citation_dropped` concern, limited to the task's `scope` lines for shards.  The module also
re-exports `accept_citation_contexts`, `cut_context` and `sentence_spans`.
"""
from __future__ import annotations

import re
from typing import Any

from .bibliography import HANDLE
from .citation_contexts import accept_citation_contexts
from .context_cut import cut_context, sentence_spans
from .diagnostics import reject
from .markup import Element, parse_elements, strip_markers
from .patch import render_addressed
from .stage import apply_stage, coverage_concerns, document_header
from .structure import region_content
from .units import unit_id, unit_ids

__all__ = [
    "accept_citation_contexts",
    "accept_citations",
    "cut_context",
    "sentence_spans",
]

# Printed bracketed numeric citations such as [16], [16, 96] or [3-5]; a
# following "(", "[" or ":" means a Markdown link or reference definition.
_NUMERIC_CITATION = re.compile(
    r"(?<![\w\]])\[\s*\d{1,3}(?:\s*[,;\u2013\u2014-]\s*\d{1,3})*\s*\](?![(\[:])"
)


def _visible_spans(after: list[str], element: Element) -> list[tuple[int, int, int]]:
    """``(line index, start, end)`` of an element's visible text on each line it spans."""
    spans = []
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
        spans.append((index, start, end))
    return spans


def _dropped_citations(
    after: list[str],
    elements: list[Element],
    structure_records: dict[str, Any],
    scope: list[dict[str, int]] | None = None,
) -> list[tuple[int, str]]:
    """Printed numeric citations outside bibliography regions that no
    <pc-cite> span covers. With a non-empty ``scope`` (the task's inclusive
    one-based ``start``/``end`` line ranges) only lines inside it are reported;
    other shards own those lines."""
    skipped: set[int] = set()
    for region in structure_records.get("bibliographies", []):
        first, last = region_content(region)
        skipped.update(range(first, last + 1))
    covered: dict[int, list[tuple[int, int]]] = {}
    for element in elements:
        if element.name != "cite":
            continue
        for index, start, end in _visible_spans(after, element):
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


def _citation_record(
    citation: Element,
    occurrence_id: str,
    after: list[str],
    reference_ids: dict[str, str],
    sections: list[dict[str, Any]],
) -> dict[str, Any]:
    """Validate one `<pc-cite>` marker and build its occurrence record (reference ids, resolution
    status, visible spans, enclosing section)."""
    if citation.parent in {"bibliography", "bib"}:
        reject(
            "citation_inside_bibliography",
            "An in-text citation cannot appear inside a bibliography region.",
            units=(unit_id(citation.first),),
        )
    if not citation.text.strip():
        reject(
            "empty_citation_span",
            "An in-text citation must contain printed source text.",
            units=(unit_id(citation.first),),
        )

    attributes = citation.attributes
    handles = (
        [attributes["ref"]]
        if attributes.get("ref")
        else attributes.get("refs", "").split()
    )
    invalid = [handle for handle in handles if not HANDLE.fullmatch(handle)]
    if invalid:
        reject(
            "invalid_citation_reference",
            "Citation references must use canonical bib_* IDs.",
            units=(unit_id(citation.first),),
            received=" ".join(invalid),
        )
    resolved_ids = [
        reference_ids[handle] for handle in handles if handle in reference_ids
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
    spans = _visible_spans(after, citation)
    record: dict[str, Any] = {
        "occurrence_id": occurrence_id,
        "visible_text": citation.text,
        "source_units": list(unit_ids(citation.first, citation.last)),
        "start": spans[0][1],
        "end": spans[-1][2],
        "status": status,
        "handles": handles,
        "reference_ids": resolved_ids,
    }
    section = _section_at(sections, unit_id(citation.first))
    if section is not None:
        record["section_id"] = section["section_id"]
    return record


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
    """Accept the citations submission (only `<pc-cite>` markers allowed).

    Returns (addressed text, records with the occurrences and their contexts, metrics)."""
    # Partial candidates and the server fallback cannot judge coverage, so the
    # concern is downgraded to a recorded warning there. ``scope`` limits the
    # coverage check to this task's shard of the document.
    concerns = coverage_concerns(waived, require_coverage, "citation_dropped")
    _, after = apply_stage(
        addressed_bibliography,
        content,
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
    records = [
        _citation_record(
            citation,
            f"occ_{revision_id}_{ordinal}",
            after,
            reference_ids,
            structure_records["sections"],
        )
        for ordinal, citation in enumerate(citations, 1)
    ]

    for index, text in _dropped_citations(
        after, elements, structure_records, scope
    ):
        concerns.flag(
            "citation_dropped",
            f"The source prints the citation {text} on this line but it is "
            "not marked with <pc-cite>.",
            units=(unit_id(index),),
            received=text,
        )

    visible_lines = [strip_markers(line) for line in after]
    for record in records:
        record["context"] = cut_context(
            visible_lines, record, structure_records
        )

    result = {
        "document": document_header(
            revision_id,
            "citations",
            (
                "unresolved"
                if any(item["status"].startswith("unresolved") for item in records)
                else "complete"
            ),
        ),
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

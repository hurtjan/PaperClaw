from __future__ import annotations

from typing import Any

from .diagnostics import reject
from .markup import (
    TOKEN,
    added_markers,
    ensure_preserved,
    heading_role,
    parse_elements,
    strip_markers,
)
from .patch import addressed_units, apply_fragments, render_addressed

_ALLOWED = {"title", "author", "year", "heading", "bibliography"}


def _marker_name(marker: str) -> str:
    match = TOKEN.fullmatch(marker)
    if match is None:
        return ""
    return match.group("open") or match.group("close") or ""


def _derive_bibliography_region(lines: list[str]) -> list[str]:
    elements = parse_elements(lines)
    headings = [
        element
        for element in elements
        if element.name == "heading"
        and heading_role(element.text) in {"references", "bibliography"}
    ]
    if len(headings) != 1:
        return lines
    heading = headings[0]
    all_headings = [
        element for element in elements if element.name == "heading"
    ]
    following = [
        element.first for element in all_headings if element.first > heading.first
    ]
    last = min(following) - 1 if following else len(lines) - 1
    if last < heading.first:
        return lines
    result = list(lines)
    result[heading.first] = (
        '<pc-bibliography type="unknown">' + result[heading.first]
    )
    result[last] += "</pc-bibliography>"
    return result


def accept_structure(
    addressed: str,
    content: str,
    revision_id: str,
    *,
    derive_bibliography: bool = False,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    before = addressed_units(addressed)
    after = apply_fragments(content, before)
    ensure_preserved(before, after)
    for marker in added_markers(before, after):
        name = _marker_name(marker)
        if name not in _ALLOWED:
            reject(
                "marker_not_allowed_in_structure",
                "The structure stage may add only document metadata, headings, and bibliography boundaries.",
                received=marker,
            )

    elements = parse_elements(after)
    bibliographies = [
        element for element in elements if element.name == "bibliography"
    ]
    if not bibliographies and derive_bibliography:
        after = _derive_bibliography_region(after)
        elements = parse_elements(after)
        bibliographies = [
            element for element in elements if element.name == "bibliography"
        ]

    titles = [element for element in elements if element.name == "title"]
    authors = [element for element in elements if element.name == "author"]
    years = [element for element in elements if element.name == "year"]
    headings = [element for element in elements if element.name == "heading"]

    if len(titles) != 1:
        reject(
            "invalid_title_count",
            "Structure requires exactly one printed title marker.",
        )
    if len(years) > 1:
        reject(
            "invalid_year_count",
            "Structure permits at most one printed year marker.",
        )
    if years and (not years[0].text.isdigit() or len(years[0].text) != 4):
        reject(
            "invalid_year",
            "The marked year must be a four-digit printed year.",
            units=(f"L{years[0].first + 1}",),
        )
    if not bibliographies:
        reject(
            "missing_bibliography_boundary",
            "Mark the complete References or Bibliography region.",
        )

    sections: list[dict[str, Any]] = []
    ordered_headings = sorted(headings, key=lambda item: item.first)
    for ordinal, heading in enumerate(ordered_headings, 1):
        end = (
            ordered_headings[ordinal].first
            if ordinal < len(ordered_headings)
            else len(after)
        )
        sections.append(
            {
                "section_id": f"sec_{revision_id}_{ordinal}",
                "heading": heading.text,
                "role": heading_role(heading.text),
                "source_units": [
                    f"L{index + 1}" for index in range(heading.first, end)
                ],
            }
        )

    bibliography_records: list[dict[str, Any]] = []
    for ordinal, bibliography in enumerate(bibliographies, 1):
        if bibliography.parent is not None:
            reject(
                "nested_bibliography_region",
                "A bibliography region cannot be nested inside another marker.",
                units=(f"L{bibliography.first + 1}",),
            )
        contained_headings = [
            heading
            for heading in headings
            if bibliography.first <= heading.first <= bibliography.last
            and heading_role(heading.text) in {"references", "bibliography"}
        ]
        if not contained_headings:
            reject(
                "bibliography_boundary_without_heading",
                "A bibliography boundary must contain its References or Bibliography heading.",
                units=(
                    f"L{bibliography.first + 1}",
                    f"L{bibliography.last + 1}",
                ),
            )
        heading = contained_headings[0]
        first = (
            heading.last
            if strip_markers(
                after[heading.last][heading.close_end :]
            ).strip()
            else heading.last + 1
        )
        if first > bibliography.last:
            reject(
                "empty_bibliography_region",
                "A bibliography region must contain content after its heading.",
                units=(f"L{bibliography.first + 1}",),
            )
        bibliography_records.append(
            {
                "region_id": f"bibreg_{revision_id}_{ordinal}",
                "type": bibliography.attributes.get("type", "unknown"),
                "heading_unit": f"L{heading.first + 1}",
                "content_start": f"L{first + 1}",
                "content_end": f"L{bibliography.last + 1}",
                "source_units": [
                    f"L{index + 1}"
                    for index in range(first, bibliography.last + 1)
                ],
            }
        )

    records = {
        "document": {
            "revision_id": revision_id,
            "stage": "structure",
            "status": "complete",
        },
        "metadata": {
            "title": titles[0].text,
            "authors": [author.text for author in authors],
            "year": int(years[0].text) if years else None,
        },
        "sections": sections,
        "bibliographies": bibliography_records,
    }
    metrics = {
        "titles": 1,
        "authors": len(authors),
        "years": len(years),
        "headings": len(headings),
        "bibliographies": len(bibliography_records),
    }
    return render_addressed(after), records, metrics

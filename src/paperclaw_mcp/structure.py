from __future__ import annotations

import re
from typing import Any

from .diagnostics import Concerns, reject
from .markup import (
    ensure_preserved,
    heading_role,
    parse_elements,
    reject_disallowed_markers,
    strip_markers,
)
from .identifiers import own_identifiers, own_year
from .patch import addressed_units, apply_fragments, render_addressed

_FRONT_MATTER_LINES = 40
_ALLOWED = {"title", "author", "year", "heading", "bibliography"}


def _heading_levels(headings: list[Any]) -> list[int]:
    """Worker ``level`` attribute; else Markdown ``#`` count relative to the
    shallowest heading when counts vary; else numbering depth; else 1."""
    hashes = []
    for heading in headings:
        match = re.match(r"\s*(#+)", heading.text)
        hashes.append(len(match.group(1)) if match else 0)
    vary = len({count for count in hashes if count}) > 1
    floor = min((count for count in hashes if count), default=1)
    levels = []
    for heading, count in zip(headings, hashes):
        if "level" in heading.attributes:
            levels.append(int(heading.attributes["level"]))
        elif vary and count:
            levels.append(count - floor + 1)
        else:
            number = re.match(
                r"\s*#*\s*(\d+(?:\.\d+)*)[.)]?\s", heading.text
            )
            levels.append(number.group(1).count(".") + 1 if number else 1)
    return levels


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


def front_matter(lines: list[str], bibliographies: list[dict[str, Any]]) -> list[str]:
    """First ~40 lines, ending at the first reference list: a DOI printed inside
    a bibliography (including a self-citation) is never the paper's own."""
    front_end = min(
        [_FRONT_MATTER_LINES]
        + [int(region["start_unit"][1:]) - 1 for region in bibliographies]
    )
    return [strip_markers(line) for line in lines[:front_end]]


def own_identifiers_for(structure: dict[str, Any], normalized_text: str | None) -> tuple[dict[str, str], str]:
    """The revision's own identifiers and where they came from.

    ``structure.metadata.identifiers`` when the artifact carries that key
    (provenance ``structure``); otherwise the same front-matter parse over
    ``normalized.txt`` (``server_parsed_fallback``), so artifacts written before
    the field existed still resolve. Artifacts are never rewritten.
    """
    metadata = structure.get("metadata") or {}
    if "identifiers" in metadata:
        return dict(metadata["identifiers"] or {}), "structure"
    if not normalized_text:
        return {}, "server_parsed_fallback"
    front = front_matter(addressed_units(normalized_text), structure.get("bibliographies") or [])
    return own_identifiers(front), "server_parsed_fallback"


def accept_structure(
    addressed: str,
    content: str,
    revision_id: str,
    *,
    derive_bibliography: bool = False,
    waived: frozenset[str] = frozenset(),
    allow_empty: bool = False,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    concerns = Concerns(waived)
    before = addressed_units(addressed)
    after = apply_fragments(
        content, before, allow_empty=allow_empty, allow_whitespace_variance=True
    )
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before,
        after,
        allowed=_ALLOWED,
        code="marker_not_allowed_in_structure",
        message="The structure stage may add only document metadata, headings, and bibliography boundaries.",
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
        concerns.flag(
            "invalid_title_count",
            "Structure expects exactly one printed title marker.",
        )
    year: int | None = None
    if len(years) > 1:
        concerns.flag(
            "invalid_year_count",
            "Structure permits at most one printed year marker.",
        )
    elif years and (not years[0].text.isdigit() or len(years[0].text) != 4):
        concerns.flag(
            "invalid_year",
            "The marked year must be a four-digit printed year.",
            units=(f"L{years[0].first + 1}",),
        )
    elif years:
        year = int(years[0].text)
    if not bibliographies:
        concerns.flag(
            "missing_bibliography_boundary",
            "No reference list region is marked. Mark every printed reference "
            "list, whatever its heading says; confirm only if the paper has none.",
        )

    # The worker decides what a reference list is; its heading wording is not
    # checked. The server only enforces region shape; a region without a
    # printed heading opens at its first entry.
    bibliography_lines: set[int] = set()
    bibliography_records: list[dict[str, Any]] = []
    for ordinal, bibliography in enumerate(bibliographies, 1):
        if bibliography.parent is not None:
            reject(
                "nested_bibliography_region",
                "A bibliography region cannot be nested inside another marker.",
                units=(f"L{bibliography.first + 1}",),
            )
        bibliography_lines.update(
            range(bibliography.first, bibliography.last + 1)
        )
        leading = [
            heading
            for heading in headings
            if heading.first == bibliography.first
            and bibliography.first <= heading.last <= bibliography.last
        ]
        heading = leading[0] if leading else None
        if heading is None:
            first = bibliography.first
        else:
            first = (
                heading.last
                if strip_markers(
                    after[heading.last][heading.close_end :]
                ).strip()
                else heading.last + 1
            )
        if first > bibliography.last:
            concerns.flag(
                "empty_bibliography_region",
                "A bibliography region must contain content after its heading.",
                units=(f"L{bibliography.first + 1}",),
            )
            continue
        bibliography_records.append(
            {
                "region_id": f"bibreg_{revision_id}_{ordinal}",
                "type": bibliography.attributes.get("type", "unknown"),
                "heading": heading.text if heading is not None else None,
                "heading_unit": (
                    f"L{heading.first + 1}" if heading is not None else None
                ),
                "start_unit": f"L{bibliography.first + 1}",
                "content_start": f"L{first + 1}",
                "content_end": f"L{bibliography.last + 1}",
                "source_units": [
                    f"L{index + 1}"
                    for index in range(first, bibliography.last + 1)
                ],
            }
        )

    sections: list[dict[str, Any]] = []
    ordered_headings = sorted(headings, key=lambda item: item.first)
    levels = _heading_levels(ordered_headings)
    if ordered_headings and ordered_headings[0].first > 0:
        # Lines before the first heading: one front_matter section, ordinal 0
        # (headings keep ordinals 1..n), listed first.
        sections.append(
            {
                "section_id": f"sec_{revision_id}_0",
                "heading": "",
                "role": "front_matter",
                "level": 1,
                "parent": None,
                "source_units": [
                    f"L{index + 1}"
                    for index in range(ordered_headings[0].first)
                    if index not in bibliography_lines
                ],
            }
        )
    stack: list[tuple[int, str]] = []
    for ordinal, heading in enumerate(ordered_headings, 1):
        end = (
            ordered_headings[ordinal].first
            if ordinal < len(ordered_headings)
            else len(after)
        )
        inside = heading.first in bibliography_lines
        level = levels[ordinal - 1]
        while stack and stack[-1][0] >= level:
            stack.pop()
        parent = stack[-1][1] if stack else None
        section_id = f"sec_{revision_id}_{ordinal}"
        stack.append((level, section_id))
        sections.append(
            {
                "section_id": section_id,
                "heading": heading.text,
                "role": "bibliography" if inside else heading_role(heading.text),
                "level": level,
                "parent": parent,
                "source_units": [
                    f"L{index + 1}"
                    for index in range(heading.first, end)
                    if inside or index not in bibliography_lines
                ],
            }
        )

    front = front_matter(after, bibliography_records)
    field_sources: dict[str, str] = {}
    if year is None and not years:
        year = own_year(front)
        if year is not None:
            field_sources["year"] = "server_parsed"
    identifiers = own_identifiers(front)
    if identifiers:
        field_sources["identifiers"] = "server_parsed"

    records = {
        "document": {
            "revision_id": revision_id,
            "stage": "structure",
            "status": "complete",
        },
        "metadata": {
            "title": titles[0].text if titles else None,
            "authors": [author.text for author in authors],
            "year": year,
            "identifiers": identifiers,
            "field_sources": field_sources,
        },
        "sections": sections,
        "bibliographies": bibliography_records,
        "warnings": concerns.settle(),
    }
    metrics = {
        "titles": len(titles),
        "authors": len(authors),
        "years": len(years),
        "headings": len(headings),
        "bibliographies": len(bibliography_records),
    }
    return render_addressed(after), records, metrics

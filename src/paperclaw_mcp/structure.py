"""Structure stage: document metadata, headings and bibliography regions.

`accept_structure` takes the addressed source text and the worker's markers (only title,
author, year, heading and bibliography may be added) and returns
`(addressed text, records, metrics)`.  The records hold `metadata` (one printed title, authors,
year, own identifiers with their field sources), `sections` (one per heading, plus a
`front_matter` section for lines before the first; ids `sec_<revision>_<n>`, level, parent and
role from `heading_role`) and `bibliographies` (regions `bibreg_<revision>_<n>` with heading
and content bounds).  With `derive_bibliography` the server marks the single references
heading's region itself when the worker marked none.  Own identifiers and year are parsed by
the server from the first ~40 lines, stopping at the first reference list
(`identifier_window`, `own_identifiers_for`).  `region_content` and `reference_start` are the
region helpers other stages use.  Content problems are confirmable concerns; nothing here
touches a database.
"""
from __future__ import annotations

import re
from typing import Any

from .diagnostics import Concerns, reject
from .markup import Element, heading_role, parse_elements, strip_markers
from .identifiers import own_identifiers, own_year
from .patch import addressed_units, render_addressed
from .stage import apply_stage, document_header
from .units import unit_id, unit_ids, unit_index

_FRONT_MATTER_LINES = 40
_ALLOWED = {"title", "author", "year", "heading", "bibliography"}
_REFERENCE_ROLES = {"references", "bibliography"}


def region_content(region: dict[str, Any]) -> tuple[int, int]:
    """Zero-based inclusive line bounds of a bibliography region's content."""
    return unit_index(region["content_start"]), unit_index(region["content_end"])


def reference_start(
    structure_records: dict[str, Any], *, with_sections: bool = False
) -> int | None:
    """Zero-based line where the first reference list starts, or None.

    Bibliography regions always count; ``with_sections`` also counts sections
    whose role says they are a reference list.
    """
    starts = [
        unit_index(region["start_unit"])
        for region in structure_records.get("bibliographies") or []
    ]
    if with_sections:
        starts += [
            unit_index(section["source_units"][0])
            for section in structure_records.get("sections") or []
            if section.get("role") in _REFERENCE_ROLES and section.get("source_units")
        ]
    return min(starts, default=None)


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


def identifier_window(lines: list[str], bibliographies: list[dict[str, Any]]) -> list[str]:
    """First ~40 lines, ending at the first reference list: a DOI printed inside
    a bibliography (including a self-citation) is never the paper's own."""
    start = reference_start({"bibliographies": bibliographies})
    front_end = _FRONT_MATTER_LINES if start is None else min(_FRONT_MATTER_LINES, start)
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
    front = identifier_window(addressed_units(normalized_text), structure.get("bibliographies") or [])
    return own_identifiers(front), "server_parsed_fallback"


def _printed_year(years: list[Element], concerns: Concerns) -> int | None:
    if len(years) > 1:
        concerns.flag(
            "invalid_year_count",
            "Structure permits at most one printed year marker.",
        )
    elif years and (not years[0].text.isdigit() or len(years[0].text) != 4):
        concerns.flag(
            "invalid_year",
            "The marked year must be a four-digit printed year.",
            units=(unit_id(years[0].first),),
        )
    elif years:
        return int(years[0].text)
    return None


def _bibliography_records(
    bibliographies: list[Element],
    headings: list[Element],
    after: list[str],
    revision_id: str,
    concerns: Concerns,
) -> tuple[list[dict[str, Any]], set[int]]:
    """Region records plus every line a region covers.

    The worker decides what a reference list is; its heading wording is not
    checked. The server only enforces region shape; a region without a
    printed heading opens at its first entry.
    """
    lines: set[int] = set()
    records: list[dict[str, Any]] = []
    for ordinal, bibliography in enumerate(bibliographies, 1):
        if bibliography.parent is not None:
            reject(
                "nested_bibliography_region",
                "A bibliography region cannot be nested inside another marker.",
                units=(unit_id(bibliography.first),),
            )
        lines.update(range(bibliography.first, bibliography.last + 1))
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
                if strip_markers(after[heading.last][heading.close_end :]).strip()
                else heading.last + 1
            )
        if first > bibliography.last:
            concerns.flag(
                "empty_bibliography_region",
                "A bibliography region must contain content after its heading.",
                units=(unit_id(bibliography.first),),
            )
            continue
        records.append(
            {
                "region_id": f"bibreg_{revision_id}_{ordinal}",
                "type": bibliography.attributes.get("type", "unknown"),
                "heading": heading.text if heading is not None else None,
                "heading_unit": (
                    unit_id(heading.first) if heading is not None else None
                ),
                "start_unit": unit_id(bibliography.first),
                "content_start": unit_id(first),
                "content_end": unit_id(bibliography.last),
                "source_units": list(unit_ids(first, bibliography.last)),
            }
        )
    return records, lines


def _section_records(
    headings: list[Element],
    line_count: int,
    revision_id: str,
    bibliography_lines: set[int],
) -> list[dict[str, Any]]:
    """Section records from the heading markers: an ordinal-0 front_matter section for lines before
    the first heading, then one per heading with role, level, parent and source units. Lines in
    bibliography regions belong only to bibliography-role sections."""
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
                    unit_id(index)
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
            else line_count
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
                    unit_id(index)
                    for index in range(heading.first, end)
                    if inside or index not in bibliography_lines
                ],
            }
        )
    return sections


def accept_structure(
    addressed: str,
    content: str,
    revision_id: str,
    *,
    derive_bibliography: bool = False,
    waived: frozenset[str] = frozenset(),
    allow_empty: bool = False,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    """Accept the structure submission (title, author, year, heading and bibliography markers).

    Returns (addressed text, records with metadata, sections, bibliography regions and warnings,
    metrics). `derive_bibliography` lets the server mark a missing reference region itself."""
    concerns = Concerns(waived)
    _, after = apply_stage(
        addressed,
        content,
        allowed=_ALLOWED,
        code="marker_not_allowed_in_structure",
        message="The structure stage may add only document metadata, headings, and bibliography boundaries.",
        allow_empty=allow_empty,
    )

    elements = parse_elements(after)
    bibliographies = [e for e in elements if e.name == "bibliography"]
    if not bibliographies and derive_bibliography:
        after = _derive_bibliography_region(after)
        elements = parse_elements(after)
        bibliographies = [e for e in elements if e.name == "bibliography"]

    titles = [e for e in elements if e.name == "title"]
    authors = [e for e in elements if e.name == "author"]
    years = [e for e in elements if e.name == "year"]
    headings = [e for e in elements if e.name == "heading"]

    if len(titles) != 1:
        concerns.flag(
            "invalid_title_count",
            "Structure expects exactly one printed title marker.",
        )
    year = _printed_year(years, concerns)
    if not bibliographies:
        concerns.flag(
            "missing_bibliography_boundary",
            "No reference list region is marked. Mark every printed reference "
            "list, whatever its heading says; confirm only if the paper has none.",
        )

    bibliography_records, bibliography_lines = _bibliography_records(
        bibliographies, headings, after, revision_id, concerns
    )
    sections = _section_records(headings, len(after), revision_id, bibliography_lines)

    front = identifier_window(after, bibliography_records)
    field_sources: dict[str, str] = {}
    if year is None and not years:
        year = own_year(front)
        if year is not None:
            field_sources["year"] = "server_parsed"
    identifiers = own_identifiers(front)
    if identifiers:
        field_sources["identifiers"] = "server_parsed"

    records = {
        "document": document_header(revision_id, "structure"),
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

from __future__ import annotations

import re
import unicodedata
from typing import Any

from .diagnostics import Concerns, reject
from .markup import (
    TOKEN,
    Element,
    ensure_preserved,
    marker_attributes,
    parse_elements,
    reject_disallowed_markers,
    strip_markers,
)
from .identifiers import merge_fields
from .patch import addressed_units, apply_fragments, render_addressed

_FIELD_NAMES = {
    "label": "printed_label",
    "author": "authors",
    "year": "year",
    "title": "title",
    "venue": "venue",
    "volume": "volume",
    "issue": "issue",
    "pages": "pages",
    "doi": "doi",
    "arxiv": "arxiv",
}
_EMPTY_ENRICHMENT_MIN_ENTRIES = 5
_HANDLE = re.compile(r"bib_[a-z0-9][a-z0-9_:-]*")
_NUMERIC_LABEL = re.compile(
    r"^\s*(?:[-*]\s*)?(?:\[(?P<bracket>\d+)\]|(?P<plain>\d+)[.)])"
)
_ALPHANUMERIC_LABEL = re.compile(
    r"^\s*(?:[-*]\s*)?\[(?P<label>[A-Za-z][A-Za-z0-9_-]*)\]"
)
_YEAR = re.compile(r"\b(?:18|19|20|21)\d{2}[a-z]?\b", re.IGNORECASE)


def _numeric_label(printed: str) -> re.Match[str] | None:
    match = _NUMERIC_LABEL.search(printed)
    if match is None:
        return None
    plain = match.group("plain")
    if plain is not None and 1800 <= int(plain) <= 2199:
        return None
    return match


def _slug(value: str, *, words: int = 4) -> str:
    ascii_text = (
        unicodedata.normalize("NFKD", value)
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )
    pieces = re.findall(r"[a-z0-9]+", ascii_text)[:words]
    return "_".join(pieces)


def _leading_author(printed: str) -> str:
    value = re.sub(r"^\s*[-*]\s*", "", printed)
    match = re.match(r"(?P<author>[A-Z][A-Za-z'’_-]*(?:\s+[A-Z]\.?)*)", value)
    return _slug(match.group("author"), words=3) if match is not None else ""


def _observed_type(entries: list[Element]) -> str:
    printed = [entry.text for entry in entries]
    if printed and all(_numeric_label(item) for item in printed):
        return "numeric"
    if printed and all(_ALPHANUMERIC_LABEL.search(item) for item in printed):
        return "alphanumeric"
    if printed and all(_YEAR.search(item) and _leading_author(item) for item in printed):
        return "author_year"
    if printed and all(_leading_author(item) for item in printed):
        return "author"
    return "unknown"


def _validate_entry_shapes(
    entries: list[Element],
    bibliography_type: str,
    concerns: Concerns,
) -> None:
    invalid: list[Element] = []
    for entry in entries:
        if bibliography_type == "numeric" and not _numeric_label(entry.text):
            invalid.append(entry)
        elif (
            bibliography_type == "alphanumeric"
            and not _ALPHANUMERIC_LABEL.search(entry.text)
        ):
            invalid.append(entry)
        elif bibliography_type == "author_year" and not (
            _leading_author(entry.text) and _YEAR.search(entry.text)
        ):
            invalid.append(entry)
        elif bibliography_type == "author" and not _leading_author(entry.text):
            invalid.append(entry)
    if invalid:
        concerns.flag(
            "incomplete_bibliography_entry",
            f"Declared bibliography type is {bibliography_type}: "
            + {
                "numeric": "each entry must begin with its printed number or bracketed label",
                "alphanumeric": "each entry must contain its printed alphanumeric label",
                "author_year": "each entry must start with an author and contain a printed year",
                "author": "each entry must start with an author name",
            }.get(bibliography_type, "each entry must be complete")
            + "; these entries do not.",
            units=tuple(f"L{entry.first + 1}" for entry in invalid),
        )

    entries_by_unit: dict[int, list[Element]] = {}
    for entry in entries:
        if entry.first == entry.last:
            entries_by_unit.setdefault(entry.first, []).append(entry)
    ambiguous = [
        f"L{unit + 1}"
        for unit, same_line in entries_by_unit.items()
        if len(same_line) > 1
        and bibliography_type in {"title", "unknown"}
    ]
    if ambiguous:
        concerns.flag(
            "ambiguous_same_line_bibliography_entries",
            "Title or unknown-style entries must use separate source units.",
            units=tuple(ambiguous),
        )


def _candidate_handle(
    entry: Element,
    bibliography_type: str,
    ordinal: int,
) -> str:
    printed = entry.text
    if bibliography_type == "numeric":
        label = _numeric_label(printed)
        if label is not None:
            return f"bib_{label.group('bracket') or label.group('plain')}"
    if bibliography_type == "alphanumeric":
        label = _ALPHANUMERIC_LABEL.search(printed)
        if label is not None:
            return f"bib_{_slug(label.group('label'))}"

    author = _leading_author(printed)
    year = _YEAR.search(printed)
    if bibliography_type == "author_year" and author and year:
        return f"bib_{author}_{year.group(0).lower()}"
    if bibliography_type == "author" and author:
        return f"bib_{author}"
    if bibliography_type == "title":
        title = _slug(re.sub(r"^\s*[-*]\s*", "", printed))
        if title:
            return f"bib_{title}"

    proposed = entry.attributes.get("id", "")
    if _HANDLE.fullmatch(proposed):
        return proposed
    return f"bib_{ordinal}"


def _canonical_handles(
    entries: list[Element],
    bibliography_types: list[str],
) -> list[str]:
    counts: dict[str, int] = {}
    handles: list[str] = []
    for ordinal, (entry, bibliography_type) in enumerate(
        zip(entries, bibliography_types, strict=True),
        1,
    ):
        candidate = _candidate_handle(entry, bibliography_type, ordinal)
        count = counts.get(candidate, 0) + 1
        counts[candidate] = count
        handles.append(candidate if count == 1 else f"{candidate}_{count}")
    return handles


def _replace_entry_handles(
    lines: list[str],
    entries: list[Element],
    handles: list[str],
) -> list[str]:
    replacements: dict[int, list[tuple[int, int, str]]] = {}
    for entry, handle in zip(entries, handles, strict=True):
        replacements.setdefault(entry.first, []).append(
            (
                entry.open_start,
                entry.open_end,
                f'<pc-bib id="{handle}">',
            )
        )
    result = list(lines)
    for index, items in replacements.items():
        for start, end, marker in sorted(items, reverse=True):
            result[index] = result[index][:start] + marker + result[index][end:]
    return result


def _region_for(
    structure_records: dict[str, Any],
    entry: Element,
) -> dict[str, Any] | None:
    unit = entry.first + 1
    for region in structure_records["bibliographies"]:
        first = int(region["content_start"][1:])
        last = int(region["content_end"][1:])
        if first <= unit <= last and entry.last + 1 <= last:
            return region
    return None




def _unmarked_units(
    lines: list[str],
    structure_records: dict[str, Any],
    elements: list[Element],
) -> tuple[str, ...]:
    removable = [
        element for element in elements if element.name in {"heading", "bib"}
    ]
    spans: dict[int, list[tuple[int, int]]] = {}
    for element in removable:
        for index in range(element.first, element.last + 1):
            start = element.open_start if index == element.first else 0
            end = element.close_end if index == element.last else len(lines[index])
            spans.setdefault(index, []).append((start, end))

    residual = list(lines)
    for index, ranges in spans.items():
        for start, end in sorted(ranges, reverse=True):
            residual[index] = residual[index][:start] + residual[index][end:]

    missing: list[str] = []
    for region in structure_records["bibliographies"]:
        first = int(region["content_start"][1:]) - 1
        last = int(region["content_end"][1:]) - 1
        for index in range(first, last + 1):
            if strip_markers(residual[index]).strip():
                missing.append(f"L{index + 1}")
    return tuple(missing)


def _without_region_wrappers(content: str) -> str:
    """Drop echoed <pc-bibliography> / </pc-bibliography> tags from a submission;
    the region markers already live in the source."""

    def replace(match: re.Match[str]) -> str:
        name = match.group("open") or match.group("close")
        return "" if name == "bibliography" else match.group(0)

    return TOKEN.sub(replace, content)


def accept_bibliography_index(
    addressed_structure: str,
    structure_records: dict[str, Any],
    content: str,
    revision_id: str,
    *,
    require_coverage: bool = True,
    waived: frozenset[str] = frozenset(),
) -> tuple[str, dict[str, Any], dict[str, int]]:
    concerns = Concerns(
        waived if require_coverage else waived | {"unmarked_bibliography_text"}
    )
    before = addressed_units(addressed_structure)
    after = apply_fragments(
        _without_region_wrappers(content),
        before,
        allow_empty=True,
        allow_whitespace_variance=True,
    )
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before,
        after,
        allowed={"bib"},
        code="marker_not_allowed_in_bibliography_index",
        message="Bibliography indexing may add only <pc-bib> entry markers.",
    )

    elements = parse_elements(after)
    entries = [element for element in elements if element.name == "bib"]
    for entry in entries:
        if entry.parent != "bibliography":
            reject(
                "bibliography_entry_outside_region",
                "A bibliography entry must be inside a marked bibliography region.",
                units=(f"L{entry.first + 1}",),
            )
        if _region_for(structure_records, entry) is None:
            reject(
                "bibliography_entry_outside_scope",
                "A bibliography entry crosses its marked bibliography range.",
                units=(
                    f"L{entry.first + 1}",
                    f"L{entry.last + 1}",
                ),
            )

    missing = _unmarked_units(after, structure_records, elements)
    if missing:
        concerns.flag(
            "unmarked_bibliography_text",
            "Nonblank bibliography text remains outside a bibliography entry.",
            units=missing,
        )

    # Each region is typed on its own, so a paper may combine, say, numeric
    # chapter notes with an author-year reference list.
    region_types: dict[str, str] = {}
    for region in structure_records["bibliographies"]:
        region_entries = [
            entry
            for entry in entries
            if _region_for(structure_records, entry) is region
        ]
        region_declared = region.get("type", "unknown")
        region_observed = _observed_type(region_entries)
        region_resolved = (
            region_observed if region_declared == "unknown" else region_declared
        )
        if region_declared not in {"unknown", "mixed"} and region_observed not in {
            "unknown",
            region_declared,
        }:
            region_resolved = "mixed"
        _validate_entry_shapes(region_entries, region_resolved, concerns)
        region_types[region["region_id"]] = region_resolved

    declared_types = {
        region.get("type", "unknown")
        for region in structure_records["bibliographies"]
    }
    declared = declared_types.pop() if len(declared_types) == 1 else "mixed"
    observed = _observed_type(entries)
    resolved_types = set(region_types.values())
    resolved = resolved_types.pop() if len(resolved_types) == 1 else "mixed"

    ordered = sorted(entries, key=lambda item: (item.first, item.open_start))
    handles = _canonical_handles(
        ordered,
        [
            region_types.get(
                (_region_for(structure_records, entry) or {}).get("region_id", ""),
                resolved,
            )
            for entry in ordered
        ],
    )
    canonical = _replace_entry_handles(after, ordered, handles)
    canonical_entries = [
        element
        for element in parse_elements(canonical)
        if element.name == "bib"
    ]
    references = [
        {
            "reference_id": f"ref_{revision_id}_{ordinal}",
            "handle": handle,
            "printed_text": entry.text,
            "source_units": [
                f"L{index + 1}"
                for index in range(entry.first, entry.last + 1)
            ],
            "region_id": (_region_for(structure_records, entry) or {}).get(
                "region_id"
            ),
            "fields": {},
            "status": "indexed",
        }
        for ordinal, (entry, handle) in enumerate(
            zip(canonical_entries, handles, strict=True),
            1,
        )
    ]
    records = {
        "document": {
            "revision_id": revision_id,
            "stage": "bibliography_index",
            "status": "complete" if not missing else "complete_with_warnings",
        },
        "bibliography_type": {
            "declared": declared,
            "observed": observed,
            "resolved": resolved,
            "regions": region_types,
        },
        "references": references,
        "warnings": concerns.settle(),
    }
    return (
        render_addressed(canonical),
        records,
        {
            "bibliography_entries": len(references),
            "unmarked_bibliography_units": len(missing),
        },
    )


def _without_submitted_entry_wrappers(
    content: str,
    known_handles: set[str],
) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group("open") or match.group("close")
        if name != "bib":
            return match.group(0)
        if match.group("open") == "bib":
            handle = marker_attributes(match).get("id", "")
            if handle not in known_handles:
                reject(
                    "unknown_bibliography_id",
                    "Enrichment cannot add or rename bibliography IDs.",
                    received=handle,
                )
        return ""

    return TOKEN.sub(replace, _without_region_wrappers(content))


def accept_bibliography_enrichment(
    addressed_indexed: str,
    indexed_records: dict[str, Any],
    content: str,
    revision_id: str,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    before = addressed_units(addressed_indexed)
    known_handles = {
        reference["handle"] for reference in indexed_records["references"]
    }
    enrichment = _without_submitted_entry_wrappers(content, known_handles)
    after = apply_fragments(
        enrichment,
        before,
        allow_empty=True,
        allow_whitespace_variance=True,
    )
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before,
        after,
        allowed=set(_FIELD_NAMES),
        code="marker_not_allowed_in_bibliography_enrichment",
        message="Bibliography enrichment may add only optional metadata field markers.",
    )

    existing_fields = {
        (element.name, element.text, element.first, element.last)
        for element in parse_elements(before)
        if element.name in _FIELD_NAMES
    }
    elements = parse_elements(after)
    entries = [element for element in elements if element.name == "bib"]
    fields = [
        element
        for element in elements
        if element.name in _FIELD_NAMES
        and (
            element.name,
            element.text,
            element.first,
            element.last,
        )
        not in existing_fields
    ]
    for field in fields:
        if field.parent != "bib":
            reject(
                "field_outside_bibliography",
                "Bibliography metadata fields must be directly inside <pc-bib>.",
                units=(f"L{field.first + 1}",),
            )

    prior = {
        reference["handle"]: reference
        for reference in indexed_records["references"]
    }
    references: list[dict[str, Any]] = []
    worker_field_count = 0
    for entry in entries:
        handle = entry.attributes.get("id", "")
        if handle not in prior:
            reject(
                "unknown_bibliography_id",
                "Enrichment cannot add or rename bibliography IDs.",
                units=(f"L{entry.first + 1}",),
            )
        entry_fields: dict[str, list[str]] = {
            field_name: [] for field_name in _FIELD_NAMES.values()
        }
        for field in fields:
            if (
                entry.first <= field.first
                and field.last <= entry.last
                and field.parent == "bib"
            ):
                entry_fields[_FIELD_NAMES[field.name]].append(field.text)
        normalized_fields: dict[str, Any] = {}
        for name, values in entry_fields.items():
            if not values:
                continue
            if name == "authors":
                normalized_fields[name] = values
            else:
                value = " ".join(values)
                normalized_fields[name] = (
                    int(value)
                    if name == "year"
                    and value.isdigit()
                    and len(value) == 4
                    else value
                )
        merged, field_sources = merge_fields(normalized_fields, entry.text)
        references.append(
            {
                **prior[handle],
                "printed_text": entry.text,
                "fields": merged,
                "field_sources": field_sources,
                "status": "enriched" if normalized_fields else "indexed",
            }
        )
        worker_field_count += bool(normalized_fields)

    warnings = list(indexed_records.get("warnings") or [])
    if len(references) >= _EMPTY_ENRICHMENT_MIN_ENTRIES and not worker_field_count:
        warnings.append(
            {
                "code": "bibliography_enrichment_empty",
                "message": "The worker marked no metadata fields; fields come from the server parser only.",
                "entries": len(references),
            }
        )
    records = {
        **indexed_records,
        "document": {
            "revision_id": revision_id,
            "stage": "bibliography",
            "status": "complete",
        },
        "references": references,
        "warnings": warnings,
    }
    return (
        render_addressed(after),
        records,
        {
            "bibliography_entries": len(references),
            "enriched_entries": worker_field_count,
        },
    )

"""Bibliography stages: indexing the reference entries, then enriching their fields.

`accept_bibliography_index` takes the structure-stage text and the worker's `<pc-bib>` entry
markers (echoed `<pc-bibliography>` wrappers are dropped), checks that every entry lies inside
one marked region, and returns `(addressed text, records, metrics)`.  The server, not the
worker, assigns canonical handles `bib_*` (printed number, label, author_year, author or title
slug, else the ordinal; repeats get a `_2`, `_3` suffix) and a `reference_id` per entry, and
types each region (numeric, alphanumeric, author_year, author, title, mixed, unknown) from the
declared and observed entry shapes.  `accept_bibliography_enrichment` lets the worker add only
metadata field markers (label, author, year, title, venue, volume, issue, pages, doi, arxiv)
inside existing entries; it cannot add or rename handles, and server-parsed fields are merged
in.  Content problems come back as confirmable concerns (see diagnostics.py); hard errors raise
`ProposalValidationError`.  Nothing here touches a database.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Any

from .diagnostics import Concerns, reject
from .markup import TOKEN, Element, marker_attributes, parse_elements, strip_markers
from .identifiers import is_plain_year, merge_fields
from .patch import render_addressed
from .stage import apply_stage, coverage_concerns, document_header
from .structure import region_content
from .units import unit_id, unit_ids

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
HANDLE = re.compile(r"bib_[a-z0-9][a-z0-9_:-]*")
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
    if plain is not None and is_plain_year(plain):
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
    """Flag entries whose start does not fit the declared bibliography type (label, author, year)."""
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
            units=tuple(unit_id(entry.first) for entry in invalid),
        )

    entries_by_unit: dict[int, list[Element]] = {}
    for entry in entries:
        if entry.first == entry.last:
            entries_by_unit.setdefault(entry.first, []).append(entry)
    ambiguous = [
        unit_id(unit)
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
    if HANDLE.fullmatch(proposed):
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
    for region in structure_records["bibliographies"]:
        first, last = region_content(region)
        if first <= entry.first <= last and entry.last <= last:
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
        first, last = region_content(region)
        for index in range(first, last + 1):
            if strip_markers(residual[index]).strip():
                missing.append(unit_id(index))
    return tuple(missing)


def _without_region_wrappers(content: str) -> str:
    """Drop echoed <pc-bibliography> / </pc-bibliography> tags from a submission;
    the region markers already live in the source."""

    def replace(match: re.Match[str]) -> str:
        name = match.group("open") or match.group("close")
        return "" if name == "bibliography" else match.group(0)

    return TOKEN.sub(replace, content)


def _single_or_mixed(values: set[str]) -> str:
    return next(iter(values)) if len(values) == 1 else "mixed"


def _resolved_region_type(declared: str, observed: str) -> str:
    if declared == "unknown":
        return observed
    if declared != "mixed" and observed not in {"unknown", declared}:
        return "mixed"
    return declared


def _check_entry_regions(
    entries: list[Element], structure_records: dict[str, Any]
) -> dict[int, dict[str, Any]]:
    """The region of each entry, keyed by ``id(entry)``; rejects strays."""
    region_of: dict[int, dict[str, Any]] = {}
    for entry in entries:
        if entry.parent != "bibliography":
            reject(
                "bibliography_entry_outside_region",
                "A bibliography entry must be inside a marked bibliography region.",
                units=(unit_id(entry.first),),
            )
        region = _region_for(structure_records, entry)
        if region is None:
            reject(
                "bibliography_entry_outside_scope",
                "A bibliography entry crosses its marked bibliography range.",
                units=(unit_id(entry.first), unit_id(entry.last)),
            )
        region_of[id(entry)] = region
    return region_of


def _region_types(
    entries: list[Element],
    region_of: dict[int, dict[str, Any]],
    structure_records: dict[str, Any],
    concerns: Concerns,
) -> dict[str, str]:
    """Resolved type per region id; each region is typed on its own, so a paper
    may combine, say, numeric chapter notes with an author-year reference list."""
    types: dict[str, str] = {}
    for region in structure_records["bibliographies"]:
        region_entries = [
            entry for entry in entries if region_of[id(entry)] is region
        ]
        resolved = _resolved_region_type(
            region.get("type", "unknown"), _observed_type(region_entries)
        )
        _validate_entry_shapes(region_entries, resolved, concerns)
        types[region["region_id"]] = resolved
    return types


def accept_bibliography_index(
    addressed_structure: str,
    structure_records: dict[str, Any],
    content: str,
    revision_id: str,
    *,
    require_coverage: bool = True,
    waived: frozenset[str] = frozenset(),
) -> tuple[str, dict[str, Any], dict[str, int]]:
    """Accept the bibliography-index submission (only `<pc-bib>` entry markers allowed).

    Returns (addressed text, records with the indexed references and warnings, metrics)."""
    concerns = coverage_concerns(waived, require_coverage, "unmarked_bibliography_text")
    _, after = apply_stage(
        addressed_structure,
        _without_region_wrappers(content),
        allowed={"bib"},
        code="marker_not_allowed_in_bibliography_index",
        message="Bibliography indexing may add only <pc-bib> entry markers.",
    )

    elements = parse_elements(after)
    entries = [element for element in elements if element.name == "bib"]
    region_of = _check_entry_regions(entries, structure_records)

    missing = _unmarked_units(after, structure_records, elements)
    if missing:
        concerns.flag(
            "unmarked_bibliography_text",
            "Nonblank bibliography text remains outside a bibliography entry.",
            units=missing,
        )

    region_types = _region_types(entries, region_of, structure_records, concerns)
    declared = _single_or_mixed(
        {region.get("type", "unknown") for region in structure_records["bibliographies"]}
    )
    observed = _observed_type(entries)
    resolved = _single_or_mixed(set(region_types.values()))

    ordered = sorted(entries, key=lambda item: (item.first, item.open_start))
    handles = _canonical_handles(
        ordered,
        [
            region_types.get(region_of[id(entry)]["region_id"], resolved)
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
            "source_units": list(unit_ids(entry.first, entry.last)),
            "region_id": region_of[id(source)]["region_id"],
            "fields": {},
            "status": "indexed",
        }
        for ordinal, (source, entry, handle) in enumerate(
            zip(ordered, canonical_entries, handles, strict=True),
            1,
        )
    ]
    records = {
        "document": document_header(
            revision_id,
            "bibliography_index",
            "complete" if not missing else "complete_with_warnings",
        ),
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
    """Accept the bibliography-enrichment submission (only metadata field markers allowed) and
    merge the marked fields into the indexed references.

    Returns (addressed text, records, metrics)."""
    known_handles = {
        reference["handle"] for reference in indexed_records["references"]
    }
    enrichment = _without_submitted_entry_wrappers(content, known_handles)
    before, after = apply_stage(
        addressed_indexed,
        enrichment,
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
                units=(unit_id(field.first),),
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
                units=(unit_id(entry.first),),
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
        "document": document_header(revision_id, "bibliography"),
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

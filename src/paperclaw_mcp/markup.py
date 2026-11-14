"""PaperClaw inline marker syntax: parsing, validation and preservation checks.

Markers are XML-like tags `<pc-NAME attr="v">...</pc-NAME>` placed in addressed source lines.
NAME is one of `ELEMENT_NAMES` (title, author, year, heading, bibliography, bib, label, venue,
volume, issue, pages, doi, arxiv, cite, affil, orcid, email).  Attributes are double-quoted and
only these are permitted: author affils; affil key; bibliography type (`BIBLIOGRAPHY_TYPES`);
bib id; cite ref | refs | resolution (ambiguous, missing_reference, unresolved; never together
with ref/refs); heading level 1-6.  Elements may span lines and nest; `parse_elements` returns
`Element`s (with parent name and the marker-free source text) or raises
`ProposalValidationError`.  `strip_markers` recovers the plain text, `ensure_preserved` checks
that a later stage kept the source text and every upstream marker, and
`reject_disallowed_markers` limits which names a stage may add.  Which stage may add which
markers is decided by the stage modules, not here.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass
import re

from .diagnostics import Diagnostic, ProposalValidationError, reject
from .units import unit_id

ELEMENT_NAMES = (
    "title",
    "author",
    "year",
    "heading",
    "bibliography",
    "bib",
    "label",
    "venue",
    "volume",
    "issue",
    "pages",
    "doi",
    "arxiv",
    "cite",
    "affil",
    "orcid",
    "email",
)
BIBLIOGRAPHY_TYPES = {
    "numeric",
    "alphanumeric",
    "author_year",
    "author",
    "title",
    "mixed",
    "unknown",
}
_NAMES = "|".join(ELEMENT_NAMES)
TOKEN = re.compile(
    rf"<pc-(?P<open>{_NAMES})(?P<attrs>(?: [a-z][a-z-]*=\"[^\"<>\r\n]*\")*)>"
    rf"|</pc-(?P<close>{_NAMES})>"
)
_ATTRIBUTE = re.compile(r' ([a-z][a-z-]*)="([^"<>\r\n]*)"')
_POTENTIAL_MARKER = re.compile(r"</?pc-[^>\r\n]*(?:>|$)")
_ALLOWED_ATTRIBUTES = {
    "author": {"affils"},
    "affil": {"key"},
    "bibliography": {"type"},
    "bib": {"id"},
    "cite": {"ref", "refs", "resolution"},
    "heading": {"level"},
}


@dataclass(frozen=True)
class Element:
    """One parsed marker pair: name, attributes, line span, character offsets of the open and
    close markers, the visible source text inside, and the name of the enclosing element."""

    name: str
    attributes: dict[str, str]
    first: int
    last: int
    open_start: int
    open_end: int
    close_start: int
    close_end: int
    text: str
    parent: str | None


def marker_attributes(match: re.Match[str]) -> dict[str, str]:
    """Parse and validate the attributes of an opening marker match; rejects malformed, unknown or
    conflicting attributes and invalid values."""
    raw = match.group("attrs") or ""
    attributes: dict[str, str] = {}
    offset = 0
    for item in _ATTRIBUTE.finditer(raw):
        if item.start() != offset or item.group(1) in attributes:
            reject("malformed_pc_marker", "PaperClaw marker attributes are malformed.")
        attributes[item.group(1)] = item.group(2)
        offset = item.end()
    if offset != len(raw):
        reject("malformed_pc_marker", "PaperClaw marker attributes are malformed.")
    name = match.group("open")
    allowed = _ALLOWED_ATTRIBUTES.get(name, set())
    unexpected = set(attributes) - allowed
    if unexpected:
        reject(
            "invalid_pc_attribute",
            f"<pc-{name}> does not permit: {', '.join(sorted(unexpected))}.",
        )
    if name == "bibliography":
        style = attributes.get("type")
        if style is not None and style not in BIBLIOGRAPHY_TYPES:
            reject(
                "invalid_bibliography_type",
                f"Unknown bibliography type '{style}'.",
            )
    if name == "heading" and "level" in attributes:
        if attributes["level"] not in {"1", "2", "3", "4", "5", "6"}:
            reject(
                "invalid_heading_level",
                "Heading level must be an integer from 1 to 6.",
            )
    if name == "cite" and "ref" in attributes and "refs" in attributes:
        reject(
            "conflicting_citation_references",
            "Use either ref or refs on one citation, not both.",
        )
    if name == "cite" and "resolution" in attributes:
        resolution = attributes["resolution"]
        if resolution not in {"ambiguous", "missing_reference", "unresolved"}:
            reject(
                "invalid_citation_resolution",
                "Citation resolution must be ambiguous, missing_reference, or unresolved.",
            )
        if "ref" in attributes or "refs" in attributes:
            reject(
                "conflicting_citation_resolution",
                "A citation with bibliography handles cannot also declare an unresolved resolution reason.",
            )
    return attributes


def invalid_markers(text: str) -> list[str]:
    """Marker-like strings in the text that are not well-formed supported markers."""
    return [
        match.group(0)
        for match in _POTENTIAL_MARKER.finditer(text)
        if TOKEN.fullmatch(match.group(0)) is None
    ]


def strip_markers(text: str) -> str:
    return TOKEN.sub("", text)


def marker_name(marker: str) -> str:
    """The element name of one opening or closing marker string ("" if it is not a marker)."""
    match = TOKEN.fullmatch(marker)
    if match is None:
        return ""
    return match.group("open") or match.group("close") or ""


def added_marker_locations(
    before: list[str], after: list[str]
) -> list[tuple[int, str]]:
    """Return (1-based line, marker) for every marker the submission added."""
    located: list[tuple[int, str]] = []
    for index, (old, new) in enumerate(zip(before, after), 1):
        existing = Counter(match.group(0) for match in TOKEN.finditer(old))
        accepted = Counter(match.group(0) for match in TOKEN.finditer(new))
        located.extend(
            (index, marker) for marker in (accepted - existing).elements()
        )
    return located


def reject_disallowed_markers(
    before: list[str],
    after: list[str],
    *,
    allowed: Collection[str],
    code: str,
    message: str,
) -> None:
    """Reject every added marker outside ``allowed``, naming its line and text."""
    diagnostics = [
        Diagnostic(code, message, units=(f"L{line}",), received=marker)
        for line, marker in added_marker_locations(before, after)
        if marker_name(marker) not in allowed
    ]
    if diagnostics:
        raise ProposalValidationError(*diagnostics)


def ensure_preserved(before: list[str], after: list[str]) -> None:
    """Reject a submission that changes the visible source text of any line or drops or changes
    markers already present in `before`."""
    for index, (old, new) in enumerate(zip(before, after, strict=True), 1):
        if strip_markers(old) != strip_markers(new):
            reject(
                "source_text_rewritten",
                "Removing accepted markup must reproduce the exact source text.",
                units=(f"L{index}",),
                expected=strip_markers(old),
                received=strip_markers(new),
            )
        existing = Counter(match.group(0) for match in TOKEN.finditer(old))
        accepted = Counter(match.group(0) for match in TOKEN.finditer(new))
        if not existing <= accepted:
            reject(
                "upstream_marker_changed",
                "A later stage cannot change or remove accepted upstream markers.",
                units=(f"L{index}",),
            )


def _source_span(
    lines: list[str],
    first: int,
    first_offset: int,
    last: int,
    last_offset: int,
) -> str:
    parts = []
    for index in range(first, last + 1):
        start = first_offset if index == first else 0
        end = last_offset if index == last else len(lines[index])
        parts.append(strip_markers(lines[index][start:end]))
    return "\n".join(parts)


def parse_elements(lines: list[str]) -> list[Element]:
    """Parse the markers in the lines into Elements, sorted by position; raises with all
    diagnostics for malformed, mismatched or unclosed markers."""
    diagnostics: list[Diagnostic] = []
    for index, line in enumerate(lines):
        for marker in invalid_markers(line):
            diagnostics.append(
                Diagnostic(
                    "malformed_pc_marker",
                    "Use a supported, well-formed PaperClaw XML-like marker.",
                    units=(unit_id(index),),
                    received=marker,
                )
            )
    if diagnostics:
        raise ProposalValidationError(*diagnostics)

    stack: list[tuple[str, dict[str, str], int, int, int, str | None]] = []
    elements: list[Element] = []
    for index, line in enumerate(lines):
        for match in TOKEN.finditer(line):
            opening = match.group("open")
            if opening is not None:
                try:
                    attributes = marker_attributes(match)
                except ProposalValidationError as exc:
                    diagnostics.extend(
                        Diagnostic(
                            item.code,
                            item.message,
                            units=(unit_id(index),),
                            received=match.group(0),
                        )
                        for item in exc.diagnostics
                    )
                    continue
                stack.append(
                    (
                        opening,
                        attributes,
                        index,
                        match.start(),
                        match.end(),
                        stack[-1][0] if stack else None,
                    )
                )
                continue

            closing = match.group("close")
            if not stack or stack[-1][0] != closing:
                diagnostics.append(
                    Diagnostic(
                        "mismatched_pc_marker",
                        f"Closing </pc-{closing}> does not match the active element.",
                        units=(unit_id(index),),
                        received=match.group(0),
                    )
                )
                continue
            name, attributes, first, open_start, open_end, parent = stack.pop()
            elements.append(
                Element(
                    name=name,
                    attributes=attributes,
                    first=first,
                    last=index,
                    open_start=open_start,
                    open_end=open_end,
                    close_start=match.start(),
                    close_end=match.end(),
                    text=_source_span(lines, first, open_end, index, match.start()),
                    parent=parent,
                )
            )

    diagnostics.extend(
        Diagnostic(
            "unclosed_pc_marker",
            f"Add the missing </pc-{name}> closing marker.",
            units=(unit_id(first),),
        )
        for name, _, first, _, _, _ in stack
    )
    if diagnostics:
        raise ProposalValidationError(*diagnostics)
    return sorted(elements, key=lambda item: (item.first, item.open_start, -item.last))


def heading_role(heading: str) -> str:
    """Classify a heading by its text (number and `#` prefix ignored): references, bibliography,
    a standard section such as abstract or methods, or "other"."""
    normalized = re.sub(r"^\s*#+\s*", "", heading)
    normalized = re.sub(
        r"^\s*\d+(?:\.\d+)*[.)]?\s*", "", normalized
    ).strip().lower()
    if normalized in {"references", "reference", "works cited"}:
        return "references"
    if normalized in {"bibliography", "bibliographic references"}:
        return "bibliography"
    for role in (
        "abstract",
        "introduction",
        "methods",
        "methodology",
        "model",
        "results",
        "discussion",
        "conclusion",
        "limitations",
        "appendix",
    ):
        if normalized.startswith(role):
            return "methods" if role == "methodology" else role
    return "other"

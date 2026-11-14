"""Server-side cutting of the sentence blocks around a citation occurrence."""
from __future__ import annotations

import re
from typing import Any

from .units import unit_id, unit_index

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
    first = unit_index(occurrence["source_units"][0])
    last = unit_index(occurrence["source_units"][-1])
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
        unit_index(unit)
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
        sec_lo = max(sec_lo, unit_index(section["source_units"][0]))
        sec_hi = min(sec_hi, unit_index(section["source_units"][-1]))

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
            "source_units": [unit_id(index) for index in units],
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

"""Addressed paper text and source-anchored markup fragments.

Paper text is shown to workers as addressed lines `[L<n>] <text>` (`render_addressed`,
`addressed_units`, `addressed_view`; addresses must be sequential from 1).  A worker answers
with fragment blocks: a header `@@ [L4] @@` or `@@ [L4:L6] @@` followed by the visible source
text of those units with inline `<pc-...>` markers inserted.  `apply_fragments` anchors each
fragment inside its declared unit window, optionally tolerating whitespace, ligature and
line-break-hyphen differences (the accepted text always keeps the canonical source), checks
markers, overlaps and unit count, and returns the new unit list; any problem raises
`ProposalValidationError` with `Diagnostic`s.  A body made only of complete `<pc-cite>` spans
may omit the text between them.  `split_fragments`, `fragment_range` and `canonical_substring`
are helpers for sharding and quote checks.  Marker syntax and which markers are allowed per
stage are in markup.py and the stage modules; this module never invents text.
"""
from __future__ import annotations

import re
import unicodedata

from .diagnostics import Diagnostic, ProposalValidationError, reject
from .markup import TOKEN, invalid_markers, strip_markers
from .units import unit_id, unit_ids, unit_index

_HEADER = re.compile(r"^@@ \[(L[1-9][0-9]*)(?::(L[1-9][0-9]*))?\] @@$")
_ADDRESS = re.compile(r"^\[L([1-9][0-9]*)\] (.*)$")
_CITATION = re.compile(
    r'<pc-cite(?: (?:ref|refs|resolution)="[^"<>\r\n]*")?>.*?</pc-cite>',
    re.DOTALL,
)


def addressed_view(text: str) -> str:
    return render_addressed(text.removesuffix("\n").split("\n") if text else [])


def addressed_units(text: str) -> list[str]:
    """Strip the `[L#]` addresses from addressed text and return the lines; rejects text whose
    addresses are not sequential from L1."""
    result: list[str] = []
    for expected, line in enumerate(text.removesuffix("\n").split("\n"), 1):
        match = _ADDRESS.fullmatch(line)
        if match is None or int(match.group(1)) != expected:
            reject(
                "invalid_addressed_text",
                f"Paper text must contain sequential [L#] addresses; expected L{expected}.",
                units=(unit_id(expected - 1),),
            )
        result.append(match.group(2))
    return result


def render_addressed(units: list[str]) -> str:
    return "\n".join(f"[L{index}] {line}" for index, line in enumerate(units, 1)) + "\n"


def _range_offsets(units: list[str]) -> list[int]:
    offsets: list[int] = []
    offset = 0
    for unit in units:
        offsets.append(offset)
        offset += len(unit) + 1
    return offsets


def _independent_citations(fragment: str) -> list[str]:
    """Split a body made only of complete citation spans and whitespace."""
    matches = list(_CITATION.finditer(fragment))
    if len(matches) < 2:
        return [fragment]
    cursor = 0
    for match in matches:
        if fragment[cursor : match.start()].strip():
            return [fragment]
        cursor = match.end()
    if fragment[cursor:].strip():
        return [fragment]
    return [match.group(0) for match in matches]


def _whitespace_matches(
    source: str, plain: str, start: int, end: int
) -> list[tuple[int, int]]:
    if not plain.strip() or not any(character.isspace() for character in plain):
        return []
    pattern = "".join(
        r"\s+" if part.isspace() else re.escape(part)
        for part in re.split(r"(\s+)", plain)
        if part
    )
    matcher = re.compile(f"(?=({pattern}))", re.DOTALL)
    return [
        (match.start(1), match.end(1)) for match in matcher.finditer(source, start, end)
    ]


def _normalized(text: str) -> list[tuple[str, int, int]]:
    """NFKC characters of ``text`` without whitespace or line-break hyphens.

    Each entry carries the source span (start, end) of the character it came
    from, so a match maps back onto the exact source slice.
    """
    result: list[tuple[str, int, int]] = []
    index = 0
    while index < len(text):
        character = text[index]
        if character.isspace():
            index += 1
            continue
        if character == "-":
            lookahead = index + 1
            while lookahead < len(text) and text[lookahead].isspace():
                lookahead += 1
            if "\n" in text[index + 1 : lookahead] and lookahead < len(text):
                index = lookahead
                continue
        for folded in unicodedata.normalize("NFKC", character):
            if not folded.isspace():
                result.append((folded, index, index + 1))
        index += 1
    return result


def _tolerant_matches(
    source: str, plain: str, start: int, end: int
) -> list[tuple[int, int]]:
    """Source spans equal to ``plain`` up to ligatures, line-break hyphens and spaces."""
    needle = "".join(item[0] for item in _normalized(plain))
    if not needle:
        return []
    window = _normalized(source[start:end])
    haystack = "".join(item[0] for item in window)
    # NFKC may expand one source char into several; map haystack index to window entry
    spans: list[tuple[int, int]] = []
    position = haystack.find(needle)
    while position >= 0:
        last = position + len(needle) - 1
        # Both ends must sit on a source-character boundary (not inside a ligature).
        if (position == 0 or window[position - 1][1] != window[position][1]) and (
            last == len(window) - 1 or window[last + 1][1] != window[last][1]
        ):
            spans.append((start + window[position][1], start + window[last][2]))
        position = haystack.find(needle, position + 1)
    return spans


def _reanchor_tolerant(fragment: str, source: str, span: tuple[int, int]) -> str:
    """Rebuild ``fragment`` with the exact source slice, markers re-placed."""
    begin, finish = span
    normalized = _normalized(source[begin:finish])
    plain_chars = _normalized(strip_markers(fragment))
    result: list[str] = []
    cursor = begin
    plain_offset = 0
    fragment_offset = 0

    def position(offset: int, closing: bool) -> int:
        count = sum(1 for item in plain_chars if item[1] < offset)
        if closing and count:
            return begin + normalized[min(count, len(normalized)) - 1][2]
        if count >= len(normalized):
            return finish
        return begin + normalized[count][1]

    for match in TOKEN.finditer(fragment):
        plain_offset += match.start() - fragment_offset
        fragment_offset = match.end()
        at = max(cursor, position(plain_offset, match.group("close") is not None))
        result.append(source[cursor:at])
        result.append(match.group(0))
        cursor = at
    result.append(source[cursor:finish])
    return "".join(result)


def canonical_substring(
    source: str, text: str, *, first_occurrence: bool = False
) -> str | None:
    """Return the unique source slice equal to ``text`` up to whitespace runs.

    Models cannot emit U+00A0 and collapse or alter whitespace runs, so a
    submitted quote may differ from the source only by whitespace. The exact
    source slice is returned so stored evidence always equals the source.
    ``None`` means no match or an ambiguous one.
    """
    if not text:
        return None
    if source.count(text) == 1:
        return text
    if source.count(text) > 1:
        return None if not first_occurrence else text
    matches = _whitespace_matches(source, text, 0, len(source))
    if not matches:
        matches = _tolerant_matches(source, text, 0, len(source))
    if len(matches) != 1 and not (first_occurrence and matches):
        return None
    return source[matches[0][0] : matches[0][1]]


def _whitespace_boundaries(submitted: str, canonical: str) -> list[int] | None:
    boundaries = [-1] * (len(submitted) + 1)
    submitted_offset = canonical_offset = 0
    boundaries[0] = 0
    while submitted_offset < len(submitted) and canonical_offset < len(canonical):
        if (
            submitted[submitted_offset].isspace()
            and canonical[canonical_offset].isspace()
        ):
            submitted_end = submitted_offset
            canonical_end = canonical_offset
            while submitted_end < len(submitted) and submitted[submitted_end].isspace():
                submitted_end += 1
            while canonical_end < len(canonical) and canonical[canonical_end].isspace():
                canonical_end += 1
            submitted_length = submitted_end - submitted_offset
            canonical_length = canonical_end - canonical_offset
            for index in range(submitted_length + 1):
                boundaries[submitted_offset + index] = (
                    canonical_offset + index * canonical_length // submitted_length
                )
            submitted_offset, canonical_offset = submitted_end, canonical_end
            continue
        if submitted[submitted_offset] != canonical[canonical_offset]:
            return None
        boundaries[submitted_offset] = canonical_offset
        submitted_offset += 1
        canonical_offset += 1
        boundaries[submitted_offset] = canonical_offset
    if submitted_offset != len(submitted) or canonical_offset != len(canonical):
        return None
    return boundaries


def _reanchor_whitespace(fragment: str, canonical: str) -> str:
    plain = strip_markers(fragment)
    boundaries = _whitespace_boundaries(plain, canonical)
    if boundaries is None:
        return fragment

    result: list[str] = []
    fragment_offset = plain_offset = 0
    for match in TOKEN.finditer(fragment):
        literal = fragment[fragment_offset : match.start()]
        literal_end = plain_offset + len(literal)
        result.append(canonical[boundaries[plain_offset] : boundaries[literal_end]])
        result.append(match.group(0))
        plain_offset = literal_end
        fragment_offset = match.end()

    literal = fragment[fragment_offset:]
    literal_end = plain_offset + len(literal)
    result.append(canonical[boundaries[plain_offset] : boundaries[literal_end]])
    return "".join(result)


def _blocks(content: str, diagnostics: list[Diagnostic]):
    """Yield ``(header, body_lines)`` per ``@@`` block; stray lines become diagnostics."""
    lines = content.splitlines()
    cursor = 0
    while cursor < len(lines):
        if not lines[cursor]:
            cursor += 1
            continue
        header = _HEADER.fullmatch(lines[cursor])
        cursor += 1
        if header is None:
            diagnostics.append(
                Diagnostic(
                    "malformed_fragment_header",
                    "Expected an addressed fragment header such as '@@ [L4] @@'.",
                    received=lines[cursor - 1],
                )
            )
            continue
        body: list[str] = []
        while cursor < len(lines) and _HEADER.fullmatch(lines[cursor]) is None:
            body.append(lines[cursor])
            cursor += 1
        yield header, body


def _header_units(header: re.Match[str]) -> tuple[str, str]:
    return header.group(1), header.group(2) or header.group(1)


def _anchor_piece(
    piece: str,
    source: str,
    search: tuple[int, int],
    *,
    allow_whitespace_variance: bool,
) -> list[tuple[int, int, str]]:
    """All anchored placements of one piece inside the (start, end) window."""
    plain = strip_markers(piece)
    start, end = search
    matches: list[tuple[int, int, str]] = []
    position = source.find(plain, start, end)
    while position >= 0:
        matches.append((position, position + len(plain), piece))
        position = source.find(plain, position + 1, end)
    if not matches and allow_whitespace_variance:
        matches = [
            (left, right, _reanchor_whitespace(piece, source[left:right]))
            for left, right in _whitespace_matches(source, plain, start, end)
        ]
    if not matches and allow_whitespace_variance:
        matches = [
            (left, right, _reanchor_tolerant(piece, source, (left, right)))
            for left, right in _tolerant_matches(source, plain, start, end)
        ]
    return matches


def _overlap_diagnostics(
    ordered: list[tuple[int, int, str, tuple[str, ...]]], upstream: list[str]
) -> list[Diagnostic]:
    diagnostics: list[Diagnostic] = []
    for left, right in zip(ordered, ordered[1:]):
        if left[1] > right[0]:
            units = left[3] + right[3]
            diagnostics.append(
                Diagnostic(
                    "overlapping_fragments",
                    "Markup fragments may not overlap the same visible source text.",
                    units=units,
                    source_text="\n".join(
                        upstream[unit_index(unit)] for unit in dict.fromkeys(units)
                    ),
                )
            )
    return diagnostics


def apply_fragments(
    content: str,
    upstream: list[str],
    *,
    allow_empty: bool = False,
    allow_whitespace_variance: bool = False,
) -> list[str]:
    """Insert inline markup into source-anchored fragments.

    A body containing only multiple complete citation spans may omit source text
    between those spans. Each citation is anchored independently, in source
    order, and the omitted source text remains untouched. Citation-stage callers
    may tolerate whitespace-only differences; accepted output always retains the
    canonical source whitespace.
    """
    fragments: list[tuple[int, int, str, tuple[str, ...]]] = []
    diagnostics: list[Diagnostic] = []
    source = "\n".join(upstream)
    offsets = _range_offsets(upstream)

    for header, body in _blocks(content, diagnostics):
        named_units = _header_units(header)
        first, last = (unit_index(unit) for unit in named_units)
        if first < 0 or last < first or last >= len(upstream):
            diagnostics.append(
                Diagnostic(
                    "invalid_unit_range",
                    "The fragment names source units outside the task paper.",
                    units=named_units,
                )
            )
            continue

        units = unit_ids(first, last)
        source_text = "\n".join(upstream[first : last + 1])
        fragment = "\n".join(body)
        malformed = invalid_markers(fragment)
        if malformed:
            diagnostics.extend(
                Diagnostic(
                    "malformed_pc_marker",
                    "Use supported, well-formed PaperClaw XML-like markers.",
                    units=units,
                    received=marker,
                    source_text=source_text,
                )
                for marker in malformed
            )
            continue
        pieces = _independent_citations(fragment)
        window_end = offsets[last] + len(upstream[last])
        search_start = offsets[first]

        for piece in pieces:
            plain = strip_markers(piece)
            if not plain:
                diagnostics.append(
                    Diagnostic(
                        "empty_fragment",
                        "An addressed fragment must contain visible source text plus markup.",
                        units=units,
                        source_text=source_text,
                    )
                )
                continue

            matches = _anchor_piece(
                piece,
                source,
                (search_start, window_end),
                allow_whitespace_variance=allow_whitespace_variance,
            )
            if not matches:
                diagnostics.append(
                    Diagnostic(
                        "source_anchor_missing",
                        "The visible fragment does not occur in its declared source-unit window.",
                        units=units,
                        expected=source_text,
                        received=plain,
                        hint=(
                            "Copy the visible source text; whitespace, ligature and line-break hyphen differences are tolerated."
                            if allow_whitespace_variance
                            else "Copy the visible source text exactly."
                        ),
                        source_text=source_text,
                    )
                )
                continue
            if len(pieces) == 1 and len(matches) > 1:
                diagnostics.append(
                    Diagnostic(
                        "source_anchor_ambiguous",
                        "The visible fragment occurs more than once in its declared source-unit window.",
                        units=units,
                        received=plain,
                        hint="Narrow the addressed unit range or include more visible text.",
                        source_text=source_text,
                    )
                )
                continue

            start, end, anchored_piece = matches[0]
            fragments.append((start, end, anchored_piece, units))
            search_start = end

    if not fragments and not diagnostics and not allow_empty:
        diagnostics.append(
            Diagnostic(
                "empty_fragment_response",
                "The response contains no addressed markup fragments.",
            )
        )

    ordered = sorted(fragments, key=lambda fragment: fragment[0])
    diagnostics.extend(_overlap_diagnostics(ordered, upstream))
    if diagnostics:
        raise ProposalValidationError(*diagnostics)

    result = source
    for start, end, fragment, _ in reversed(ordered):
        result = result[:start] + fragment + result[end:]
    after = result.split("\n")
    if len(after) != len(upstream):
        reject(
            "unit_count_changed",
            "Markup fragments must preserve every addressed-unit boundary.",
        )
    return after


def split_fragments(content: str) -> list[str]:
    """Split a worker response into independently addressable fragments."""
    diagnostics: list[Diagnostic] = []
    fragments: list[str] = []
    for header, body in _blocks(content, diagnostics):
        block = [header.string, *body]
        while len(block) > 1 and not block[-1]:
            block.pop()
        fragments.append("\n".join(block))
    if diagnostics:
        raise ProposalValidationError(*diagnostics)
    return fragments


def fragment_range(fragment: str) -> tuple[int, int]:
    """Return the inclusive one-based source range named by one fragment."""
    first_line = fragment.splitlines()[0] if fragment else ""
    header = _HEADER.fullmatch(first_line)
    if header is None:
        reject(
            "malformed_fragment_header",
            "Expected an addressed fragment header such as '@@ [L4] @@'.",
            received=first_line,
        )
    first, last = (unit_index(unit) + 1 for unit in _header_units(header))
    return first, last

"""Front-matter stage: authors, affiliations and their printed index mapping.

The worker marks, on the unmarked paper text, each printed author name with
``<pc-author affils="1,2">``, each affiliation line with ``<pc-affil key="1">``
and optionally ``<pc-orcid>`` / ``<pc-email>`` inside or right after an author.
Keys are the printed ones (digits, letters, ``*``, dagger ...) and stay outside
the markers; all marked text is exact source text. Name parsing is
deterministic and server-side. Nothing here consults an external service.
"""
from __future__ import annotations

import re
from typing import Any

from .diagnostics import Concerns, Diagnostic, ProposalValidationError
from .identifiers import family_key, fold, split_author_name
from .markup import Element, parse_elements
from .patch import addressed_units, render_addressed
from .stage import apply_stage, document_header
from .structure import reference_start
from .units import unit_id, unit_ids, unit_index

MAX_FRONT_LINES = 60
MIN_FRONT_LINES = 12
# Footnote lines are offered up to this line; the reference list is never offered.
MAX_FOOTNOTE_LINE = 200
_FOOTNOTE_CUE = re.compile(
    r"University|Universität|Institute|Institut|Department|School|College|Centre|"
    r"Center|Laboratory|Faculty|Hospital|GmbH|Inc\.|e-mail|email|@|ORCID|Corresponding author"
)
# A footnote line that opens with an affiliation marker (digit, star, dagger ...).
_FOOTNOTE_KEY = re.compile(
    r"^\s*(?:\^?[0-9*†‡§¶]{1,2}\^?|<sup>[^<]{1,4}</sup>)\s*[).:\]]?\s*[A-Z]"
)
_ALLOWED = {"author", "affil", "orcid", "email"}
_KEY = re.compile(r"[A-Za-z0-9*†‡§¶#]+")
_ORCID = re.compile(r"\b(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])\b")
_KEY_SPLIT = re.compile(r"[,;\s]+")


def front_matter_range(
    structure_text: str, structure_records: dict[str, Any]
) -> tuple[int, int] | None:
    """Inclusive 1-based line range the front-matter worker sees, or None.

    From line 1 up to the line before the first section that is neither an
    abstract nor an unclassified heading, so the printed authors, affiliation
    lines and trailing affiliation footnote blocks (which come before the
    introduction) are included. The range holds at least ``MIN_FRONT_LINES`` and
    at most ``MAX_FRONT_LINES`` lines and never reaches a reference list.
    """
    total = len(addressed_units(structure_text))
    last = min(total, MAX_FRONT_LINES)
    for section in structure_records.get("sections") or []:
        if section.get("role") in {
            "abstract",
            "other",
            "references",
            "bibliography",
            "front_matter",
        }:
            continue
        units = section.get("source_units") or []
        if units:
            last = min(last, unit_index(units[0]))
            break
    last = max(last, min(MIN_FRONT_LINES, total))
    start = reference_start(structure_records)
    if start is not None:
        last = min(last, start)
    return (1, last) if last >= 1 else None


def front_matter_scope(
    structure_text: str, structure_records: dict[str, Any]
) -> list[tuple[int, int]]:
    """Every inclusive 1-based line range the front-matter task may read, or an empty list.

    The first entry is ``front_matter_range``. Affiliation or contact footnotes
    printed further down (up to line ``MAX_FOOTNOTE_LINE``, never inside a
    reference list) follow as extra ranges: each run of consecutive lines that
    matches ``_FOOTNOTE_CUE`` becomes one range, keeping its real line addresses.
    """
    primary = front_matter_range(structure_text, structure_records)
    if primary is None:
        return []
    units = addressed_units(structure_text)
    total = len(units)
    ranges = [primary]
    stop = min(total, MAX_FOOTNOTE_LINE)
    start = reference_start(structure_records, with_sections=True)
    if start is not None:
        stop = min(stop, start)
    for number in range(primary[1] + 1, stop + 1):
        text = units[number - 1]
        if not (
            _FOOTNOTE_CUE.search(text)
            or (len(text) <= 300 and _FOOTNOTE_KEY.match(text))
        ):
            continue
        begin, end = ranges[-1]
        if begin > primary[1] and end == number - 1:
            ranges[-1] = (begin, number)
        else:
            ranges.append((number, number))
    return ranges


def _keys(value: str | None) -> list[str]:
    return [item for item in _KEY_SPLIT.split(value or "") if item]


class _Problems:
    """Per-element problems: errors when strict, otherwise dropped with a warning."""

    def __init__(self, strict: bool) -> None:
        self.strict = strict
        self.errors: list[Diagnostic] = []
        self.warnings: list[dict[str, Any]] = []

    def add(self, code: str, message: str, element: Element) -> None:
        """Record a problem at the element's first line: an error when strict, else a warning."""
        unit = unit_id(element.first)
        if self.strict:
            self.errors.append(
                Diagnostic(code, message, units=(unit,), received=element.text)
            )
        else:
            self.warnings.append({"code": code, "message": message, "units": [unit]})


def _split_elements(
    elements: list[Element], problems: _Problems
) -> tuple[list[Element], list[Element], list[Element]]:
    authors: list[Element] = []
    affils: list[Element] = []
    extras: list[Element] = []
    for element in elements:
        if element.name not in _ALLOWED:
            continue
        if element.parent is not None and not (
            element.name in {"orcid", "email"} and element.parent == "author"
        ):
            problems.add(
                "invalid_front_matter_nesting",
                "Front-matter markers cannot be nested, except orcid and email inside an author.",
                element,
            )
            continue
        group = authors if element.name == "author" else affils if element.name == "affil" else extras
        group.append(element)
    return authors, affils, extras


def _affiliation_records(
    affils: list[Element], problems: _Problems
) -> list[dict[str, Any]]:
    """Build the affiliation records (key, printed text, source units); drops empty, malformed and
    duplicate-key markers, and assigns keys u1, u2, ... to unkeyed ones when there are several."""
    records: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for element in affils:
        printed = fold(element.text)
        key = element.attributes.get("key")
        if not printed:
            problems.add("empty_front_matter_marker", "A marked affiliation must contain printed text.", element)
            continue
        if key is not None and not _KEY.fullmatch(key):
            problems.add("invalid_affiliation_key", "An affiliation key is the printed label only (digits, letters, *, a dagger ...).", element)
            key = None
        if key is None:
            if len(affils) > 1:
                # Affiliations printed without a key (e.g. "(Harvard)" in the
                # author line) get a server-assigned key u<N> in document
                # order; authors may refer to it in affils="u1,u2".
                key = f"u{len(records) + 1}"
                while key in seen_keys:
                    key += "x"
                problems.warnings.append(
                    {
                        "code": "affiliation_key_assigned",
                        "message": f"Unkeyed affiliation given server key '{key}'.",
                        "units": [unit_id(element.first)],
                    }
                )
            else:
                key = ""
        if key in seen_keys:
            problems.add("duplicate_affiliation_key", f"Affiliation key '{key}' is used twice.", element)
            continue
        seen_keys.add(key)
        records.append(
            {
                "key": key,
                "printed": printed,
                "source_units": list(unit_ids(element.first, element.last)),
            }
        )
    return records


def _author_records(
    authors: list[Element],
    affil_records: list[dict[str, Any]],
    problems: _Problems,
) -> tuple[list[dict[str, Any]], dict[int, dict[str, Any]]]:
    """Author records, and the record of each author element keyed by ``id(element)``."""
    known_keys = {record["key"] for record in affil_records}
    only_unkeyed = len(affil_records) == 1 and affil_records[0]["key"] == ""
    records: list[dict[str, Any]] = []
    by_author: dict[int, dict[str, Any]] = {}
    for element in authors:
        printed = fold(element.text)
        parts = split_author_name(printed)
        if not parts["family"]:
            problems.add("empty_front_matter_marker", "A marked author must contain a printed name.", element)
            continue
        requested = _keys(element.attributes.get("affils"))
        if only_unkeyed and not requested:
            keys = [""]
        else:
            keys = []
            for key in requested:
                if key in known_keys:
                    if key not in keys:
                        keys.append(key)
                else:
                    problems.add(
                        "unknown_affiliation_key",
                        f"Author refers to affiliation key '{key}' but no <pc-affil key=\"{key}\"> is marked.",
                        element,
                    )
        record = {
            "position": len(records) + 1,
            "printed": printed,
            "family": parts["family"],
            "given": parts["given"],
            "initials": parts["initials"],
            "family_key": family_key(parts["family"]),
            "orcid": None,
            "email": None,
            "affil_keys": keys,
            "source_units": list(unit_ids(element.first, element.last)),
        }
        records.append(record)
        by_author[id(element)] = record
    return records, by_author


def _attach_extras(
    extras: list[Element],
    authors: list[Element],
    by_author: dict[int, dict[str, Any]],
    problems: _Problems,
) -> None:
    """Set orcid / email on the author record each marker sits in or follows."""
    for element in extras:
        start = (element.first, element.open_start)
        end = (element.last, element.close_end)
        owner = None
        if element.parent == "author":
            owner = next(
                (
                    a for a in authors
                    if (a.first, a.open_start) <= start and end <= (a.last, a.close_end)
                ),
                None,
            )
        if owner is None:
            earlier = [a for a in authors if (a.last, a.close_end) <= start]
            owner = earlier[-1] if earlier else None
        record = by_author.get(id(owner)) if owner is not None else None
        if record is None:
            problems.add("orphan_front_matter_marker", "An orcid or email marker must follow, or sit inside, an author marker.", element)
            continue
        text = fold(element.text)
        if element.name == "orcid":
            match = _ORCID.search(text)
            if match is None:
                problems.add("invalid_orcid", "An orcid marker must contain a printed ORCID iD (0000-0000-0000-0000).", element)
                continue
            record["orcid"] = match.group(1).upper()
        else:
            if not text:
                problems.add("empty_front_matter_marker", "A marked email must contain printed text.", element)
                continue
            record["email"] = text


def accept_front_matter(
    addressed: str,
    content: str,
    revision_id: str,
    *,
    strict: bool = True,
    waived: frozenset[str] = frozenset(),
) -> tuple[str, dict[str, Any], dict[str, int]]:
    """Validate worker fragments over ``normalized.txt`` and build the records.

    ``strict`` (the final check) enforces cross references and, unless waived,
    at least one author. Per-fragment and fallback validation (``strict=False``)
    drops dangling keys with a warning instead of rejecting.
    """
    concerns = Concerns(waived)
    _, after = apply_stage(
        addressed,
        content,
        allowed=_ALLOWED,
        code="marker_not_allowed_in_front_matter",
        message="The front-matter stage may add only author, affiliation, orcid and email markers.",
        allow_whitespace_variance=False,
    )
    problems = _Problems(strict)
    authors, affils, extras = _split_elements(parse_elements(after), problems)
    affil_records = _affiliation_records(affils, problems)
    author_records, by_author = _author_records(authors, affil_records, problems)
    _attach_extras(extras, authors, by_author, problems)

    if problems.errors:
        raise ProposalValidationError(*problems.errors)
    if not author_records and strict:
        concerns.flag(
            "missing_front_matter_authors",
            "No printed author is marked. Mark every printed author name; confirm only if the paper prints none.",
        )
    warnings = [*problems.warnings, *concerns.settle()]

    records = {
        "document": document_header(revision_id, "front_matter"),
        "authors": author_records,
        "affiliations": affil_records,
        "warnings": warnings,
    }
    metrics = {"authors": len(author_records), "affiliations": len(affil_records)}
    return render_addressed(after), records, metrics

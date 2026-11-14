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
from .markup import (
    ensure_preserved,
    parse_elements,
    reject_disallowed_markers,
)
from .patch import addressed_units, apply_fragments, render_addressed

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
    for region in structure_records.get("bibliographies") or []:
        last = min(last, int(region["start_unit"][1:]) - 1)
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
            last = min(last, int(units[0][1:]) - 1)
            break
    last = max(last, min(MIN_FRONT_LINES, total))
    for region in structure_records.get("bibliographies") or []:
        last = min(last, int(region["start_unit"][1:]) - 1)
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
    reference_start = total + 1
    for region in structure_records.get("bibliographies") or []:
        reference_start = min(reference_start, int(region["start_unit"][1:]))
    for section in structure_records.get("sections") or []:
        section_units = section.get("source_units") or []
        if section.get("role") in {"references", "bibliography"} and section_units:
            reference_start = min(reference_start, int(section_units[0][1:]))
    ranges = [primary]
    stop = min(total, MAX_FOOTNOTE_LINE, reference_start - 1)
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
    before = addressed_units(addressed)
    after = apply_fragments(content, before, allow_empty=True)
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before,
        after,
        allowed=_ALLOWED,
        code="marker_not_allowed_in_front_matter",
        message="The front-matter stage may add only author, affiliation, orcid and email markers.",
    )
    elements = parse_elements(after)
    warnings: list[dict[str, Any]] = []
    errors: list[Diagnostic] = []

    def problem(code: str, message: str, element: Any) -> None:
        unit = f"L{element.first + 1}"
        if strict:
            errors.append(Diagnostic(code, message, units=(unit,), received=element.text))
        else:
            warnings.append({"code": code, "message": message, "units": [unit]})

    authors, affils, extras = [], [], []
    for element in elements:
        if element.name not in _ALLOWED:
            continue
        if element.parent is not None and not (
            element.name in {"orcid", "email"} and element.parent == "author"
        ):
            problem(
                "invalid_front_matter_nesting",
                "Front-matter markers cannot be nested, except orcid and email inside an author.",
                element,
            )
            continue
        (authors if element.name == "author" else affils if element.name == "affil" else extras).append(element)

    affil_records: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for element in affils:
        printed = fold(element.text)
        key = element.attributes.get("key")
        if not printed:
            problem("empty_front_matter_marker", "A marked affiliation must contain printed text.", element)
            continue
        if key is not None and not _KEY.fullmatch(key):
            problem("invalid_affiliation_key", "An affiliation key is the printed label only (digits, letters, *, a dagger ...).", element)
            key = None
        if key is None:
            if len(affils) > 1:
                # Affiliations printed without a key (e.g. "(Harvard)" in the
                # author line) get a server-assigned key u<N> in document
                # order; authors may refer to it in affils="u1,u2".
                key = f"u{len(affil_records) + 1}"
                while key in seen_keys:
                    key += "x"
                warnings.append(
                    {
                        "code": "affiliation_key_assigned",
                        "message": f"Unkeyed affiliation given server key '{key}'.",
                        "units": [f"L{element.first + 1}"],
                    }
                )
            else:
                key = ""
        if key in seen_keys:
            problem("duplicate_affiliation_key", f"Affiliation key '{key}' is used twice.", element)
            continue
        seen_keys.add(key)
        affil_records.append(
            {
                "key": key,
                "printed": printed,
                "source_units": [f"L{index + 1}" for index in range(element.first, element.last + 1)],
            }
        )
    only_unkeyed = len(affil_records) == 1 and affil_records[0]["key"] == ""

    author_records: list[dict[str, Any]] = []
    by_author: dict[int, dict[str, Any]] = {}
    for element in authors:
        printed = fold(element.text)
        parts = split_author_name(printed)
        if not parts["family"]:
            problem("empty_front_matter_marker", "A marked author must contain a printed name.", element)
            continue
        requested = _keys(element.attributes.get("affils"))
        if only_unkeyed and not requested:
            keys = [""]
        else:
            keys = []
            for key in requested:
                if key in seen_keys:
                    if key not in keys:
                        keys.append(key)
                else:
                    problem(
                        "unknown_affiliation_key",
                        f"Author refers to affiliation key '{key}' but no <pc-affil key=\"{key}\"> is marked.",
                        element,
                    )
        record = {
            "position": len(author_records) + 1,
            "printed": printed,
            "family": parts["family"],
            "given": parts["given"],
            "initials": parts["initials"],
            "family_key": family_key(parts["family"]),
            "orcid": None,
            "email": None,
            "affil_keys": keys,
            "source_units": [f"L{index + 1}" for index in range(element.first, element.last + 1)],
        }
        author_records.append(record)
        by_author[id(element)] = record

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
            problem("orphan_front_matter_marker", "An orcid or email marker must follow, or sit inside, an author marker.", element)
            continue
        text = fold(element.text)
        if element.name == "orcid":
            match = _ORCID.search(text)
            if match is None:
                problem("invalid_orcid", "An orcid marker must contain a printed ORCID iD (0000-0000-0000-0000).", element)
                continue
            record["orcid"] = match.group(1).upper()
        else:
            if not text:
                problem("empty_front_matter_marker", "A marked email must contain printed text.", element)
                continue
            record["email"] = text

    if errors:
        raise ProposalValidationError(*errors)
    if not author_records and strict:
        concerns.flag(
            "missing_front_matter_authors",
            "No printed author is marked. Mark every printed author name; confirm only if the paper prints none.",
        )
    warnings.extend(concerns.settle())

    records = {
        "document": {
            "revision_id": revision_id,
            "stage": "front_matter",
            "status": "complete",
        },
        "authors": author_records,
        "affiliations": affil_records,
        "warnings": warnings,
    }
    metrics = {"authors": len(author_records), "affiliations": len(affil_records)}
    return render_addressed(after), records, metrics

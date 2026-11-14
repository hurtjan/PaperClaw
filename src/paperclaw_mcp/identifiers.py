"""Pure identifier, name, title and printed-reference normalizers.

Everything here is a deterministic function of text. ``matching.py`` and the
bibliography and structure stages share these helpers so a reference and a
publication are always normalized the same way.

Printed references reach the server html-escaped (``&amp;``) and with PDF
ligatures split into separate words (``fi ve``); every function works on an
unescaped, NFKC-folded working copy and never mutates a stored artifact.
"""

from __future__ import annotations

import html
import re
import unicodedata
from typing import Any, Iterable, Mapping

SERVER_PARSED = "server_parsed"

_STOPWORDS = frozenset(
    {"a", "an", "the", "of", "on", "in", "for", "and", "to", "with", "by", "at", "from"}
)
_DOI = re.compile(r"\b10\.\d{4,9}/[^\s\]\[<>\"']+", re.IGNORECASE)
_WRAPPED_STEM = re.compile(r"(\b10\.\d{4,9}/[A-Za-z][A-Za-z.-]*\.)\s+(?=\d{6,})")
_SUPPLEMENT_SUFFIX = re.compile(r"/-+\s*/?\s*DCSupplemental\S*", re.IGNORECASE)
_DOI_LINE_END = re.compile(r"\b10\.\d{4,9}/\S*[./-]$")
_CONTINUATION = re.compile(r"^[.\w/-]*\d{5,}[\w./-]*")
_ARXIV_LABELLED = re.compile(
    r"arxiv(?:\.org/(?:abs|pdf)/|\s*[:./]\s*|\s+)"
    r"(?P<id>\d{4}\.\d{4,5}|[a-z-]+(?:\.[A-Za-z]{2})?/\d{7})(?:v\d+)?",
    re.IGNORECASE,
)
_ARXIV_DOI = re.compile(
    r"10\.48550/arxiv\.(?P<id>\d{4}\.\d{4,5}|[a-z-]+/\d{7})", re.IGNORECASE
)
_ARXIV_ID = re.compile(
    r"^(?:\d{4}\.\d{4,5}|[a-z-]+(?:\.[a-z]{2})?/\d{7})$", re.IGNORECASE
)
_YEAR = re.compile(r"(?<!\d)((?:18|19|20)\d{2})(?!\d)")
_LABEL = re.compile(r"^\s*(?:[-*]\s*)?(?:\[(?P<b>[^\]\s]{1,12})\]|(?P<n>\d{1,4})[.)])\s*")
_PARTICLE = r"(?:(?:van|von|de|der|den|del|di|da|du|le|la|ten|ter|zu)\s+)*"
_NAME = r"[^\W\d_][^\W\d_'’\-]*(?:[-'’][^\W\d_]+)*"
_INITIALS = r"(?:[^\W\d_]\.(?:[\s-]*|(?=[,&)])))+"
_SURNAME_FIRST = re.compile(
    rf"(?P<last>{_PARTICLE}{_NAME}(?:\s+{_NAME}){{0,2}})\s*,\s*(?P<ini>{_INITIALS})"
)
_INITIALS_FIRST = re.compile(
    rf"(?P<ini>{_INITIALS})\s*(?P<last>{_PARTICLE}{_NAME}(?:\s+(?!et\b){_NAME})?)"
)
_AUTHOR_SEP = re.compile(r"\s*(?:,\s*(?:&\s*|and\s+)?|&\s*|\band\s+)", re.IGNORECASE)
_ET_AL = re.compile(r"\s*,?\s*et\s+al\b\.?\s*,?\s*", re.IGNORECASE)
_LEADING_YEAR = re.compile(r"^\s*\(\s*((?:18|19|20)\d{2})[a-z]?\s*\)\s*[.,:]?\s*")
_PAREN_YEAR = re.compile(r"\([^()]*?(?<!\d)((?:18|19|20)\d{2})[a-z]?(?!\d)[^()]*\)")
# Organisation shape: a digit-led token (50Hertz, 350.org), a lower-case link word
# (Center for Climate ...) or an organisation word (Institute, Solutions ...).
_TRAILING_MARKS = re.compile(r"(?<=[^\W\d_])[\s\d,;*†‡§¶]+$")
_DIGIT_LED = re.compile(r"^\d[\w.]*[^\W\d_]")
_DIGIT_AND_LETTER = re.compile(r"(?=.*\d)(?=.*[^\W\d_])")
# A short all-caps token in brackets is an organisation's acronym: ``... Resources (BGR)``.
_BRACKET_ACRONYM = re.compile(r"\(\s*([A-Z][A-Z0-9]{1,9})\s*\)")
_ORG_LINK_WORDS = frozenset(
    {"of", "on", "in", "for", "to", "with", "by", "at", "from", "the", "an"}
)
_ORG_WORDS = frozenset(
    {
        "university", "universität", "universidad", "institute", "institut", "instituto",
        "institution", "center", "centre", "centro", "zentrum", "school", "college",
        "department", "laboratory", "laboratories", "faculty", "agency", "council",
        "ministry", "foundation", "company", "association", "society", "commission",
        "hospital", "observatory", "network", "initiative", "consortium", "corporation",
        "federation", "research", "energy", "solutions", "hub", "programme", "program",
        "gmbh", "inc", "ltd",
    }
)


# ---------------------------------------------------------------------------
# Text folding
# ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def fold(value: Any) -> str:
    """Unescape html, fold ligatures (NFKC) and collapse whitespace."""
    text = html.unescape(_text(value))
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"\s*-\u00ad\s*", "-", text)
    text = text.replace("\u00ad", "")
    return re.sub(r"\s+", " ", text).strip()


def _ascii(value: str) -> str:
    return (
        unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    )


def _lastname_token(name: str) -> str:
    """Comparison form of one name token: ASCII, lower case, no apostrophes or punctuation."""
    token = _ascii(name).lower().replace("'", "").replace("-", "_")
    return re.sub(r"\W+", "", token)


def is_plain_year(number: int | str) -> bool:
    """Whether a bare number is a plausible year, so it is not a printed list label."""
    return 1800 <= int(number) <= 2199


# ---------------------------------------------------------------------------
# Identifiers
# ---------------------------------------------------------------------------


def _strip_trailing(value: str) -> str:
    value = value.rstrip(".,;:'\"")
    while value and value[-1] in ")}>" and value.count(value[-1]) > value.count(
        {")": "(", "}": "{", ">": "<"}[value[-1]]
    ):
        value = value[:-1].rstrip(".,;:'\"")
    return value


def normalize_doi(value: Any) -> str | None:
    """Strip a resolver prefix or ``doi:`` label and trailing punctuation."""
    text = fold(value)
    if not text:
        return None
    text = re.sub(r"^(?:https?://)?(?:dx\.)?doi\.org/\s*", "", text, flags=re.IGNORECASE)
    text = re.sub(r"^doi\s*:?\s*", "", text, flags=re.IGNORECASE)
    found = _DOI.search(text)
    if found is None:
        return None
    return _strip_trailing(found.group(0)).lower() or None


def normalize_arxiv(value: Any) -> str | None:
    """Bare arXiv id without version, from either id format or a DOI/URL."""
    text = fold(value)
    if not text:
        return None
    doi = _ARXIV_DOI.search(text)
    if doi is not None:
        return doi.group("id").lower()
    labelled = _ARXIV_LABELLED.search(text)
    if labelled is not None:
        return labelled.group("id").lower()
    bare = re.sub(r"v\d+$", "", text.strip().rstrip("."), flags=re.IGNORECASE)
    bare = re.sub(r"^arxiv\s*:\s*", "", bare, flags=re.IGNORECASE)
    return bare.lower() if _ARXIV_ID.match(bare) else None


def extract_identifiers(text: Any) -> dict[str, list[str]]:
    """Every DOI and arXiv id printed in ``text``, in order, deduplicated.

    Keys are only present when something was found. A ``10.48550/arXiv.*`` DOI
    is reported both as a DOI and as an arXiv id.
    """
    folded = re.sub(r"(doi\.org/)\s+", r"\1", fold(text), flags=re.IGNORECASE)
    # A DOI wrapped after its journal stem ("10.1073/pnas. 2609606123").
    folded = _WRAPPED_STEM.sub(r"\1", folded)
    # Supplement URLs carry the article DOI followed by a viewer suffix.
    folded = _SUPPLEMENT_SUFFIX.sub("", folded)
    found: dict[str, list[str]] = {}
    for match in _DOI.finditer(folded):
        doi = normalize_doi(match.group(0))
        if doi and doi not in found.setdefault("doi", []):
            found["doi"].append(doi)
    arxiv_ids = [m.group("id").lower() for m in _ARXIV_DOI.finditer(folded)]
    arxiv_ids += [m.group("id").lower() for m in _ARXIV_LABELLED.finditer(folded)]
    for arxiv in arxiv_ids:
        if arxiv not in found.setdefault("arxiv", []):
            found["arxiv"].append(arxiv)
    return {key: values for key, values in found.items() if values}


# ---------------------------------------------------------------------------
# Titles, years, authors
# ---------------------------------------------------------------------------


def normalize_title(value: Any) -> str:
    """Lowercase, drop punctuation, collapse whitespace (words kept)."""
    text = fold(value)
    if not text:
        return ""
    text = re.sub(r"[^\w\s]", " ", text.lower())
    return re.sub(r"\s+", " ", text).strip()


def title_key(value: Any) -> str:
    """ASCII, lowercase, no stopwords, no spaces or punctuation.

    Spaces are dropped so a ligature-split ``fi ve`` equals ``five``.
    """
    words = re.findall(r"[a-z0-9]+", _ascii(fold(value)).lower())
    return "".join(word for word in words if word not in _STOPWORDS)


def title_prefix(value: Any) -> str:
    """First five ASCII title words (stopwords kept), joined by ``_``."""
    return "_".join(re.findall(r"[a-z0-9]+", _ascii(fold(value)).lower())[:5])


def year_value(value: Any) -> int | None:
    """The value as an int when it is exactly four digits, else None."""
    text = _text(value)
    if len(text) != 4 or not text.isdigit():
        return None
    return int(text)


def _strip_marks(text: str) -> str:
    """Drop trailing affiliation marks glued to a name (``Hurt1,2``, ``A Smith 1,2``)."""
    return _TRAILING_MARKS.sub("", text).rstrip()


def _organisation_name(printed: Any) -> str:
    """The printed organisation name: folded, affiliation marks and edge punctuation dropped."""
    return _strip_marks(fold(printed)).strip(" .,;")


def is_organisation(printed: Any) -> bool:
    """True when a printed author is an organisation or institution, not a person.

    Decided after trailing affiliation marks are dropped. Organisation shape:
    a digit-led token (``50Hertz``, ``350.org``) or a token mixing digits and
    letters (``D2L``), a single all-capitals word (``BGR``), a lower-case link
    word (``Center for Climate and Energy Solutions``) or an organisation word
    (``Institute``, ``Solutions`` ...). A comma form (``Ruhnau, O.``) is a person
    unless it has a digit-led token or a link word.
    """
    text = _organisation_name(printed)
    tokens = text.split()
    if not tokens:
        return False
    if any(_DIGIT_LED.match(token) for token in tokens):
        return True
    if "," in text:
        return any(token.islower() and token in _ORG_LINK_WORDS for token in tokens)
    if any(_DIGIT_AND_LETTER.search(token) for token in tokens):
        return True
    if len(tokens) == 1:
        return text.isalpha() and text.isupper() and len(text) >= 2
    words = {re.sub(r"\W", "", token).lower() for token in tokens}
    if words & _ORG_WORDS:
        return True
    return any(token.islower() and token in _ORG_LINK_WORDS for token in tokens)


def _organisation_full_name(printed: Any) -> str:
    """The organisation name without its bracketed acronym (``... Resources (BGR)`` -> ``... Resources``)."""
    text = _organisation_name(printed)
    stripped = re.sub(r"\s+", " ", _BRACKET_ACRONYM.sub(" ", text)).strip(" .,;")
    return stripped or text


def organisation_key(printed: Any) -> str:
    """Key of an organisation: the full normalised name, lower case, alphanumerics only.

    A bracketed acronym is not part of the full name. ``50Hertz`` -> ``50hertz``,
    ``350.org`` -> ``350org``, ``BGR`` -> ``bgr``, ``Center for Climate and Energy
    Solutions`` -> ``centerforclimateandenergysolutions``, ``Federal Institute for
    Geosciences and Natural Resources (BGR)`` -> ``federalinstituteforgeosciencesandnaturalresources``.
    """
    return re.sub(r"[\W_]+", "", _ascii(_organisation_full_name(printed)).lower())


def organisation_acronym(printed: Any) -> str | None:
    """Short-name key of an organisation, or None.

    Only two printed sources count: a parenthesised all-caps token in the name
    (``Federal Institute for Geosciences and Natural Resources (BGR)`` -> ``bgr``)
    and a name that is itself one all-caps word (``BGR`` -> ``bgr``). Acronyms
    are never built from initials.
    """
    text = _organisation_name(printed)
    if not text or not is_organisation(text):
        return None
    bracketed = _BRACKET_ACRONYM.search(text)
    if bracketed is not None:
        return bracketed.group(1).lower()
    if len(text.split()) == 1 and text.isupper():
        return organisation_key(text) or None
    return None


def organisation_keys(printed: Any) -> list[str]:
    """Keys an organisation author matches by: the full-name key, then the acronym key when there is a different one.

    ``Federal Institute for Geosciences and Natural Resources (BGR)`` ->
    ``["federalinstituteforgeosciencesandnaturalresources", "bgr"]``; ``BGR`` -> ``["bgr"]``;
    ``50Hertz`` -> ``["50hertz"]``.
    """
    full = organisation_key(printed)
    if not full:
        return []
    acronym = organisation_acronym(printed)
    return [full] if not acronym or acronym == full else [full, acronym]


def normalize_author_lastname(author: Any) -> str:
    """Primary normalized lastname of one printed author string.

    Handles ``Ruhnau, O.``, ``O. Ruhnau`` and ``Ruhnau O``. An organisation
    gives its full normalised name instead (see ``organisation_key``).
    """
    text = fold(author)
    if not text:
        return ""
    if is_organisation(text):
        return organisation_key(text)
    if "," in text:
        before = text.split(",")[0].strip()
        lastname = before.split()[-1] if before.split() else ""
    else:
        tokens = text.split()
        initials_only = [re.fullmatch(r"(?:[^\W\d_]\.?-?){1,3}", t) is not None and (
            "." in t or t.isupper()
        ) for t in tokens]
        if len(tokens) > 1 and initials_only[-1] and not initials_only[0]:
            lastname = tokens[0]
        else:
            lastname = tokens[-1]
    return _lastname_token(lastname)


def clean_authors(authors: Iterable[Any] | None) -> list[str]:
    """Author names from structure markers.

    ``Voss, Elian`` stays one author. A marker that carries affiliation digits
    or several commas (``A Smith 1,2 , B Jones 3 & C Lee``) is a printed list:
    digits and marks are dropped and it is split into single names.
    """
    if isinstance(authors, str):
        authors = [authors]
    names: list[str] = []
    for raw in authors or ():
        text = html.unescape(_text(raw))
        if is_organisation(text):
            # An organisation keeps its digits and its own "and"/"&" words.
            name = _organisation_name(text)
            if name:
                names.append(name)
            continue
        listed = bool(re.search(r"\d", text)) or text.count(",") >= 2
        text = re.sub(r"[\d*\u2020\u2021\u00a7\u00b6]+", " ", text)
        separator = r"\s*(?:,|;|&|\band\b)\s*" if listed else r"\s*(?:;|&|\band\b)\s*"
        for part in re.split(separator, text):
            part = re.sub(r"\s+", " ", part).strip(" .,")
            if part:
                names.append(part)
    return names


def split_author_name(printed: Any) -> dict[str, str]:
    """``{family, given, initials}`` of one printed name (``Ruhnau, O.``, ``Jan Hurt``, ``Hurt J``).

    ``family`` and ``given`` keep the printed spelling (marks and digits
    dropped); ``initials`` are upper-case letters of the given names. An
    organisation is not split: its whole name is ``family`` and ``given`` is empty.
    """
    if is_organisation(printed):
        return {"family": _organisation_name(printed), "given": "", "initials": ""}
    text = re.sub(r"[\d*\u2020\u2021\u00a7\u00b6]+", " ", fold(printed))
    text = re.sub(r"\s+", " ", text).strip(" .,;")
    if not text:
        return {"family": "", "given": "", "initials": ""}
    if "," in text:
        family, _, given = text.partition(",")
    else:
        tokens = text.split()
        if len(tokens) == 1:
            family, given = tokens[0], ""
        else:
            lastname = normalize_author_lastname(text)
            last_tokens = [_lastname_token(t) for t in tokens]
            if last_tokens[0] == lastname and last_tokens[-1] != lastname:
                family, given = tokens[0], " ".join(tokens[1:])
            else:
                family, given = tokens[-1], " ".join(tokens[:-1])
    family = family.strip(" .,;")
    given = given.strip(" .,;")
    initials = "".join(
        part[0].upper()
        for part in re.split(r"[\s.\-]+", given)
        if part and part[0].isalpha()
    )
    return {"family": family, "given": given, "initials": initials}


def family_key(family: Any) -> str:
    """Key of a family name: diacritics folded, lower case, last word only
    (``van der Berg`` and ``Berg`` agree, like ``author_key``). An organisation
    name is keyed whole (see ``organisation_key``)."""
    if is_organisation(family):
        return organisation_key(family)
    tokens = fold(family).split()
    if not tokens:
        return ""
    return _lastname_token(tokens[-1])


def author_keys(authors: Iterable[Any] | Any) -> list[str]:
    """Keys of the first printed author, primary key first (empty when there is none).

    A person has one key. An organisation may have a second, its acronym key
    (see ``organisation_keys``); two first authors are the same when any keys agree.
    """
    if isinstance(authors, str):
        authors = [authors]
    for author in authors or ():
        if is_organisation(author):
            return organisation_keys(author)
        key = normalize_author_lastname(author)
        return [key] if key else []
    return []


def author_key(authors: Iterable[Any] | Any) -> str | None:
    """Normalized primary first-author key of an author list (or one string)."""
    keys = author_keys(authors)
    return keys[0] if keys else None


def author_lastname_set(authors: Iterable[Any]) -> set[str]:
    """Every printed author's primary normalized lastname."""
    if isinstance(authors, str):
        authors = [authors]
    return {key for a in authors or () if (key := normalize_author_lastname(a))}


# ---------------------------------------------------------------------------
# Printed reference parsing
# ---------------------------------------------------------------------------


def _scrub(printed: str) -> tuple[str, str | None]:
    """Working text without label, identifiers and urls; plus the label."""
    text = fold(printed)
    label = None
    match = _LABEL.match(text)
    if match is not None and not (match.group("n") and is_plain_year(match.group("n"))):
        label = match.group("b") or match.group("n")
        text = text[match.end():]
    text = re.sub(r"(doi\.org/)\s+", r"\1", text, flags=re.IGNORECASE)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = _DOI.sub(" ", text)
    text = re.sub(r"https?://\S+", " ", text)
    text = re.sub(r"\b(?:doi|arxiv)\s*[:.]?\s*(?=[\s,.;)]|$)", " ", text, flags=re.IGNORECASE)
    text = re.sub(r"(?<=\w) ['’] (?=\w)", "'", text)
    text = re.sub(r"\s+([,.;:)])", r"\1", text)
    text = re.sub(r"\(\s+", "(", text)
    return re.sub(r"\s+", " ", text).strip(), label


def _clean_name(last: str, initials: str) -> str:
    spaced = re.sub(r"\s+", " ", initials).strip()
    return f"{last.strip()}, {spaced}"


def _read_authors(text: str) -> tuple[list[str], str, bool]:
    """Consume a leading author list; return (authors, rest, et_al)."""
    for pattern, surname_first in ((_SURNAME_FIRST, True), (_INITIALS_FIRST, False)):
        position, authors, et_al = 0, [], False
        while True:
            match = pattern.match(text, position)
            if match is None:
                break
            if not surname_first and match.group("last").lower() in _STOPWORDS:
                break
            authors.append(_clean_name(match.group("last"), match.group("ini")))
            position = match.end()
            etal = _ET_AL.match(text, position)
            if etal is not None:
                et_al, position = True, etal.end()
                break
            sep = _AUTHOR_SEP.match(text, position)
            if sep is None:
                break
            position = sep.end()
        if authors:
            return authors, text[position:].lstrip(" ,."), et_al
    return [], text, False


def _read_title(text: str) -> str | None:
    text = _LEADING_YEAR.sub("", text).lstrip(" ,.:;")
    quoted = re.match(r"[“\"‘']\s*(.+?)[,.]?\s*[”\"’']", text)
    if quoted is not None and len(quoted.group(1).split()) >= 2:
        return quoted.group(1).strip()
    end = len(text)
    for match in re.finditer(r"[.?!](?=\s+[A-Z0-9(\[“\"]|$)", text):
        before = text[: match.start()].split()
        if before and re.fullmatch(r"[A-Z]", before[-1]):
            continue
        end = match.start() + (1 if match.group(0) in "?!" else 0)
        break
    title = text[:end].strip(" ,.;:")
    title = re.split(r"[\s,.;]*\((?:18|19|20)\d{2}[a-z]?\)", title)[0].strip(" ,.;:")
    return title if len(title.split()) >= 3 else None


def _read_year(text: str, rest: str) -> int | None:
    leading = _LEADING_YEAR.match(rest)
    if leading is not None:
        return int(leading.group(1))
    years = _PAREN_YEAR.findall(text)
    if years:
        return int(years[-1])
    bare = _YEAR.findall(text)
    return int(bare[-1]) if bare else None


def parse_reference(printed: Any) -> dict[str, Any]:
    """Best-effort fields from one printed bibliography entry.

    Returns ``{"fields": {...}, "confidence": float, "provenance":
    "server_parsed"}``. Field names follow the bibliography enrichment fields
    (``printed_label``, ``authors``, ``year``, ``title``, ``doi``, ``arxiv``).
    Fields that cannot be read are omitted; the parser never guesses.
    ``confidence`` is the fraction of authors/year/title/identifier evidence
    found, in [0, 1].
    """
    fields: dict[str, Any] = {}
    original = fold(printed)
    identifiers = extract_identifiers(original)
    text, label = _scrub(original)
    if label:
        fields["printed_label"] = label
    authors, rest, _ = _read_authors(text)
    if authors:
        fields["authors"] = authors
    year = _read_year(text, rest)
    if year is not None:
        fields["year"] = year
    title = _read_title(rest) if authors else None
    if title:
        fields["title"] = title
    if identifiers.get("doi"):
        fields["doi"] = identifiers["doi"][0]
    if identifiers.get("arxiv"):
        fields["arxiv"] = identifiers["arxiv"][0]
    evidence = sum(
        key in fields for key in ("authors", "year", "title")
    ) + bool(fields.get("doi") or fields.get("arxiv"))
    return {
        "fields": fields,
        "confidence": round(evidence / 4, 2),
        "provenance": SERVER_PARSED,
    }


def merge_fields(
    worker_fields: Mapping[str, Any] | None,
    printed: Any,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Server-parsed fields under worker fields; the worker wins per field.

    Returns ``(fields, field_sources)`` where each source is ``"worker"`` or
    ``"server_parsed"``.
    """
    worker = {
        key: value
        for key, value in (worker_fields or {}).items()
        if value not in (None, "", [], ())
    }
    parsed = parse_reference(printed)["fields"]
    fields = {**parsed, **worker}
    sources = {
        key: ("worker" if key in worker else SERVER_PARSED) for key in fields
    }
    return fields, sources


# ---------------------------------------------------------------------------
# Own-paper front matter
# ---------------------------------------------------------------------------

_DATA_LINE = re.compile(r"\b(data|code|software|dataset|repository|zenodo|figshare)\b", re.I)
_REPOSITORY_DOI = ("10.5281/", "10.6084/")
_DATE_LINE = re.compile(
    r"\b(?P<kind>published|accepted|received)\b[^0-9]{0,40}.*?(?<!\d)(?P<year>(?:19|20)\d{2})(?!\d)",
    re.IGNORECASE,
)


def _join_wrapped_dois(lines: list[str]) -> list[str]:
    """Append the continuation token when a line ends inside a DOI.

    Only an obvious continuation (a token with a run of five or more digits,
    on the next non-blank line) is joined; anything else is left alone.
    """
    joined = list(lines)
    for index, line in enumerate(joined):
        if not _DOI_LINE_END.search(line.rstrip()):
            continue
        for follower in joined[index + 1:index + 3]:
            if follower.strip():
                token = _CONTINUATION.match(follower.strip())
                if token:
                    joined[index] = line.rstrip() + token.group(0)
                break
    return joined


def own_identifiers(lines: Iterable[str]) -> dict[str, str]:
    """The paper's own DOI/arXiv id from its front-matter lines.

    Lines about data or code availability and repository DOIs (Zenodo,
    figshare) are skipped: they identify a dataset, not this paper.
    """
    result: dict[str, str] = {}
    for line in _join_wrapped_dois([str(item) for item in lines]):
        if _DATA_LINE.search(line):
            continue
        found = extract_identifiers(line)
        for doi in found.get("doi", []):
            if doi.startswith(_REPOSITORY_DOI) or doi.startswith("10.48550/"):
                continue
            if not re.search(r"\d", doi.partition("/")[2]):
                continue  # a bare journal stem: unsure, so no DOI rather than a wrong one
            result.setdefault("doi", doi)
        for arxiv in found.get("arxiv", []):
            result.setdefault("arxiv", arxiv)
    return result


def own_year(lines: Iterable[str]) -> int | None:
    """Year from Published, else Accepted, else Received front-matter lines."""
    seen: dict[str, int] = {}
    for line in lines:
        match = _DATE_LINE.search(fold(line))
        if match is not None:
            seen.setdefault(match.group("kind").lower(), int(match.group("year")))
    for kind in ("published", "accepted", "received"):
        if kind in seen:
            return seen[kind]
    return None

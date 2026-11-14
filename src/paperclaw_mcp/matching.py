"""Link-only reference-to-publication matching (pure functions over plain data).

Matching never merges, aliases, promotes or rewrites a publication or a
bibliography reference, and it never creates a placeholder row: an unmatched
reference simply has no link. The functions here score printed references
against candidate targets, build the closed offer set a worker may choose
from, parse and validate the worker's line-based decisions, and compute the
degraded fallback. Reading candidates from the corpus and writing decisions is
the caller's job, so this module touches no database.

The worker protocol is line-based, never JSON:

    @@<item>@@ [match] @@<target id>@@ [exact|probable]
    @@<item>@@ [no]

``<item>`` is a reference handle (forward), a foreign reference id (reverse) or
``self``. One decision per line, order-free, per-line failure, every assigned
item exactly once; a target that was not offered for that item is rejected. A
``DONE`` trailer is discarded unread.

Scoring is the legacy ``score_paper_pair`` without graph terms, plus an arXiv
identifier term. Candidate and target records are plain mappings with
``target_id``, ``title``, ``authors`` (list), ``year``, ``doi``, ``arxiv`` and
``s2_paper_id``; ``target_id`` is a ``publication_id`` or ``rev:<revision_id>``.
"""

from __future__ import annotations

from difflib import SequenceMatcher
import json
import re
from typing import Any, Iterable, Mapping, Sequence

from .diagnostics import Diagnostic, ProposalValidationError
from .identifiers import (
    author_keys as first_author_keys,
    author_lastname_set,
    clean_authors,
    merge_fields,
    normalize_arxiv,
    normalize_doi,
    normalize_title,
    title_key,
    title_prefix as title_prefix_fp,
    year_value,
)

AUTO_THRESHOLD = 6.0
REVIEW_THRESHOLD = 3.5
YEAR_WINDOW = 2
AUTHOR_JACCARD_THRESHOLD = 0.5
MAX_OFFERS = 5
MIN_CANDIDATE_SCORE = 1.0
MAX_SHARD_REFERENCES = 20

DECISIONS = ("match", "none")
CONFIDENCES = ("exact", "probable")

_EXACT_SIGNALS = {"doi_match", "arxiv_match", "s2_id_match", "title_exact"}
_PREFIX_BLOCKING_SIGNALS = {"title_exact", "title_high", "title_mid_high"}
_IDENTIFIER_SIGNALS = {"doi_match", "arxiv_match", "s2_id_match"}
_AUTO_IDENTIFIER_SIGNALS = {"doi_match", "arxiv_match"}

_DECISION_LINE = re.compile(
    r"^@@(?P<handle>[^@\s]+)@@ \[(?P<decision>match|no)\]"
    r"(?: @@(?P<target>[^@\s]+)@@(?: \[(?P<confidence>exact|probable)\])?)?$"
)
_LOOSE_DECISION_LINE = re.compile(
    r"^@@(?P<handle>[^@\s]+)@@ \[(?P<decision>match|no)\]"
    r"(?: @@(?P<target>[^@\s]+)@@(?: \[(?P<confidence>[^\]\s]+)\])?)?$"
)
_TRAILER = re.compile(r"^DONE\b.*$", re.IGNORECASE)
_UNIT = re.compile(r"^L([1-9][0-9]*)$")


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _target_id(record: Mapping[str, Any]) -> str:
    return _text(record.get("target_id"))


def _authors(record: Mapping[str, Any]) -> list[str]:
    authors = record.get("authors") or []
    if isinstance(authors, str):
        authors = [authors]
    return [_text(author) for author in authors if _text(author)]


# ---------------------------------------------------------------------------
# Similarity helpers
# ---------------------------------------------------------------------------


def title_text(record: Mapping[str, Any]) -> str:
    """Normalized title of a record (html-unescaped, ligature-folded)."""
    return normalize_title(record.get("title"))


def year_difference(left: Mapping[str, Any], right: Mapping[str, Any]) -> int | None:
    """Absolute difference of the two records' years, None when either year is missing or not four digits."""
    left_year = year_value(left.get("year"))
    right_year = year_value(right.get("year"))
    if left_year is None or right_year is None:
        return None
    return abs(left_year - right_year)


def title_similarity(left: str, right: str) -> tuple[float, float]:
    """Return ``(best, token_sort)`` similarities of two normalized titles."""
    if not left or not right:
        return 0.0, 0.0
    raw = SequenceMatcher(None, left, right, autojunk=False).ratio()
    token_sort = SequenceMatcher(
        None,
        " ".join(sorted(left.split())),
        " ".join(sorted(right.split())),
        autojunk=False,
    ).ratio()
    return max(raw, token_sort), token_sort


def title_sim_band(title_sim: float) -> str:
    """Name of the similarity band: exact (>= 0.97), high (0.90), mid_high (0.80), mid (0.70), low (> 0), none."""
    if title_sim >= 0.97:
        return "exact"
    if title_sim >= 0.90:
        return "high"
    if title_sim >= 0.80:
        return "mid_high"
    if title_sim >= 0.70:
        return "mid"
    if title_sim > 0.0:
        return "low"
    return "none"


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------


def score_pair(
    reference: Mapping[str, Any],
    target: Mapping[str, Any],
) -> tuple[float, list[str], dict[str, Any]]:
    """Score how likely one printed reference and one target are the same work.

    Returns ``(score, signals, details)``. The score is rounded to one decimal
    place at the end, exactly once, so tier arithmetic is never re-rounded.
    """
    score = 0.0
    signals: list[str] = []

    reference_s2 = _text(reference.get("s2_paper_id"))
    target_s2 = _text(target.get("s2_paper_id"))
    if reference_s2 and target_s2 and reference_s2 == target_s2:
        score += 4.0
        signals.append("s2_id_match")

    reference_doi = normalize_doi(reference.get("doi"))
    target_doi = normalize_doi(target.get("doi"))
    if reference_doi and target_doi and reference_doi == target_doi:
        score += 4.0
        signals.append("doi_match")

    reference_arxiv = normalize_arxiv(reference.get("arxiv"))
    target_arxiv = normalize_arxiv(target.get("arxiv"))
    if reference_arxiv and target_arxiv and reference_arxiv == target_arxiv:
        score += 4.0
        signals.append("arxiv_match")

    # Title similarity is the dominant signal; academic titles are long and
    # specific, so bands matter more than a continuous weight.
    reference_title = title_text(reference)
    target_title = title_text(target)
    title_sim = 0.0
    token_sort = 0.0
    if reference_title and target_title:
        title_sim, token_sort = title_similarity(reference_title, target_title)
        # Spaceless key equality survives ligature splits such as "fi ve".
        key = title_key(reference.get("title"))
        if key and key == title_key(target.get("title")):
            title_sim = max(title_sim, 1.0)
        if title_sim >= 0.97:
            score += 5.0
            signals.append("title_exact")
        elif title_sim >= 0.90:
            score += 3.5
            signals.append("title_high")
        elif title_sim >= 0.80:
            score += 2.0
            signals.append("title_mid_high")
        elif title_sim >= 0.70:
            score += 1.0
            signals.append("title_mid")
        if not _PREFIX_BLOCKING_SIGNALS & set(signals):
            reference_fp = title_prefix_fp(reference.get("title"))
            target_fp = title_prefix_fp(target.get("title"))
            if len(reference_fp) > 8 and reference_fp == target_fp:
                score += 0.75
                signals.append("title_prefix")

    # Same first author when any key agrees (an organisation's acronym or full name).
    if set(first_author_keys(_authors(reference))) & set(first_author_keys(_authors(target))):
        score += 0.5
        signals.append("first_author")

    reference_authors = author_lastname_set(_authors(reference))
    target_authors = author_lastname_set(_authors(target))
    shared_authors: set[str] = set()
    author_jaccard = 0.0
    author_containment = 0.0
    author_points = 0.0
    if reference_authors and target_authors:
        shared_authors = reference_authors & target_authors
        union = reference_authors | target_authors
        author_jaccard = len(shared_authors) / len(union) if union else 0.0
        smaller = min(len(reference_authors), len(target_authors))
        author_containment = len(shared_authors) / smaller if smaller else 0.0
        if author_jaccard >= 0.80:
            author_points = 1.0
            signals.append("author_overlap_high")
        elif author_jaccard >= 0.50:
            author_points = 0.75
            signals.append("author_overlap")
        elif author_jaccard >= 0.30:
            author_points = 0.25
            signals.append("author_overlap_low")
        # A short author list fully contained in a longer one is still strong.
        if (
            author_points < 0.5
            and smaller <= 2
            and max(len(reference_authors), len(target_authors)) >= 3
            and author_containment >= 1.0
        ):
            author_points = 0.5
            signals.append("author_contained")
        score += author_points

    author_total = author_points + (0.5 if "first_author" in signals else 0.0)
    if author_total > 1.5:
        score -= author_total - 1.5

    year_diff = year_difference(reference, target)
    if year_diff == 0:
        score += 0.5
        signals.append("year_match")
    elif year_diff == 1:
        score += 0.3
        signals.append("year_close")
    elif year_diff == 2:
        score += 0.1
        signals.append("year_near")

    details = {
        "title_similarity": round(title_sim, 3),
        "title_token_sort": round(token_sort, 3),
        "title_sim_band": title_sim_band(title_sim),
        "author_jaccard": round(author_jaccard, 3),
        "author_containment": round(author_containment, 3),
        "shared_authors": sorted(shared_authors),
        "year_diff": year_diff,
    }
    return round(score, 1), signals, details


def signal_payload(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """The evidence the server stores for one scored candidate."""
    return {
        "flags": list(candidate.get("signals") or ()),
        "title_sim": candidate.get("title_sim", 0.0),
        "title_sim_band": candidate.get("title_sim_band", "none"),
        "author_jaccard": candidate.get("author_jaccard", 0.0),
        "author_containment": candidate.get("author_containment", 0.0),
        "authors_shared": list(candidate.get("authors_shared") or ()),
        "year_diff": candidate.get("year_diff"),
    }


def stored_offer(offer: Mapping[str, Any]) -> dict[str, Any]:
    """The frozen row shape for one offered candidate (what validation reads)."""
    return {
        "target_id": _target_id(offer),
        "score": float(offer.get("score", 0.0)),
        "rank": int(offer.get("rank", 0) or 0),
        "signals": signal_payload(offer),
    }


def s2_conflict(reference: Mapping[str, Any], target: Mapping[str, Any]) -> bool:
    """Both sides carry an S2 ID and they differ: never the same work."""
    reference_s2 = _text(reference.get("s2_paper_id"))
    target_s2 = _text(target.get("s2_paper_id"))
    return bool(reference_s2 and target_s2 and reference_s2 != target_s2)


# ---------------------------------------------------------------------------
# Candidate generation
# ---------------------------------------------------------------------------


class TargetIndex:
    """In-memory blocking indexes over a *pre-blocked* set of target records.

    The caller reads a bounded set of rows from the corpus (exact identifier,
    title key, title prefix, first author with year +-2) and builds this index
    from them; the index never needs, and never falls back to, the whole
    corpus.
    """

    def __init__(self, targets: Iterable[Mapping[str, Any]]) -> None:
        self.targets: list[dict[str, Any]] = [dict(item) for item in targets]
        self.by_id: dict[str, dict[str, Any]] = {}
        self.by_doi: dict[str, list[dict[str, Any]]] = {}
        self.by_arxiv: dict[str, list[dict[str, Any]]] = {}
        self.by_s2_id: dict[str, list[dict[str, Any]]] = {}
        self.by_title_key: dict[str, list[dict[str, Any]]] = {}
        self.by_author_year: dict[tuple[str, int], list[dict[str, Any]]] = {}
        self.by_title_prefix: dict[str, list[dict[str, Any]]] = {}
        for target in self.targets:
            target_id = _target_id(target)
            if target_id:
                self.by_id[target_id] = target
            doi = normalize_doi(target.get("doi"))
            if doi:
                self.by_doi.setdefault(doi, []).append(target)
            arxiv = normalize_arxiv(target.get("arxiv"))
            if arxiv:
                self.by_arxiv.setdefault(arxiv, []).append(target)
            s2_id = _text(target.get("s2_paper_id"))
            if s2_id:
                self.by_s2_id.setdefault(s2_id, []).append(target)
            key = title_key(target.get("title"))
            if key:
                self.by_title_key.setdefault(key, []).append(target)
            year = year_value(target.get("year"))
            if year is not None:
                for lastname in first_author_keys(_authors(target)):
                    self.by_author_year.setdefault((lastname, year), []).append(target)
            fingerprint = title_prefix_fp(target.get("title"))
            if len(fingerprint) > 8:
                self.by_title_prefix.setdefault(fingerprint, []).append(target)

    def __len__(self) -> int:
        return len(self.targets)


def _candidate(
    reference: Mapping[str, Any],
    target: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Score one candidate, applying the hard eligibility gates.

    Gates, in order: an S2 conflict is never the same work; without an
    identifier the printed years must be inside the window; and a candidate
    with neither title nor author agreement is below the author-overlap
    threshold and is not a candidate at all.
    """
    if s2_conflict(reference, target):
        return None
    score, signals, details = score_pair(reference, target)
    if not _IDENTIFIER_SIGNALS & set(signals):
        year_diff = details["year_diff"]
        if year_diff is not None and year_diff > YEAR_WINDOW:
            return None
        if (
            details["title_sim_band"] in {"none", "low"}
            and details["author_jaccard"] < AUTHOR_JACCARD_THRESHOLD
        ):
            return None
    return {
        "target_id": _target_id(target),
        "score": score,
        "signals": signals,
        "title_sim": details["title_similarity"],
        "title_sim_band": details["title_sim_band"],
        "author_jaccard": details["author_jaccard"],
        "author_containment": details["author_containment"],
        "authors_shared": details["shared_authors"],
        "year_diff": details["year_diff"],
        "title": _text(target.get("title")),
        "authors": _authors(target),
        "year": year_value(target.get("year")),
        "doi": normalize_doi(target.get("doi")),
    }


def generate_candidates(
    reference: Mapping[str, Any],
    index: TargetIndex,
    *,
    min_score: float = MIN_CANDIDATE_SCORE,
) -> list[dict[str, Any]]:
    """Score every blocked target against one reference, best first."""
    found: dict[str, Mapping[str, Any]] = {}

    def add(target: Mapping[str, Any]) -> None:
        target_id = _target_id(target)
        if target_id and target_id not in found:
            found[target_id] = target

    doi = normalize_doi(reference.get("doi"))
    if doi:
        for target in index.by_doi.get(doi, ()):
            add(target)
    arxiv = normalize_arxiv(reference.get("arxiv"))
    if arxiv:
        for target in index.by_arxiv.get(arxiv, ()):
            add(target)
    s2_id = _text(reference.get("s2_paper_id"))
    if s2_id:
        for target in index.by_s2_id.get(s2_id, ()):
            add(target)

    key = title_key(reference.get("title"))
    if key:
        for target in index.by_title_key.get(key, ()):
            add(target)

    year = year_value(reference.get("year"))
    if year is not None:
        for lastname in first_author_keys(_authors(reference)):
            for offset in range(-YEAR_WINDOW, YEAR_WINDOW + 1):
                for target in index.by_author_year.get((lastname, year + offset), ()):
                    add(target)

    fingerprint = title_prefix_fp(reference.get("title"))
    if len(fingerprint) > 8:
        for target in index.by_title_prefix.get(fingerprint, ()):
            add(target)

    candidates: list[dict[str, Any]] = []
    for target in found.values():
        candidate = _candidate(reference, target)
        if candidate is not None and candidate["score"] >= min_score:
            candidates.append(candidate)
    candidates.sort(key=lambda item: (-item["score"], item["target_id"]))
    return candidates


def offered_set(
    candidates: Sequence[Mapping[str, Any]],
    *,
    limit: int = MAX_OFFERS,
) -> list[dict[str, Any]]:
    """Ranked candidates a worker may choose from: at most ``limit``, all at
    or above the review threshold."""
    offers: list[dict[str, Any]] = []
    for candidate in candidates:
        if float(candidate.get("score", 0.0)) < REVIEW_THRESHOLD:
            continue
        offers.append({**candidate, "rank": len(offers) + 1})
        if len(offers) >= limit:
            break
    return offers


def decide(candidates: Sequence[Mapping[str, Any]]) -> str:
    """``auto`` (server resolves), ``review`` (worker decides), ``none``.

    Auto: best score >= 6.0, or an exact DOI/arXiv hit. Several different
    targets sharing the exact identifier are ambiguous and go to review.
    """
    if not candidates:
        return "none"
    top = candidates[0]
    top_score = float(top["score"])
    identifier_hits = [
        item
        for item in candidates
        if _AUTO_IDENTIFIER_SIGNALS & set(item.get("signals") or ())
    ]
    if len({item["target_id"] for item in identifier_hits}) > 1:
        return "review" if top_score >= REVIEW_THRESHOLD else "none"
    if top_score >= AUTO_THRESHOLD or (
        identifier_hits and identifier_hits[0] is top
    ):
        return "auto"
    if top_score >= REVIEW_THRESHOLD:
        return "review"
    return "none"


def auto_confidence(signals: Iterable[str]) -> str:
    return "exact" if _EXACT_SIGNALS & set(signals) else "probable"


def match_reference(
    reference: Mapping[str, Any],
    index: TargetIndex,
) -> dict[str, Any]:
    """Server-side proposal for one reference: offers, decision, evidence."""
    candidates = generate_candidates(reference, index)
    offers = offered_set(candidates)
    return {
        "reference_id": _text(reference.get("reference_id")),
        "handle": _text(reference.get("handle")),
        "printed_text": _text(reference.get("printed_text")),
        "source_units": list(reference.get("source_units") or ()),
        "fields": dict(reference.get("fields") or {}),
        "candidates": candidates,
        "offers": offers,
        "decision": decide(candidates),
        "score": float(candidates[0]["score"]) if candidates else 0.0,
        "signals": list(candidates[0]["signals"]) if candidates else [],
    }


def degraded_decision(
    offers: Sequence[Mapping[str, Any]],
) -> tuple[str, str | None]:
    """Server fallback for a review item no worker ever decided.

    A decisive stored score (>= 6.0) still matches; anything else is ``none``,
    which asserts no identity and creates no link.
    """
    if offers and float(offers[0].get("score", 0.0)) >= AUTO_THRESHOLD:
        return "match", _text(offers[0].get("target_id"))
    return "none", None


# ---------------------------------------------------------------------------
# Reference catalog
# ---------------------------------------------------------------------------


def reference_records(
    catalog: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Scoring-ready records from ``bibliography.records.json``.

    Server-parsed fields from ``printed_text`` fill whatever the worker left
    empty (worker wins), so write-once artifacts with empty ``fields`` still
    yield title/authors/year/identifiers at plan time.
    """
    records: list[dict[str, Any]] = []
    for reference in catalog.get("references") or ():
        printed = _text(reference.get("printed_text"))
        fields, sources = merge_fields(reference.get("fields"), printed)
        authors = fields.get("authors") or []
        if isinstance(authors, str):
            authors = [authors]
        records.append(
            {
                "reference_id": _text(reference.get("reference_id")),
                "handle": _text(reference.get("handle")),
                "printed_text": printed,
                "source_units": [
                    _text(unit) for unit in reference.get("source_units") or ()
                ],
                "fields": fields,
                "field_sources": sources,
                "title": _text(fields.get("title")),
                "authors": [_text(author) for author in authors],
                "year": fields.get("year"),
                "venue": _text(fields.get("venue")),
                "doi": fields.get("doi"),
                "arxiv": fields.get("arxiv"),
                "s2_paper_id": fields.get("s2_paper_id"),
            }
        )
    return records


def metadata_record(
    structure: Mapping[str, Any],
    *,
    target_id: str,
) -> dict[str, Any] | None:
    """Scoring record for a paper's own accepted ``structure.records.json``
    metadata, or None when it carries no title and no identifier."""
    meta = structure.get("metadata") or {}
    identifiers = meta.get("identifiers") or {}
    record = {
        "target_id": target_id,
        "reference_id": target_id,
        "handle": target_id,
        "title": _text(meta.get("title")),
        "printed_text": _text(meta.get("title")),
        "authors": clean_authors(meta.get("authors")),
        "year": meta.get("year"),
        "doi": identifiers.get("doi"),
        "arxiv": identifiers.get("arxiv"),
    }
    if not record["title"] and not record["doi"] and not record["arxiv"]:
        return None
    return record


def _chunks(values: Sequence[Any], size: int = 400) -> Iterable[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _has_column(connection: Any, table: str, column: str) -> bool:
    return bool(
        connection.execute(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = ? AND column_name = ?",
            [table, column],
        ).fetchone()[0]
    )


def stub_identifier_hits(
    connection: Any,
    *,
    dois: Iterable[str] = (),
    arxivs: Iterable[str] = (),
    s2_ids: Iterable[str] = (),
) -> dict[str, dict[str, str]]:
    """``s2_stub`` publications whose S2 record carries one of the identifiers.

    Stubs have no ``publication_identifiers`` rows (a later real ingest must be
    able to claim the id), so their identifiers live in ``s2_records``. Returns
    ``{publication_id: {"doi"|"arxiv"|"s2": value}}``. Read-only; no network.
    """
    dois, arxivs, s2_ids = sorted(set(dois)), sorted(set(arxivs)), sorted(set(s2_ids))
    if not (dois or arxivs or s2_ids) or not _has_column(connection, "s2_records", "external_ids"):
        return {}
    clauses: list[str] = []
    params: list[Any] = []
    for expr, values in (
        ("lower(json_extract_string(r.external_ids, '$.DOI'))", dois),
        ("lower(json_extract_string(r.external_ids, '$.ArXiv'))", arxivs),
        ("r.s2_id", s2_ids),
    ):
        if values:
            clauses.append(f"{expr} IN ({','.join('?' * len(values))})")
            params += values
    hits: dict[str, dict[str, str]] = {}
    for publication_id, s2_id, external in connection.execute(
        "SELECT r.subject_id, r.s2_id, CAST(r.external_ids AS VARCHAR) FROM s2_records r "
        "JOIN publications p ON p.publication_id = r.subject_id "
        "WHERE r.subject_kind = 'publication' AND p.state = 's2_stub' AND ("
        + " OR ".join(clauses) + ")",
        params,
    ).fetchall():
        external_ids = json.loads(external) if external else {}
        found: dict[str, str] = {}
        if (value := normalize_doi(external_ids.get("DOI"))) in dois:
            found["doi"] = value
        if (value := normalize_arxiv(external_ids.get("ArXiv"))) in arxivs:
            found["arxiv"] = value
        if s2_id in s2_ids:
            found["s2"] = s2_id
        if found:
            hits[publication_id] = found
    return hits


def fetch_corpus_targets(
    connection: Any,
    records: Iterable[Mapping[str, Any]],
    *,
    limit_per_key: int = 2000,
) -> list[dict[str, Any]]:
    """Blocked candidate publications for ``records`` from a corpus connection.

    Only indexed lookups run (exact DOI/arXiv/s2 in ``publication_identifiers``;
    ``title_key``, ``title_prefix`` and first author with year +-2 in
    ``publication_keys``, matched on the primary or the acronym key); the corpus
    is never scanned. The connection needs schema v2 tables; the caller checks
    ``corpus.schema_version`` first.
    """
    dois: set[str] = set()
    arxivs: set[str] = set()
    s2_ids: set[str] = set()
    keys: set[str] = set()
    prefixes: set[str] = set()
    author_years: dict[str, set[int]] = {}
    for record in records:
        if doi := normalize_doi(record.get("doi")):
            dois.add(doi)
        if arxiv := normalize_arxiv(record.get("arxiv")):
            arxivs.add(arxiv)
        if s2_id := _text(record.get("s2_paper_id")):
            s2_ids.add(s2_id)
        if key := title_key(record.get("title")):
            keys.add(key)
        prefix = title_prefix_fp(record.get("title"))
        if len(prefix) > 8:
            prefixes.add(prefix)
        year = year_value(record.get("year"))
        if year is not None:
            for author in first_author_keys(_authors(record)):
                author_years.setdefault(author, set()).add(year)

    found: set[str] = set()
    for scheme, values in (("doi", dois), ("arxiv", arxivs), ("s2", s2_ids)):
        for chunk in _chunks(sorted(values)):
            marks = ",".join("?" * len(chunk))
            found.update(
                row[0]
                for row in connection.execute(
                    f"SELECT publication_id FROM publication_identifiers WHERE scheme = ? AND value IN ({marks})",
                    [scheme, *chunk],
                ).fetchall()
            )
    # Stub identifiers live in s2_records; they count only when no real publication matched.
    stub_ids: dict[str, dict[str, str]] = {}
    if not found:
        stub_ids = stub_identifier_hits(connection, dois=dois, arxivs=arxivs, s2_ids=s2_ids)
        found.update(stub_ids)
    for column, values in (("title_key", keys), ("title_prefix", prefixes)):
        for chunk in _chunks(sorted(values)):
            marks = ",".join("?" * len(chunk))
            found.update(
                row[0]
                for row in connection.execute(
                    f"SELECT publication_id FROM publication_keys WHERE {column} IN ({marks}) LIMIT {limit_per_key}",
                    list(chunk),
                ).fetchall()
            )
    # A v3 corpus (read as-is, no first_author_alt column) is matched on the primary key only.
    has_alt = _has_column(connection, "publication_keys", "first_author_alt")
    alt_column = "first_author_alt" if has_alt else "NULL"
    for chunk in _chunks(sorted(author_years)):
        marks = ",".join("?" * len(chunk))
        low = min(min(author_years[a]) for a in chunk) - YEAR_WINDOW
        high = max(max(author_years[a]) for a in chunk) + YEAR_WINDOW
        either = f"first_author IN ({marks})"
        params: list[Any] = [*chunk]
        if has_alt:
            either += f" OR first_author_alt IN ({marks})"
            params += chunk
        for publication_id, author, alt, year in connection.execute(
            f"""SELECT publication_id, first_author, {alt_column}, year
                FROM publication_keys
                WHERE ({either}) AND year BETWEEN ? AND ?
                LIMIT {limit_per_key}""",
            [*params, low, high],
        ).fetchall():
            for author_key in (author, alt):
                if author_key in author_years and any(
                    abs(year - y) <= YEAR_WINDOW for y in author_years[author_key]
                ):
                    found.add(publication_id)
                    break

    targets: list[dict[str, Any]] = []
    for chunk in _chunks(sorted(found)):
        marks = ",".join("?" * len(chunk))
        identifiers: dict[str, dict[str, str]] = {}
        for publication_id, scheme, value in connection.execute(
            f"SELECT publication_id, scheme, value FROM publication_identifiers WHERE publication_id IN ({marks})",
            list(chunk),
        ).fetchall():
            identifiers.setdefault(publication_id, {}).setdefault(scheme, value)
        for publication_id, title, authors, year in connection.execute(
            f"SELECT publication_id, title, authors, year FROM publications WHERE publication_id IN ({marks})",
            list(chunk),
        ).fetchall():
            if isinstance(authors, str):
                authors = json.loads(authors)
            ids = identifiers.get(publication_id) or stub_ids.get(publication_id, {})
            targets.append(
                {
                    "target_id": publication_id,
                    "title": title or "",
                    "authors": clean_authors(authors),
                    "year": year,
                    "doi": ids.get("doi"),
                    "arxiv": ids.get("arxiv"),
                    "s2_paper_id": ids.get("s2"),
                }
            )
    return targets


def decision_line(
    handle: str,
    decision: str,
    target_id: str | None = None,
    confidence: str | None = None,
) -> str:
    """Worker-format decision line for one reference: `@@h@@ [match] @@target@@ [confidence]` or `@@h@@ [no]`."""
    if decision == "match" and target_id:
        line = f"@@{handle}@@ [match] @@{target_id}@@"
        return f"{line} [{confidence}]" if confidence in CONFIDENCES else line
    return f"@@{handle}@@ [no]"


def source_line_bounds(source_units: Sequence[str]) -> tuple[int, int] | None:
    """`(first, last)` line numbers among the `L<n>` source units, None when there are none."""
    numbers = [
        int(match.group(1))
        for unit in source_units
        if (match := _UNIT.match(_text(unit))) is not None
    ]
    return (min(numbers), max(numbers)) if numbers else None


# ---------------------------------------------------------------------------
# Worker decision lines
# ---------------------------------------------------------------------------


def split_decision_lines(content: str) -> list[tuple[int, str]]:
    """Every decision line as ``(1-based line number, stripped line)``.

    Blank lines are skipped and a ``DONE`` trailer is discarded unread.
    """
    lines: list[tuple[int, str]] = []
    for number, raw in enumerate(str(content or "").splitlines(), 1):
        line = raw.strip()
        if not line or _TRAILER.match(line):
            continue
        lines.append((number, line))
    return lines


def _best_offer(
    offers: Sequence[Mapping[str, Any]],
) -> Mapping[str, Any] | None:
    ranked = sorted(offers, key=lambda offer: int(offer.get("rank", 0) or 0))
    return ranked[0] if ranked else None


def validate_decisions(
    lines: Sequence[tuple[int, str]],
    *,
    assigned: Sequence[str],
    offers: Mapping[str, Sequence[Mapping[str, Any]]],
    require_coverage: bool = True,
) -> tuple[dict[str, dict[str, Any]], list[Diagnostic]]:
    """Validate decision lines against the assigned items and offered targets.

    Scores and signals are never read from worker text; they come from the
    server-stored offers for the chosen target. A target outside the offer set
    for that item is rejected; every assigned item must be answered exactly
    once when ``require_coverage``.
    """
    allowed = list(assigned)
    allowed_set = set(allowed)
    offered: dict[str, dict[str, Mapping[str, Any]]] = {
        handle: {
            _target_id(offer): offer for offer in offers.get(handle, ())
        }
        for handle in allowed
    }
    decisions: dict[str, dict[str, Any]] = {}
    diagnostics: list[Diagnostic] = []
    for number, line in lines:
        match = _DECISION_LINE.match(line)
        if match is None:
            loose = _LOOSE_DECISION_LINE.match(line)
            if loose is not None and loose.group("confidence"):
                diagnostics.append(
                    Diagnostic(
                        "invalid_match_confidence",
                        "The optional fourth field is [exact] or [probable].",
                        units=(loose.group("handle"),),
                        received=loose.group("confidence"),
                    )
                )
                continue
            diagnostics.append(
                Diagnostic(
                    "malformed_match_decision",
                    "A decision line is @@<reference handle>@@ [match] @@<target id>@@ or @@<reference handle>@@ [no].",
                    units=(f"decision line {number}",),
                    received=line,
                )
            )
            continue
        handle = match.group("handle")
        decision = "match" if match.group("decision") == "match" else "none"
        target_id = _text(match.group("target"))
        confidence = match.group("confidence")
        if handle not in allowed_set:
            diagnostics.append(
                Diagnostic(
                    "unknown_reference",
                    "This reference handle was not assigned to this task.",
                    handle=handle,
                    units=(handle,),
                    received=line,
                )
            )
            continue
        if decision == "none" and (target_id or confidence):
            diagnostics.append(
                Diagnostic(
                    "malformed_match_decision",
                    "A [no] decision names no target and no confidence.",
                    units=(handle,),
                    received=line,
                )
            )
            continue
        if decision == "match" and not target_id:
            diagnostics.append(
                Diagnostic(
                    "malformed_match_decision",
                    "A [match] decision names one offered target.",
                    units=(handle,),
                    received=line,
                )
            )
            continue
        if handle in decisions:
            diagnostics.append(
                Diagnostic(
                    "duplicate_match_decision",
                    "Submit exactly one decision line per reference handle.",
                    handle=handle,
                    units=(handle,),
                )
            )
            continue
        if decision == "match":
            offer = offered.get(handle, {}).get(target_id)
            if offer is None:
                diagnostics.append(
                    Diagnostic(
                        "unknown_candidate",
                        "Choose a target ID from the candidates offered for this reference.",
                        handle=handle,
                        units=(handle,),
                        received=target_id,
                    )
                )
                continue
            score = float(offer.get("score", 0.0))
            signals = dict(offer.get("signals") or {})
        else:
            best = _best_offer(offers.get(handle, ()))
            score = float(best.get("score", 0.0)) if best else 0.0
            signals = dict(best.get("signals") or {}) if best else {}
        decisions[handle] = {
            "handle": handle,
            "decision": decision,
            "target_id": target_id or None,
            "confidence": confidence if decision == "match" else None,
            "score": score,
            "signals": signals,
        }
    missing = [handle for handle in allowed if handle not in decisions]
    if missing and require_coverage:
        diagnostics.append(
            Diagnostic(
                "missing_match_decision",
                "Submit one decision line for every assigned reference handle.",
                units=tuple(missing),
            )
        )
    return decisions, diagnostics


def accept_match_decisions(
    references: Sequence[Mapping[str, Any]],
    content: str,
    revision_id: str,
    *,
    assigned: Sequence[str],
    offers: Mapping[str, Sequence[Mapping[str, Any]]],
    require_coverage: bool = True,
) -> tuple[str, dict[str, Any], dict[str, int]]:
    """Validate one worker submission and return its canonical decisions.

    ``references`` supplies ``handle`` (the item key used in the lines) and
    ``reference_id`` for each assigned item.
    """
    by_handle = {_text(item.get("handle")): item for item in references}
    decisions, diagnostics = validate_decisions(
        split_decision_lines(content),
        assigned=assigned,
        offers=offers,
        require_coverage=require_coverage,
    )
    if diagnostics:
        raise ProposalValidationError(*diagnostics)

    assigned_handles = list(assigned)
    records: list[dict[str, Any]] = []
    lines: list[str] = []
    for handle in assigned_handles:
        decision = decisions.get(handle)
        if decision is None:
            # Permissive acceptance keeps whatever survived; the aggregation
            # fills the gap with a server-side degraded decision.
            continue
        reference = by_handle.get(handle) or {}
        records.append(
            {
                "reference_id": _text(reference.get("reference_id")),
                "handle": handle,
                "decision": decision["decision"],
                "target_id": decision["target_id"],
                "confidence": decision["confidence"],
                "score": decision["score"],
                "signals": decision["signals"],
                "origin": "worker",
            }
        )
        lines.append(
            decision_line(
                handle,
                decision["decision"],
                decision["target_id"],
                decision["confidence"],
            )
        )
    matched = sum(item["decision"] == "match" for item in records)
    result = {
        "document": {
            "revision_id": revision_id,
            "stage": "matching",
            "status": (
                "complete"
                if len(records) == len(assigned_handles)
                else "partial"
            ),
        },
        "decisions": records,
    }
    metrics = {
        "assigned_references": len(assigned_handles),
        "match_decisions": len(records),
        "matched": matched,
        "unmatched": len(records) - matched,
    }
    text = "".join(f"{line}\n" for line in lines)
    return text, result, metrics

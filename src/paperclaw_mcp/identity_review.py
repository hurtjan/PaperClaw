"""Core of the ``identity_review`` step (legacy alias re-verification).

Read side (pure functions over a read-only DuckDB connection, schema v8 or v9):
candidate generation (``collect_candidates``), features, hard contradiction
flags, automatic bands, the compact worker payload, the decision-line
parser/validator and the dry-run report.

Write side (schema v9, called by ``CorpusStore.apply_identity_batch`` /
``undo_identity_batch`` inside the writer transaction): ``apply_batch`` and
``undo_batch``. Link-only: decisions become ``identity_reviews`` audit rows and
``publication_relations``; nothing is merged, aliased, promoted or deleted.

This module is permanent and corpus-generic (route B: missed duplicates among
publications). Legacy-only parts (routes A/C, legacy replica readers, cited
title votes, P0b label comparison) live in ``identity_review_legacy``, which
imports this module and never the other way round.

Identity stays link-only: the output is pairwise evidence and decisions.
"""
from __future__ import annotations

from collections import Counter
import json
import re
import time
import uuid
from typing import Any, Callable, Iterable, Mapping, Sequence

from .corpus import add_reference_link, assert_link_invariants, _id, _json
from .diagnostics import Diagnostic
from .identifiers import (
    author_keys,
    author_lastname_set,
    clean_authors,
    fold,
    normalize_arxiv,
    normalize_doi,
    normalize_title,
    title_key,
    year_value,
)
from .matching import TargetIndex, fetch_corpus_targets, generate_candidates, score_pair, title_sim_band

# ---------------------------------------------------------------------------
# Constants (tunable after the user's sample)
# ---------------------------------------------------------------------------

BANDS = ("AUTO_SAME", "AUTO_DIFFERENT", "REVIEW")

# Hard flags; any one blocks AUTO_SAME.
C_TITLE = "C_TITLE"
C_AUTHOR = "C_AUTHOR"
C_YEAR = "C_YEAR"
C_DOI = "C_DOI"
C_DOI_SUSPECT = "C_DOI_SUSPECT"
C_JUNK = "C_JUNK"
C_VOLUME = "C_VOLUME"
GENERIC = "GENERIC"  # generic-title stoplist -> review
FORCE_REVIEW_FLAGS = {C_DOI_SUSPECT, C_VOLUME, GENERIC}

C_TITLE_SIM = 0.50  # below this (and no prefix containment) -> C_TITLE; both titles non-empty only
PREFIX_MIN_KEY = 8  # title_key prefix containment needs this many chars
C_YEAR_GAP = 3  # year_gap above this without version evidence -> C_YEAR
AUTO_SAME_KEY_YEAR_GAP = 2  # title_key_eq and gap <= this (unchanged in P2)
# Tuned 2026-11-09 after IR1 (P2): AUTO_SAME_SIM stays; family-name AUTO_SAME needs the same year.
AUTO_SAME_SIM = 0.90  # or sim >= this, first author full-name equal, gap <= 1
AUTO_SAME_SIM_YEAR_GAP = 1
AUTO_SAME_FAMILY_YEAR_GAP = 0  # tuned 2026-11-09 after IR1 (P2): sim >= AUTO_SAME_SIM + family-name first author + this gap
# Tuned 2026-11-09 after IR1 (P2): 0.30 -> 0.40, title-alone allowed, guarded by same first author and year.
AUTO_DIFFERENT_SIM = 0.40
# Tuned 2026-11-09 after IR1 (P2): only these junk reasons set C_JUNK; "id:numeric" and "title:short" no longer do.
JUNK_FLAG_REASONS = frozenset({"title:empty", "title:journal"})
HIGH_IMPACT_EDGES = 25  # > this many affected citation edges -> human queue
ROUTE_B_MIN_SCORE = 3.5  # matching.REVIEW_THRESHOLD
ROUTE_B_STATES = ("legacy_owned", "external_owned", "legacy_external_owned", "legacy_stub", "s2_stub", "pipeline")
TEXT_LINES = 15
ABSTRACT_CHARS = 600
PAYLOAD_TITLE_CHARS = 100
PAYLOAD_AUTHORS = 3
TOP_IMPACT = 50

GENERIC_TITLES = frozenset({
    "introduction", "editorial", "preface", "foreword", "conclusion", "conclusions",
    "abstract", "references", "appendix", "index", "contents", "erratum", "corrigendum",
    "commentary", "comment", "reply", "response", "discussion", "overview", "summary",
    "book review", "review", "letter", "news", "front matter", "back matter",
    "introduction to the special issue", "guest editorial", "editorial introduction",
})
JOURNAL_TITLES = frozenset({
    "nature", "science", "econometrica", "pnas", "plos one", "the lancet", "lancet",
    "american economic review", "quarterly journal of economics", "journal of political economy",
    "review of economic studies", "physical review letters", "physical review e",
    "nature climate change", "nature energy", "science advances", "nature communications",
})
_VERSION_TOKENS = re.compile(r"\b(chapter|edition|ed|working paper|discussion paper|preprint|arxiv|ssrn|nber|draft|revised|forthcoming)\b", re.I)
_ROMAN = {"i": 1, "ii": 2, "iii": 3, "iv": 4, "v": 5, "vi": 6, "vii": 7, "viii": 8, "ix": 9, "x": 10}
_ORDINAL = {"first": 1, "second": 2, "third": 3, "fourth": 4, "fifth": 5, "sixth": 6, "seventh": 7, "eighth": 8, "ninth": 9, "tenth": 10}
_VOLUME_NUM = re.compile(r"\b(vol|volume|part|pt|band|book|tome|edition|ed)\b\.?\s*([0-9]+|[ivx]+)\b", re.I)
_EDITION_ORD = re.compile(r"\b([0-9]+)(?:st|nd|rd|th)\s+(edition|ed)\b|\b(" + "|".join(_ORDINAL) + r")\s+(edition|ed|volume|part)\b", re.I)
_VOLUME_KIND = {"vol": "vol", "volume": "vol", "book": "vol", "tome": "vol", "band": "vol", "part": "part", "pt": "part", "edition": "ed", "ed": "ed"}
_HANDLE = re.compile(r"^p\d{2,}$")
_DECISION = re.compile(
    r"^@@(?P<handle>[^@\s]+)@@ \[(?P<decision>same|different|unsure)\](?: \[(?P<detail>[a-z]+)\])?$"
)
_TRAILER = re.compile(r"^DONE\b.*$", re.I)
SAME_CONFIDENCES = ("exact", "probable")
DIFFERENT_REASONS = ("title", "author", "year", "doi", "junk", "content", "volume")


# ---------------------------------------------------------------------------
# Small helpers (read-only DB access)
# ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _tables(con: Any) -> set[str]:
    return {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}


def _columns(con: Any, table: str) -> set[str]:
    return {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]).fetchall()}


def _authors_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                return clean_authors(json.loads(text))
            except ValueError:
                pass
        return clean_authors([part for part in text.split("; ") if part.strip()])
    return clean_authors(list(value))


def _pair_id(a: str, b: str) -> str:
    return a + "|" + b


def _publication_records(con: Any, states: Sequence[str] | None) -> list[dict[str, Any]]:
    cols = _columns(con, "publications")
    extra = ", ".join(c if c in cols else f"NULL AS {c}" for c in ("abstract", "venue"))
    sql = f"SELECT publication_id, title, authors, year, state, {extra} FROM publications"
    params: list[Any] = []
    if states:
        sql += f" WHERE state IN ({','.join('?' * len(states))})"
        params = list(states)
    ids: dict[str, dict[str, str]] = {}
    if "publication_identifiers" in _tables(con):
        for pid, scheme, value in con.execute("SELECT publication_id, scheme, value FROM publication_identifiers WHERE scheme IN ('doi','arxiv','s2')").fetchall():
            ids.setdefault(pid, {}).setdefault(scheme, value)
    records = []
    for pid, title, authors, year, state, abstract, venue in con.execute(sql + " ORDER BY publication_id", params).fetchall():
        found = ids.get(pid, {})
        records.append({
            "target_id": pid, "title": _text(title), "authors": _authors_list(authors), "year": year,
            "doi": found.get("doi"), "arxiv": found.get("arxiv"), "s2_paper_id": found.get("s2"), "state": state, "abstract": abstract, "venue": venue,
        })
    return records


def _known_pairs(con: Any, tables: set[str]) -> set[frozenset[str]]:
    known: set[frozenset[str]] = set()
    if "publication_relations" in tables:
        where = " WHERE status = 'accepted'" if "status" in _columns(con, "publication_relations") else ""
        for a, b in con.execute("SELECT publication_id, related_publication_id FROM publication_relations" + where).fetchall():
            known.add(frozenset((a, b)))
    if "identity_reviews" in tables:
        cols = _columns(con, "identity_reviews")
        if {"pair_id", "decision", "status"} <= cols:  # a decided route-B pair (unsure stays a candidate)
            for (pair_id,) in con.execute(
                "SELECT pair_id FROM identity_reviews WHERE status = 'accepted' AND decision IN ('same', 'different') AND pair_id LIKE 'pub:%|pub:%'"
            ).fetchall():
                left, right = pair_id.split("|", 1)
                known.add(frozenset((left[4:], right[4:])))
    return known


def route_b_pairs(con: Any, *, states: Sequence[str] | None = ROUTE_B_STATES, recheck: bool = False) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Missed duplicates among publications (unordered, self excluded, emitted once)."""
    tables = _tables(con)
    if not {"publication_identifiers", "publication_keys"} <= tables:
        return []
    records = _publication_records(con, states)
    if not records:
        return []
    allowed = {r["target_id"] for r in records}
    index = TargetIndex(t for t in fetch_corpus_targets(con, records) if t["target_id"] in allowed)
    by_id = {r["target_id"]: r for r in records}
    known = set() if recheck else _known_pairs(con, tables)
    out: list[tuple[dict[str, Any], dict[str, Any]]] = []
    seen: set[tuple[str, str]] = set()
    for record in records:
        for candidate in generate_candidates(record, index, min_score=ROUTE_B_MIN_SCORE):
            other = candidate["target_id"]
            if other == record["target_id"]:
                continue
            pair = tuple(sorted((record["target_id"], other)))
            if pair in seen or frozenset(pair) in known:
                continue
            seen.add(pair)  # type: ignore[arg-type]
            out.append((by_id[pair[0]], by_id[pair[1]]))
    return out


def publication_side(record: Mapping[str, Any]) -> dict[str, Any]:
    """A pair side from a publication record (``_publication_records`` shape)."""
    pid = record["target_id"]
    return {
        "key": "pub:" + pid, "kind": "publication", "publication_id": pid, "local_id": pid,
        "title": record["title"], "authors": list(record["authors"]), "year": year_value(record.get("year")),
        "doi": normalize_doi(record.get("doi")), "arxiv": normalize_arxiv(record.get("arxiv")),
        "s2_paper_id": record.get("s2_paper_id"), "type": _text(record.get("state")), "journal": _text(record.get("venue")),
        "abstract": _text(record.get("abstract")), "raw_text": "",
    }


def publication_edges(con: Any, publication_ids: Iterable[str]) -> dict[str, int]:
    """Accepted reference links per publication (the citation edges a decision affects)."""
    ids = sorted(set(publication_ids))
    if not ids or "reference_links" not in _tables(con):
        return {}
    out: dict[str, int] = {}
    for start in range(0, len(ids), 400):
        chunk = ids[start:start + 400]
        out.update(dict(con.execute(
            f"SELECT publication_id, COUNT(*) FROM reference_links WHERE status = 'accepted' AND publication_id IN ({','.join('?' * len(chunk))}) GROUP BY publication_id",
            chunk).fetchall()))
    return out


# ---------------------------------------------------------------------------
# Features, flags, bands
# ---------------------------------------------------------------------------


def _full_name(author: str) -> str:
    return normalize_title(fold(author))


def _first_author_eq(a: Sequence[str], b: Sequence[str]) -> str | None:
    """'full' | 'family' | 'no' | None (one side has no author)."""
    if not a or not b:
        return None
    if _full_name(a[0]) and _full_name(a[0]) == _full_name(b[0]):
        return "full"
    if set(author_keys([a[0]])) & set(author_keys([b[0]])):
        return "family"
    return "no"


def volume_numbers(title: str) -> dict[str, int]:
    """Volume / part / edition numbers printed in a title, e.g. {'vol': 2}."""
    found: dict[str, int] = {}
    text = fold(title)
    for kind, number in _VOLUME_NUM.findall(text):
        number = number.lower()
        value = int(number) if number.isdigit() else _ROMAN.get(number)
        if value is not None:
            found.setdefault(_VOLUME_KIND[kind.lower()], value)
    for digits, _kind, word, kind2 in _EDITION_ORD.findall(text):
        kind = _VOLUME_KIND.get((kind2 or _kind).lower(), "ed")
        found.setdefault(kind, int(digits) if digits else _ORDINAL[word.lower()])
    return found


def is_generic_title(title: str) -> bool:
    return normalize_title(title) in GENERIC_TITLES


def junk_reasons(side: Mapping[str, Any]) -> list[str]:
    """Reasons a record looks like junk: numeric id, empty/journal-name/very short title, year 0."""
    reasons = []
    local = _text(side.get("local_id"))
    if local and re.fullmatch(r"\d+", local):
        reasons.append("id:numeric")
    title = normalize_title(side.get("title"))
    if not title:
        reasons.append("title:empty")
    elif title in JOURNAL_TITLES or (side.get("journal") and title == normalize_title(side.get("journal"))):
        reasons.append("title:journal")
    elif len(title.split()) < 3 and title not in GENERIC_TITLES:
        reasons.append("title:short")
    if _text(side.get("year")) in {"0", "0000"}:
        reasons.append("year:0")
    return reasons


def _version_evidence(a: Mapping[str, Any], b: Mapping[str, Any], key_eq: bool) -> bool:
    if key_eq or a.get("arxiv") or b.get("arxiv"):
        return True
    blob = " ".join(_text(s.get(f)) for s in (a, b) for f in ("title", "type", "journal"))
    return bool(_VERSION_TOKENS.search(blob))


def _excerpt(side: Mapping[str, Any]) -> dict[str, str] | None:
    raw = _text(side.get("raw_text"))
    abstract = _text(side.get("abstract"))
    if not raw and not abstract:
        return None
    lines = [line.strip() for line in raw.splitlines() if line.strip()][:TEXT_LINES]
    return {"lines": "\n".join(lines), "abstract": abstract[:ABSTRACT_CHARS]}


_EVIDENCE_KEYS = ("cite_overlap", "cited_title_votes", "edges", "data")


def features(a: Mapping[str, Any], b: Mapping[str, Any], evidence: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Server-computed evidence for one pair (A vs B); reuses matching.score_pair."""
    score, signals, details = score_pair(a, b)
    sim = float(details["title_similarity"])
    key_a, key_b = title_key(a.get("title")), title_key(b.get("title"))
    key_eq = bool(key_a) and key_a == key_b
    shorter, longer = sorted((key_a, key_b), key=len)
    prefix = len(shorter) >= PREFIX_MIN_KEY and longer.startswith(shorter)
    year_gap = details["year_diff"]
    doi_a, doi_b = normalize_doi(a.get("doi")), normalize_doi(b.get("doi"))
    ax_a, ax_b = normalize_arxiv(a.get("arxiv")), normalize_arxiv(b.get("arxiv"))
    out: dict[str, Any] = {
        "score": score, "signals": signals, "title_sim": round(sim, 3), "title_band": title_sim_band(sim),
        "title_key_eq": key_eq, "title_prefix": prefix,
        "first_author_eq": _first_author_eq(a.get("authors") or [], b.get("authors") or []),
        "author_overlap": details["author_jaccard"], "year_gap": year_gap,
        "doi_eq": bool(doi_a and doi_a == doi_b), "doi_conflict": bool(doi_a and doi_b and doi_a != doi_b),
        "arxiv_eq": bool(ax_a and ax_a == ax_b),
        "version_evidence": _version_evidence(a, b, key_eq),
        "volume_a": volume_numbers(_text(a.get("title"))), "volume_b": volume_numbers(_text(b.get("title"))),
        "junk_a": junk_reasons(a), "junk_b": junk_reasons(b),
        "generic": is_generic_title(_text(a.get("title"))) or is_generic_title(_text(b.get("title"))),
        "cite_overlap": None, "cited_title_votes": None, "edges": 0, "data": {},
        "text_a": _excerpt(a), "text_b": _excerpt(b),
    }
    if evidence:
        out.update({k: v for k, v in evidence.items() if k in _EVIDENCE_KEYS})
        extra = {k: v for k, v in evidence.items() if k not in _EVIDENCE_KEYS}
        if extra:  # pass-through (legacy P0c alias_origin / pre / doi_owner ...); read via f["extra"]
            out["extra"] = extra
    return out


def _titled(f: Mapping[str, Any]) -> bool:
    """Both titles non-empty. An empty title is never a title contradiction or AUTO_DIFFERENT (P2)."""
    return "title:empty" not in f["junk_a"] and "title:empty" not in f["junk_b"]


def _strict_junk(reasons: Sequence[str]) -> bool:
    return any(reason in JUNK_FLAG_REASONS for reason in reasons)


def _same_author_and_year(f: Mapping[str, Any]) -> bool:
    """Guard against AUTO_DIFFERENT: same first author (full or family) and same year (translations, same-author works)."""
    return f["first_author_eq"] in ("full", "family") and f["year_gap"] == 0


def flags(f: Mapping[str, Any]) -> list[str]:
    """Hard contradiction flags (and the generic-title review flag)."""
    out = []
    title_bad = _titled(f) and f["title_sim"] < C_TITLE_SIM and not f["title_prefix"]
    if title_bad:
        out.append(C_TITLE)
    # P2: a first-author mismatch is a contradiction only when no other author is shared.
    if f["first_author_eq"] == "no" and not f["author_overlap"]:
        out.append(C_AUTHOR)
    if f["year_gap"] is not None and f["year_gap"] > C_YEAR_GAP and not f["version_evidence"]:
        out.append(C_YEAR)
    if f["doi_conflict"]:
        out.append(C_DOI)
    extra = f.get("extra") or {}
    # P0c: a shared DOI listed in the DOI-ownership evidence is contaminated for the non-owner side.
    if f["doi_eq"] and (title_bad or f["first_author_eq"] == "no" or extra.get("doi_listed") or extra.get("doi_owner")):
        out.append(C_DOI_SUSPECT)
    # P2: only empty or journal-name titles count as junk; numeric ids and short titles do not.
    if _strict_junk(f["junk_a"]) or _strict_junk(f["junk_b"]):
        out.append(C_JUNK)
    va, vb = f["volume_a"], f["volume_b"]
    if any(va[k] != vb[k] for k in set(va) & set(vb)) or (bool(va) != bool(vb) and f["title_sim"] >= C_TITLE_SIM and not f["title_key_eq"]):
        out.append(C_VOLUME)
    if f["generic"]:
        out.append(GENERIC)
    return out


def band(f: Mapping[str, Any], fl: Sequence[str]) -> tuple[str, str | None]:
    """(band, confidence) per plan §2b; confidence only for AUTO_SAME."""
    flagset = set(fl)
    gap = f["year_gap"]
    sim = f["title_sim"]
    if not flagset:
        if (f["title_key_eq"] and (gap is None or gap <= AUTO_SAME_KEY_YEAR_GAP)) or (
            sim >= AUTO_SAME_SIM and f["first_author_eq"] == "full" and (gap is None or gap <= AUTO_SAME_SIM_YEAR_GAP)
        ):
            return "AUTO_SAME", "exact" if (f["doi_eq"] or f["arxiv_eq"]) else "probable"
        # P2: family-name first author (e.g. same surname, other initials) only with the same year.
        if sim >= AUTO_SAME_SIM and f["first_author_eq"] == "family" and gap == AUTO_SAME_FAMILY_YEAR_GAP:
            return "AUTO_SAME", "probable"
        return "REVIEW", None
    if flagset & FORCE_REVIEW_FLAGS:
        return "REVIEW", None
    # P2 AUTO_DIFFERENT: low title similarity with a title contradiction (C_TITLE alone or with a second
    # flag), or a strict junk canonical title; never for an empty title, never under the same-author-and-year guard.
    contradiction = C_TITLE in flagset or _strict_junk(f["junk_b"])
    if sim < AUTO_DIFFERENT_SIM and _titled(f) and contradiction and not _same_author_and_year(f):
        return "AUTO_DIFFERENT", None
    return "REVIEW", None


def high_impact(f: Mapping[str, Any], fl: Sequence[str]) -> list[str]:
    """Reasons a pair's decision matters enough for a human: many citation edges, legacy text/section data, junk flag."""
    reasons = []
    if f["edges"] > HIGH_IMPACT_EDGES:
        reasons.append("edges")
    if f["data"]:
        reasons.append("data")
    if C_JUNK in fl:
        reasons.append("junk")
    return reasons


def queue_for(bnd: str, impact: Sequence[str]) -> str:
    """Queue per P2 (tuned 2026-11-09 after IR1): AUTO_SAME is always auto; AUTO_DIFFERENT is human only
    for edges/data impact; REVIEW always goes to the LLM first (high-impact REVIEW pairs escalate later)."""
    if bnd == "AUTO_DIFFERENT":
        return "human" if set(impact) & {"edges", "data"} else "auto"
    if bnd == "REVIEW":
        return "llm"
    return "auto"


def assess(a: Mapping[str, Any], b: Mapping[str, Any], evidence: Mapping[str, Any] | None = None, **meta: Any) -> dict[str, Any]:
    """Features + flags + band + queue for one pair (A = archived/left, B = canonical/right).

    ``evidence`` (cite_overlap, cited_title_votes, edges, data) is supplied by the caller.
    ``escalate_if_not_same``: REVIEW with high impact; a human sees these only when the LLM says different/unsure.
    """
    f = features(a, b, evidence)
    fl = flags(f)
    bnd, confidence = band(f, fl)
    impact = high_impact(f, fl)
    return {
        "pair_id": _pair_id(a["key"], b["key"]), "a": dict(a), "b": dict(b), "routes": [meta.get("route")] if meta.get("route") else [],
        "prior": meta.get("prior"), "features": f, "flags": fl, "band": bnd, "confidence": confidence,
        "high_impact": impact, "queue": queue_for(bnd, impact),
        "escalate_if_not_same": bnd == "REVIEW" and bool(impact),
    }


def duplicate_candidates(
    con: Any, *, recheck: bool = False,
    side_hook: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    evidence_hook: Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Route B: assessed missed-duplicate pairs among publications.

    ``side_hook`` may enrich a side (e.g. legacy text); ``evidence_hook`` may add
    evidence. Default evidence: accepted reference links on both sides.
    """
    raw = route_b_pairs(con, recheck=recheck)
    edges = publication_edges(con, [r["target_id"] for pair in raw for r in pair])
    out = []
    for left, right in raw:
        a, b = publication_side(left), publication_side(right)
        if side_hook:
            a, b = side_hook(a), side_hook(b)
        evidence = {"edges": edges.get(left["target_id"], 0) + edges.get(right["target_id"], 0)}
        if evidence_hook:
            evidence.update(evidence_hook(a, b))
        out.append(assess(a, b, evidence, route="B"))
    return sorted(out, key=lambda p: p["pair_id"])


# ---------------------------------------------------------------------------
# Worker payload
# ---------------------------------------------------------------------------


def _short(text: str, limit: int) -> str:
    text = fold(text).replace('"', "'")
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _side_line(side: Mapping[str, Any]) -> str:
    authors = side.get("authors") or []
    families = [ (sorted(author_lastname_set([x])) or [_full_name(x)])[0].title() for x in authors[:PAYLOAD_AUTHORS]]
    more = f"+{len(authors) - PAYLOAD_AUTHORS}" if len(authors) > PAYLOAD_AUTHORS else ""
    ident = f"doi:{side['doi']}" if side.get("doi") else (f"arxiv:{side['arxiv']}" if side.get("arxiv") else "doi:-")
    return f"\"{_short(_text(side.get('title')), PAYLOAD_TITLE_CHARS)}\" | {','.join(families) or '-'}{more} | {side.get('year') or '-'} | {ident}"


def _with_sides(pair: Mapping[str, Any]) -> Mapping[str, Any]:
    """Pair sides must be dicts (``collect_candidates`` items and assess() output both are)."""
    if isinstance(pair.get("a"), Mapping):
        return pair
    raise ValueError("pair sides must be dicts (use collect_candidates items)")


def _p0c_tokens(f: Mapping[str, Any]) -> str:
    """Short P0c evidence tokens: ``origin:M/C`` (first/last alias writer, archive side) and ``doiown:A``."""
    extra = f.get("extra") or {}
    out = ""
    origin = (extra.get("alias_origin") or {}).get("a")
    if origin:
        out += f" origin:{origin['first']}/{origin['last']}"
    if extra.get("doi_listed"):
        out += " doiown:" + {"a": "A", "b": "B"}.get(extra.get("doi_owner"), "?")
    return out


def pair_block(handle: str, pair: Mapping[str, Any], *, with_text: bool = True) -> str:
    """One compact block for one pair (handle ``p07`` -> ``@@p07@@``)."""
    f = pair["features"]
    pair = _with_sides(pair)
    fa = {"full": "=", "family": "~", "no": "!", None: "?"}[f["first_author_eq"]]
    yr = "?" if f["year_gap"] is None else str(f["year_gap"])
    cites = "-" if f["cite_overlap"] is None else f"{f['cite_overlap']:.2f}"
    votes = f["cited_title_votes"] or {}
    line = (
        f"@@{handle}@@ A: {_side_line(pair['a'])} || B: {_side_line(pair['b'])} || "
        f"sim {f['title_sim']:.2f} fa{fa} yr{yr} flags:{','.join(pair['flags']) or '-'} cites_j {cites} "
        f"votes A{votes.get('a', 0)}/B{votes.get('b', 0)}{_p0c_tokens(f)}"
    )
    lines = [line]
    if with_text:
        for name in ("a", "b"):
            excerpt = f.get("text_" + name)
            if excerpt:
                if excerpt["abstract"]:
                    lines.append(f"  {name.upper()} abstract: {excerpt['abstract']}")
                if excerpt["lines"]:
                    lines.append(f"  {name.upper()} text: " + " / ".join(excerpt["lines"].splitlines()))
    return "\n".join(lines)


def build_payload(pairs: Sequence[Mapping[str, Any]], *, with_text: bool = True) -> tuple[str, dict[str, str]]:
    """Payload text for review pairs plus the ``handle -> pair_id`` map (no other ids)."""
    width = max(2, len(str(len(pairs))))
    handles: dict[str, str] = {}
    blocks = []
    for number, pair in enumerate(pairs, 1):
        handle = f"p{number:0{width}d}"
        handles[handle] = pair["pair_id"]
        blocks.append(pair_block(handle, pair, with_text=with_text))
    return "\n".join(blocks), handles


# ---------------------------------------------------------------------------
# Decision lines
# ---------------------------------------------------------------------------


def parse_decision_lines(content: str) -> list[tuple[int, str]]:
    """Non-blank lines; a trailing ``DONE`` is dropped."""
    lines = []
    for number, raw in enumerate(str(content or "").splitlines(), 1):
        line = raw.strip()
        if line and not _TRAILER.match(line):
            lines.append((number, line))
    return lines


def validate_decisions(
    content: str,
    offered: Mapping[str, Mapping[str, Any]],
    *,
    require_coverage: bool = True,
) -> tuple[dict[str, dict[str, Any]], list[Diagnostic]]:
    """Validate worker decision lines against the offered ``handle -> pair`` set.

    Returns ``(decisions, rejections)``; scores/flags come from the stored pair,
    never from worker text. ``[same]`` on a C_JUNK pair becomes ``unsure``.
    """
    decisions: dict[str, dict[str, Any]] = {}
    rejections: list[Diagnostic] = []
    for number, line in parse_decision_lines(content):
        match = _DECISION.match(line)
        if match is None:
            rejections.append(Diagnostic("malformed_identity_decision", "A line is @@pNN@@ [same] [exact|probable], @@pNN@@ [different] [<reason>] or @@pNN@@ [unsure].", units=(f"decision line {number}",), received=line))
            continue
        handle, decision, detail = match.group("handle"), match.group("decision"), match.group("detail")
        if handle not in offered:
            rejections.append(Diagnostic("unknown_pair", "This pair handle was not offered in this task.", handle=handle, units=(handle,), received=line))
            continue
        allowed = {"same": SAME_CONFIDENCES, "different": DIFFERENT_REASONS, "unsure": ()}[decision]
        if (allowed and detail not in allowed) or (not allowed and detail):
            expected = "|".join(allowed) if allowed else "nothing"
            rejections.append(Diagnostic("invalid_identity_detail", f"[{decision}] takes [{expected}].", handle=handle, units=(handle,), received=line))
            continue
        if handle in decisions:
            rejections.append(Diagnostic("duplicate_identity_decision", "Submit exactly one line per pair handle.", handle=handle, units=(handle,)))
            continue
        pair = offered[handle]
        note = None
        if decision == "same" and C_JUNK in (pair.get("flags") or ()):
            decision, detail, note = "unsure", None, "same_on_junk"
        decisions[handle] = {
            "handle": handle, "pair_id": pair.get("pair_id"), "decision": decision,
            "confidence": detail if decision == "same" else None,
            "reason": detail if decision == "different" else None,
            "note": note, "score": (pair.get("features") or {}).get("score"), "flags": list(pair.get("flags") or ()),
        }
    missing = [h for h in offered if h not in decisions]
    if missing and require_coverage:
        rejections.append(Diagnostic("missing_identity_decision", "Submit one line for every offered pair handle.", units=tuple(missing)))
    return decisions, rejections


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------


def summarize(pairs: Sequence[Mapping[str, Any]], scope: str) -> dict[str, Any]:
    """Counts per band/queue/flag/route, top by impact, publications a split would create."""
    top = sorted(pairs, key=lambda p: (-p["features"]["edges"], p["pair_id"]))[:TOP_IMPACT]
    new_pubs = sorted({p["a"]["key"] for p in pairs if p["a"]["kind"] == "archive" and p["band"] == "AUTO_DIFFERENT"})
    possible = sorted({p["a"]["key"] for p in pairs if p["a"]["kind"] == "archive" and p["band"] == "REVIEW"} - set(new_pubs))
    report: dict[str, Any] = {
        "scope": scope, "pairs": len(pairs),
        "bands": dict(Counter(p["band"] for p in pairs)), "queues": dict(Counter(p["queue"] for p in pairs)),
        "flags": dict(Counter(f for p in pairs for f in p["flags"])), "routes": dict(Counter(r for p in pairs for r in p["routes"])),
        "high_impact": dict(Counter(r for p in pairs for r in p["high_impact"])),
        "escalate_if_not_same": sum(1 for p in pairs if p["escalate_if_not_same"]),
        "top_impact": [{"pair_id": p["pair_id"], "edges": p["features"]["edges"], "band": p["band"], "queue": p["queue"], "flags": p["flags"]} for p in top],
        "new_publications": new_pubs, "possible_new_publications": possible,
        "assessed": [{k: p[k] for k in ("pair_id", "routes", "band", "confidence", "queue", "flags", "high_impact", "escalate_if_not_same")} for p in pairs],
    }
    return report


def dry_run(con: Any, *, recheck: bool = False) -> dict[str, Any]:
    """Generic dry run (route B only); writes nothing. Returns the report incl. ``markdown``."""
    report = summarize(duplicate_candidates(con, recheck=recheck), "duplicates")
    report["markdown"] = render_markdown(report)
    return report


def render_markdown(report: Mapping[str, Any]) -> str:
    """Render a dry-run report (counts per band, queue, flag, route; top pairs by impact; new publications) as markdown."""
    out = [f"# Identity review dry run (scope `{report['scope']}`)", "", f"Pairs: {report['pairs']}. Nothing was written.", ""]
    for title, key in (("Bands", "bands"), ("Queues", "queues"), ("Flags", "flags"), ("Routes", "routes"), ("High impact reasons", "high_impact")):
        out += [f"## {title}", "", "| key | n |", "|---|---|"]
        out += [f"| {k} | {v} |" for k, v in sorted(report[key].items())] or ["| - | 0 |"]
        out.append("")
    out += [f"Escalate if not same (REVIEW with high impact; a human sees only LLM different/unsure): {report['escalate_if_not_same']}", ""]
    out += ["## Top by impact", "", "| pair | edges | band | queue | flags |", "|---|---|---|---|---|"]
    out += [f"| {r['pair_id']} | {r['edges']} | {r['band']} | {r['queue']} | {','.join(r['flags']) or '-'} |" for r in report["top_impact"]]
    out += ["", f"## New publications it would create ({len(report['new_publications'])} definite, {len(report['possible_new_publications'])} after review)", ""]
    out += [f"- {k}" for k in report["new_publications"]]
    if "confusion" in report:
        out += ["", "## P0b labels vs bands", "", "| label | " + " | ".join(BANDS) + " |", "|---|" + "---|" * len(BANDS)]
        for label, counts in report["confusion"].items():
            out.append(f"| {label} | " + " | ".join(str(counts.get(b, 0)) for b in BANDS) + " |")
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------------------
# Candidates for the workflow (collect_candidates)
# ---------------------------------------------------------------------------

ROUTES = ("A", "B", "C")
_REASON_BY_FLAG = (("C_TITLE", "title"), ("C_JUNK", "junk"), ("C_YEAR", "year"), ("C_AUTHOR", "author"), ("C_DOI", "doi"))
_SIDE_FIELDS = ("key", "kind", "title", "authors", "year", "doi", "arxiv", "type")


def _auto_decision(pair: Mapping[str, Any]) -> dict[str, Any] | None:
    """Decision record for an ``auto``-queue pair (AUTO_SAME / AUTO_DIFFERENT); None otherwise."""
    if pair["queue"] != "auto":
        return None
    if pair["band"] == "AUTO_SAME":
        decision, confidence, reason = "same", pair["confidence"] or "probable", None
    elif pair["band"] == "AUTO_DIFFERENT":
        decision, confidence = "different", None
        reason = next((r for f, r in _REASON_BY_FLAG if f in pair["flags"]), "title")
    else:
        return None
    return {
        "pair_id": pair["pair_id"], "a": pair["a"]["key"], "b": pair["b"]["key"], "route": pair["route"], "band": pair["band"],
        "decision": decision, "confidence": confidence, "reason": reason, "origin": "auto", "features": pair["features"],
    }


def _compact_side(side: Mapping[str, Any]) -> dict[str, Any]:
    """JSON-able side dict with what ``pair_block`` renders (a stored candidate can rebuild its payload)."""
    return {k: side.get(k) for k in _SIDE_FIELDS}


def decided_pairs(con: Any) -> set[str]:
    """Pair ids with an accepted ``same``/``different`` review (``unsure`` stays a candidate)."""
    if "identity_reviews" not in _tables(con):
        return set()
    return {r[0] for r in con.execute(
        "SELECT pair_id FROM identity_reviews WHERE status = 'accepted' AND decision IN ('same', 'different')").fetchall()}


def has_legacy_tables(con: Any) -> bool:
    return bool({"legacy_papers", "legacy_papers_archive"} & _tables(con))


def collect_candidates(
    con: Any, *, routes: Sequence[str] = ROUTES, include_decided: bool = False,
    legacy_options: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Assessed candidate pairs for the workflow (read-only connection).

    Route B (missed duplicates among publications) is generic; routes A/C (legacy alias re-verification) and
    the P0c evidence come from ``identity_review_legacy`` and only when the legacy tables exist. Each item:
    ``pair_id``, ``a``/``b`` (compact JSON-able side dicts with ``key``, title, authors, year, doi ...), ``route``, ``band``, ``features``, ``flags``,
    ``high_impact``, ``queue``, ``escalate_if_not_same`` and ``auto_decision`` (a decision record for the
    auto queue, else None). Pairs with an accepted same/different review are omitted unless ``include_decided``.
    """
    wanted = set(routes)
    if not wanted <= set(ROUTES):
        raise ValueError(f"routes must be a subset of {ROUTES}")
    if has_legacy_tables(con):
        from . import identity_review_legacy as legacy  # lazy: the legacy module imports this one

        scope = "all" if "B" in wanted and wanted & {"A", "C"} else "legacy_duplicates" if wanted == {"B"} else "legacy_aliases"
        raw = legacy.candidates(con, scope, **dict(legacy_options or {}))
    else:
        raw = duplicate_candidates(con) if "B" in wanted else []
    skip = set() if include_decided else decided_pairs(con)
    out = []
    for pair in raw:
        present = [r for r in pair["routes"] if r in wanted]
        if not present or pair["pair_id"] in skip:
            continue
        route = next(r for r in ("A", "C", "B") if r in present)
        item = {
            "pair_id": pair["pair_id"], "a": _compact_side(pair["a"]), "b": _compact_side(pair["b"]), "route": route, "routes": present,
            "band": pair["band"], "confidence": pair["confidence"], "flags": pair["flags"], "high_impact": pair["high_impact"],
            "queue": pair["queue"], "escalate_if_not_same": pair["escalate_if_not_same"], "prior": pair["prior"],
            "features": pair["features"],
        }
        auto = _auto_decision({**pair, "route": route})
        item["auto_decision"] = None if auto is None else {**auto, "features": item["features"]}
        out.append(item)
    return sorted(out, key=lambda p: p["pair_id"])


# ---------------------------------------------------------------------------
# Apply / undo (writer connection, one transaction; see CorpusStore wrappers)
# ---------------------------------------------------------------------------

COUNT_KEYS = ("relations", "reviews", "new_pubs", "identifiers_moved", "links_repointed", "links_flagged", "skipped_noop")
DECISIONS = ("same", "different", "unsure")
_RELATION_KIND = {("B", "same"): "same_work", ("B", "different"): "not_same_work"}
_last_ns = [0]


class DryRun(Exception):
    """Raised by ``apply_batch`` / ``undo_batch`` with ``dry_run=True``; the caller's transaction rolls back."""

    def __init__(self, result: dict[str, Any]) -> None:
        super().__init__("dry run")
        self.result = result


def _counts() -> dict[str, int]:
    return {**dict.fromkeys(COUNT_KEYS, 0), "identifiers_added": 0, "skipped_conflict": 0, "pending_human": 0, "human_flags": 0}


def _history_id() -> str:
    """Monotonic within the process, so a batch's history can be replayed backwards in insertion order."""
    _last_ns[0] = max(time.time_ns(), _last_ns[0] + 1)
    return f"idh_{_last_ns[0]:020d}_{uuid.uuid4().hex[:6]}"


def route_of(pair_id: str) -> str:
    left, _, right = pair_id.partition("|")
    return "B" if left.startswith("pub:") and right.startswith("pub:") else "A"


def resolve_publication(con: Any, key: str) -> str | None:
    """Publication that currently stands for a pair-side key (``pub:`` id, ``live:`` legacy pub, ``arch:`` legacy-id owner)."""
    kind, _, local = key.partition(":")
    if kind == "pub":
        row = con.execute("SELECT publication_id FROM publications WHERE publication_id = ?", [local]).fetchone()
    elif kind == "live":
        row = con.execute("SELECT publication_id FROM publications WHERE publication_id = ?", ["legacy_pub_" + local]).fetchone()
    elif kind == "arch":
        row = con.execute("SELECT publication_id FROM publication_identifiers WHERE scheme = 'legacy_id' AND value = ?", [local]).fetchone()
    else:
        row = None
    return row[0] if row else None


def write_history(con: Any, publication_id: str, scheme: str, value: str, action: str, batch_id: str) -> None:
    """Append one row to `identifier_history` recording an identifier change (used for undo)."""
    con.execute(
        "INSERT INTO identifier_history(history_id, publication_id, scheme, value, action, batch_id) VALUES (?, ?, ?, ?, ?, ?)",
        [_history_id(), publication_id, scheme, value, action, batch_id])


def identifier_owner(con: Any, scheme: str, value: str) -> str | None:
    row = con.execute("SELECT publication_id FROM publication_identifiers WHERE scheme = ? AND value = ?", [scheme, value]).fetchone()
    return row[0] if row else None


def add_identifier(con: Any, publication_id: str, scheme: str, value: str, batch_id: str, *, source: str = "identity_review",
                   provenance: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Insert an identifier row for the publication plus a history row; returns the record
    `{scheme, value, action: "add", to}`."""
    con.execute(
        "INSERT INTO publication_identifiers(publication_id, scheme, value, source, provenance) VALUES (?, ?, ?, ?, CAST(? AS JSON))",
        [publication_id, scheme, value, source, _json(dict(provenance or {"kind": "identity_review", "batch_id": batch_id}))])
    write_history(con, publication_id, scheme, value, "add", batch_id)
    return {"scheme": scheme, "value": value, "action": "add", "to": publication_id}


def move_identifier(con: Any, source_pub: str, target_pub: str, scheme: str, value: str, batch_id: str) -> dict[str, Any]:
    """Delete + insert with history rows; the old source/provenance is kept in the returned record for undo."""
    old = con.execute(
        "SELECT source, CAST(provenance AS VARCHAR) FROM publication_identifiers WHERE publication_id = ? AND scheme = ? AND value = ?",
        [source_pub, scheme, value]).fetchone() or (None, None)
    con.execute("DELETE FROM publication_identifiers WHERE publication_id = ? AND scheme = ? AND value = ?", [source_pub, scheme, value])
    write_history(con, source_pub, scheme, value, "remove", batch_id)
    con.execute(
        "INSERT INTO publication_identifiers(publication_id, scheme, value, source, provenance) VALUES (?, ?, ?, ?, CAST(? AS JSON))",
        [target_pub, scheme, value, old[0], _json({"kind": "identity_review", "batch_id": batch_id, "moved_from": source_pub})])
    write_history(con, target_pub, scheme, value, "add", batch_id)
    return {"scheme": scheme, "value": value, "action": "move", "from": source_pub, "to": target_pub,
            "source": old[0], "provenance": json.loads(old[1]) if old[1] else None}


def _normalize_decision(raw: Mapping[str, Any]) -> dict[str, Any]:
    d = dict(raw)
    for side in ("a", "b"):  # accept side dicts (from a stored candidate) as well as keys
        if isinstance(d.get(side), Mapping):
            d[side] = d[side]["key"]
    pair_id = d.get("pair_id")
    if not pair_id or "|" not in pair_id:
        raise ValueError(f"decision needs a pair_id 'a|b': {pair_id!r}")
    left, right = pair_id.split("|", 1)
    d.setdefault("a", left)
    d.setdefault("b", right)
    d["route"] = d.get("route") or route_of(pair_id)
    if d["route"] not in ROUTES:
        raise ValueError(f"unknown route {d['route']!r}")
    if d.get("decision") not in DECISIONS:
        raise ValueError(f"decision must be one of {DECISIONS}: {d.get('decision')!r}")
    d.setdefault("origin", "manual")
    d.setdefault("features", {})
    return d


def _supersede_relations(con: Any, where: str, params: list[Any]) -> int:
    ids = [r[0] for r in con.execute(f"SELECT relation_id FROM publication_relations WHERE status = 'accepted' AND {where}", params).fetchall()]
    for rid in ids:
        con.execute("UPDATE publication_relations SET status = 'superseded', accepted_key = NULL WHERE relation_id = ?", [rid])
    return len(ids)


def _write_relation(con: Any, first: str, second: str, kind: str, batch_id: str, d: Mapping[str, Any], supersedes: str | None) -> bool:
    key = f"{first}|{second}|{kind}"
    if con.execute("SELECT 1 FROM publication_relations WHERE accepted_key = ?", [key]).fetchone():
        return False  # the same accepted relation already stands (e.g. written for another pair)
    prov = {"kind": "identity_review", "pair_id": d["pair_id"], "decision": d["decision"], "route": d["route"], "band": d.get("band"), "reason": d.get("reason")}
    n = con.execute("SELECT COUNT(*) FROM publication_relations WHERE publication_id = ? AND related_publication_id = ? AND kind = ? AND batch_id = ?",
                    [first, second, kind, batch_id]).fetchone()[0]
    con.execute(
        """INSERT INTO publication_relations(publication_id, related_publication_id, kind, batch_id, provenance, relation_id,
                                             status, supersedes, origin, confidence, accepted_key)
           VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, 'accepted', ?, ?, ?, ?)""",
        [first, second, kind, batch_id, _json(prov), _id("rel", first, second, kind, batch_id, str(n)), supersedes, d.get("origin"), d.get("confidence"), key])
    return True


def _ensure_batch(con: Any, batch_id: str) -> None:
    row = con.execute("SELECT kind, state FROM link_batches WHERE batch_id = ?", [batch_id]).fetchone()
    if row is None:
        con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES (?, 'identity_review', NULL)", [batch_id])
    elif row[0] != "identity_review":
        raise ValueError(f"batch {batch_id} exists and is not an identity_review batch")
    elif row[1] != "committed":
        con.execute("UPDATE link_batches SET state = 'committed' WHERE batch_id = ?", [batch_id])


def _stored_details(d: Mapping[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
    features = {k: v for k, v in (d.get("features") or {}).items() if k not in ("text_a", "text_b")}
    return {"route": d["route"], "band": d.get("band"), "features": features, **extra}


def apply_batch(con: Any, decisions: Sequence[Mapping[str, Any]], *, batch_id: str, dry_run: bool = False) -> dict[str, Any]:
    """Apply decision records inside the caller's writer transaction; returns counts per kind.

    Every decision writes one ``identity_reviews`` row (an accepted row with the same (pair_id, decision) is a
    no-op). same/different on route B -> ``same_work`` / ``not_same_work``; on routes A/C -> a
    ``legacy_alias_reviewed`` relation (only when both sides resolve to distinct publications), and a
    different decision also runs ``identity_review_legacy.materialize_different``. unsure -> a review row only
    (``details.status = 'pending_human'``). ``dry_run`` raises ``DryRun(result)`` after the work, for the caller to roll back.
    """
    if not batch_id:
        raise ValueError("batch_id is required")
    records = [_normalize_decision(d) for d in decisions]
    if len({d["pair_id"] for d in records}) != len(records):
        raise ValueError("a batch holds one decision per pair_id")
    counts = _counts()
    _ensure_batch(con, batch_id)
    for d in records:
        pair_id, decision = d["pair_id"], d["decision"]
        prior = con.execute(
            "SELECT review_id, decision, CAST(details AS VARCHAR) FROM identity_reviews WHERE pair_id = ? AND status = 'accepted'", [pair_id]).fetchone()
        if prior and prior[1] == decision:
            counts["skipped_noop"] += 1
            continue
        if prior and prior[1] == "different" and (json.loads(prior[2] or "{}").get("new_pub")):
            counts["skipped_conflict"] += 1  # a materialized split must be undone first
            continue
        if prior:
            con.execute("UPDATE identity_reviews SET status = 'superseded' WHERE review_id = ?", [prior[0]])
            _supersede_relations(con, "json_extract_string(provenance, '$.pair_id') = ?", [pair_id])
        extra: dict[str, Any] = {}
        if decision == "unsure":
            extra["status"] = "pending_human"
            counts["pending_human"] += 1
        elif decision == "different" and d["route"] in ("A", "C"):
            from . import identity_review_legacy as legacy  # lazy: the legacy module imports this one

            moved = legacy.materialize_different(con, d, batch_id)
            extra.update(moved)
            counts["new_pubs"] += int(bool(moved.get("new_pub_created")))
            counts["identifiers_moved"] += sum(1 for i in moved.get("identifiers", []) if i["action"] == "move")
            counts["identifiers_added"] += sum(1 for i in moved.get("identifiers", []) if i["action"] == "add")
            counts["links_repointed"] += len(moved.get("links_repointed", []))
            counts["links_flagged"] += len(moved.get("links_flagged", []))
            counts["human_flags"] += len(moved.get("human_flags", []))
        if decision != "unsure":
            kind = _RELATION_KIND.get((d["route"], decision)) or "legacy_alias_reviewed"
            first, second = resolve_publication(con, d["a"]), resolve_publication(con, d["b"])
            if first and second and first != second and _write_relation(con, first, second, kind, batch_id, d, None):
                counts["relations"] += 1
        n = con.execute("SELECT COUNT(*) FROM identity_reviews WHERE pair_id = ? AND decision = ? AND batch_id = ?", [pair_id, decision, batch_id]).fetchone()[0]
        con.execute(
            """INSERT INTO identity_reviews(review_id, pair_id, a, b, band, decision, confidence, reason, origin, batch_id, status, supersedes, details)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'accepted', ?, CAST(? AS JSON))""",
            [_id("idrev", pair_id, decision, batch_id, str(n)), pair_id, d["a"], d["b"], d.get("band"), decision, d.get("confidence"),
             d.get("reason"), d["origin"], batch_id, prior[0] if prior else None, _json(_stored_details(d, extra))])
        counts["reviews"] += 1
    con.execute("UPDATE link_batches SET counts = CAST(? AS JSON) WHERE batch_id = ?", [_json(counts), batch_id])
    assert_link_invariants(con)
    result = {**counts, "batch_id": batch_id, "dry_run": dry_run}
    if dry_run:
        raise DryRun(result)
    return result


def _undo_batch_id(batch_id: str) -> str:
    return batch_id + ":undo"


def undo_batch(con: Any, batch_id: str, *, dry_run: bool = False) -> dict[str, Any]:
    """Supersede everything ``apply_batch`` wrote for ``batch_id`` (relations, reviews, links, identifiers, new pubs).

    Re-pointed / re-matched links are reverted by new accepted rows that supersede them (batch ``<id>:undo``),
    identifier history is replayed backwards, new publications become state ``retired`` (never deleted). Undoing an
    undone batch is a no-op; ``apply_batch`` with the same batch id re-applies it.
    """
    row = con.execute("SELECT kind, state FROM link_batches WHERE batch_id = ?", [batch_id]).fetchone()
    if row is None or row[0] != "identity_review":
        raise ValueError(f"unknown identity_review batch: {batch_id}")
    counts = _counts()
    if row[1] == "undone":
        counts["skipped_noop"] = 1
        result = {**counts, "batch_id": batch_id, "dry_run": dry_run}
        if dry_run:
            raise DryRun(result)
        return result
    reviews = con.execute(
        "SELECT review_id, status, CAST(details AS VARCHAR) FROM identity_reviews WHERE batch_id = ? ORDER BY created_at, review_id", [batch_id]).fetchall()
    details = [json.loads(r[2] or "{}") for r in reviews]
    new_pubs = sorted({d["new_pub"] for d in details if d.get("new_pub") and d.get("new_pub_created")})
    blocked = []
    if new_pubs:
        marks = ",".join("?" for _ in new_pubs)
        blocked = [r[0] for r in con.execute(
            f"SELECT link_id FROM reference_links WHERE status = 'accepted' AND publication_id IN ({marks}) AND batch_id IS DISTINCT FROM ? "
            "AND batch_id IS DISTINCT FROM ? ORDER BY link_id", [*new_pubs, batch_id, _undo_batch_id(batch_id)]).fetchall()]
    if blocked and dry_run:
        counts["blocked_links"] = len(blocked)
        raise DryRun({**counts, "batch_id": batch_id, "dry_run": True, "blocked_link_ids": blocked[:10]})
    if blocked:
        raise ValueError(f"cannot undo {batch_id}: {len(blocked)} accepted link(s) from other batches point at its new publications: "
                         + ", ".join(blocked[:10]))
    # links: revert each still-accepted link this batch wrote (it superseded an earlier one)
    undo_id = _undo_batch_id(batch_id)
    con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES (?, 'identity_review', NULL) ON CONFLICT DO NOTHING", [undo_id])
    for link_id, reference_id, supersedes in con.execute(
            "SELECT link_id, reference_id, supersedes FROM reference_links WHERE batch_id = ? AND status = 'accepted' ORDER BY link_id",
            [batch_id]).fetchall():
        # follow the supersedes chain back to the first link not written by this batch (or its undo)
        target, seen = supersedes, set()  # may be None: the batch created the link fresh
        while target and target not in seen:
            seen.add(target)
            step = con.execute("SELECT batch_id, supersedes FROM reference_links WHERE link_id = ?", [target]).fetchone()
            if step is None or step[0] not in (batch_id, undo_id) or not step[1]:
                break
            target = step[1]
        old = con.execute("SELECT publication_id, method, origin, confidence, score, batch_id FROM reference_links WHERE link_id = ?", [target]).fetchone() if target else None
        if old is None or old[5] in (batch_id, undo_id):  # no pre-batch link: leave the reference unlinked
            con.execute("UPDATE reference_links SET status = 'superseded', accepted_reference_id = NULL WHERE link_id = ?", [link_id])
            counts["links_repointed"] += 1
            continue
        add_reference_link(con, reference_id=reference_id, publication_id=old[0], method=old[1], origin=old[2], confidence=old[3], score=old[4],
                           batch_id=undo_id, supersede=True)
        counts["links_repointed"] += 1
    # identifiers: replay the history backwards
    restore = {(i["scheme"], i["value"], i["from"]): i for d in details for i in d.get("identifiers", []) if i.get("action") == "move"}
    for pub, scheme, value, action in con.execute(
            "SELECT publication_id, scheme, value, action FROM identifier_history WHERE batch_id = ? AND action IN ('add', 'remove') ORDER BY history_id DESC",
            [batch_id]).fetchall():
        if action == "add":
            if identifier_owner(con, scheme, value) == pub:
                con.execute("DELETE FROM publication_identifiers WHERE publication_id = ? AND scheme = ? AND value = ?", [pub, scheme, value])
                write_history(con, pub, scheme, value, "undo_add", batch_id)
        elif identifier_owner(con, scheme, value) is None:
            kept = restore.get((scheme, value, pub)) or {}
            con.execute(
                "INSERT INTO publication_identifiers(publication_id, scheme, value, source, provenance) VALUES (?, ?, ?, ?, CAST(? AS JSON))",
                [pub, scheme, value, kept.get("source"), _json(kept["provenance"]) if kept.get("provenance") is not None else None])
            write_history(con, pub, scheme, value, "undo_remove", batch_id)
            counts["identifiers_moved"] += 1
    # new publications -> retired
    for d in details:
        pub = d.get("new_pub") if d.get("new_pub_created") else None
        if pub and con.execute("UPDATE publications SET state = 'retired' WHERE publication_id = ? AND state <> 'retired' RETURNING 1", [pub]).fetchone():
            counts["new_pubs"] += 1
    counts["relations"] = _supersede_relations(con, "batch_id = ?", [batch_id])
    counts["reviews"] = len(con.execute("UPDATE identity_reviews SET status = 'superseded' WHERE batch_id = ? AND status = 'accepted' RETURNING review_id", [batch_id]).fetchall())
    con.execute("UPDATE link_batches SET state = 'undone' WHERE batch_id IN (?, ?)", [batch_id, undo_id])
    assert_link_invariants(con)
    result = {**counts, "batch_id": batch_id, "dry_run": dry_run}
    if dry_run:
        raise DryRun(result)
    return result

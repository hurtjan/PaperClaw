"""Legacy-only part of ``identity_review`` (delete once the legacy repair is done).

Read-only. Route A re-verifies every legacy archive alias (old label = evidence
only, ``prior=legacy_alias``, weight 0); route C reviews each
``legacy__changes`` "archive alias X -> Y" hop as its own pair (never
transitive). Reads the ``legacy_*`` replica tables for sides, citation-overlap,
cited-title votes, edges and data, and compares bands with P0b labels.
Imports the generic ``identity_review``; never imported by it.
"""
from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from . import identity_review as ir
from .corpus import add_reference_link, publication_key_row, write_key_rows
from .identifiers import normalize_arxiv, normalize_doi, normalize_title, title_key, year_value
from .matching import title_similarity

SCOPES = ("legacy_aliases", "legacy_duplicates", "all")
DEFAULT_P0C_DIR = Path(__file__).resolve().parents[2] / ".memory" / "legacy-carryover" / "p0c"
_DOI_OWNER = {"archive_first": "a", "canonical_first": "b", "not_shared_in_json(archive=True,canon=False)": "a"}
_SOURCE_LETTER = {"merge_duplicates": "M", "consolidate_legacy": "C", "merge_db": "D", "apply_link": "L"}
_CHANGE = re.compile(r"archive alias\s+(\S+)\s*->\s*(\S+)", re.I)
_LEGACY_COLS = ("paper_id", "title", "authors", "year", "type", "journal", "doi", "arxiv_id", "s2_id", "abstract", "raw_text", "canonical_id")


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _rows(con: Any, table: str, tables: set[str]) -> dict[str, dict[str, Any]]:
    if table not in tables:
        return {}
    cols = ir._columns(con, table)
    wanted = [c for c in _LEGACY_COLS if c in cols]
    return {_text(v[0]): dict(zip(wanted, v)) for v in con.execute(f"SELECT {', '.join(wanted)} FROM {table}").fetchall()}


def legacy_side(key: str, row: Mapping[str, Any], *, kind: str, publication_id: str | None) -> dict[str, Any]:
    """Turn a legacy table row into the "side" record the identity review compares (normalized doi, arxiv, year, authors)."""
    doi_raw = row.get("doi")
    doi, arxiv = normalize_doi(doi_raw), normalize_arxiv(row.get("arxiv_id"))
    if doi is None and arxiv is None:
        arxiv = normalize_arxiv(doi_raw)
    return {
        "key": key, "kind": kind, "publication_id": publication_id, "local_id": _text(row.get("paper_id")),
        "title": _text(row.get("title")), "authors": ir._authors_list(row.get("authors")),
        "year": year_value(row.get("year")), "doi": doi, "arxiv": arxiv,
        "s2_paper_id": _text(row.get("s2_id")) or None, "type": _text(row.get("type")),
        "journal": _text(row.get("journal")), "abstract": _text(row.get("abstract")), "raw_text": _text(row.get("raw_text")),
    }


class P0cEvidence:
    """P0c provenance evidence (alias origin, pre-consolidation records, DOI ownership), loaded once.

    ``root`` is a directory holding ``alias_origin.jsonl``, ``pre_papers.jsonl`` and
    ``scratch/doi_ownership.json``; a missing file or directory means no evidence.
    The old P0b/P0c pair labels are never read (they are evidence only, weight 0).
    """

    def __init__(self, root: Path | str | None = None) -> None:
        root = DEFAULT_P0C_DIR if root is None else Path(root)
        self.origin: dict[str, dict[str, Any]] = {}
        self.pre: dict[str, dict[str, Any]] = {}
        self.doi: dict[tuple[str, str], str | None] = {}
        self.root = root
        path = root / "alias_origin.jsonl"
        if path.is_file():
            for line in path.read_text().splitlines():
                if line.strip():
                    row = json.loads(line)
                    writes = row.get("writes") or []
                    if writes:
                        self.origin[_text(row["archive_id"])] = {
                            "first": _SOURCE_LETTER.get(writes[0].get("source"), "?"),
                            "last": _SOURCE_LETTER.get(writes[-1].get("source"), "?"),
                            "conflict": bool(row.get("conflict")),
                        }
        path = root / "pre_papers.jsonl"
        if path.is_file():
            for line in path.read_text().splitlines():
                if line.strip():
                    row = json.loads(line)
                    rec = row.get("json") or row.get("pre_db") or {}
                    if rec:
                        self.pre[_text(row["paper_id"])] = {
                            "title": rec.get("title"), "doi": rec.get("doi"), "arxiv": rec.get("arxiv_id"),
                            "s2": rec.get("s2_paper_id") or rec.get("s2_id"),
                        }
        path = root / "scratch" / "doi_ownership.json"
        if path.is_file():
            for row in json.loads(path.read_text()):
                self.doi[(_text(row.get("archive_id")), _text(row.get("canonical_id")))] = _DOI_OWNER.get(_text(row.get("owner")))

    def fill(self, legacy_id: str, side: dict[str, Any]) -> dict[str, Any]:
        """Fill a missing doi/arxiv/s2 from the pre-consolidation record (only if its title agrees)."""
        pre = self.pre.get(legacy_id)
        if pre and title_key(pre.get("title")) == title_key(side.get("title")):
            side = dict(side)
            side["doi"] = side.get("doi") or normalize_doi(pre.get("doi"))
            side["arxiv"] = side.get("arxiv") or normalize_arxiv(pre.get("arxiv"))
            side["s2_paper_id"] = side.get("s2_paper_id") or _text(pre.get("s2")) or None
        return side

    def evidence(self, la: str | None, lb: str | None) -> dict[str, Any]:
        """P0c facts for a pair of legacy ids: `alias_origin`, `pre` (per side a/b) and `doi_listed`/`doi_owner`; only keys that apply."""
        out: dict[str, Any] = {}
        origin = {n: self.origin[i] for n, i in (("a", la), ("b", lb)) if i and i in self.origin}
        if origin:
            out["alias_origin"] = origin
        pre = {n: True for n, i in (("a", la), ("b", lb)) if i and i in self.pre}
        if pre:
            out["pre"] = pre
        if la and lb and (la, lb) in self.doi:
            out["doi_listed"] = True
            out["doi_owner"] = self.doi[(la, lb)]
        return out


_P0C_CACHE: dict[str, P0cEvidence] = {}


def load_p0c(root: Path | str | None = None) -> P0cEvidence:
    """The P0c evidence for a directory (default directory when None), loaded once and cached."""
    key = str(DEFAULT_P0C_DIR if root is None else root)
    if key not in _P0C_CACHE:
        _P0C_CACHE[key] = P0cEvidence(root)
    return _P0C_CACHE[key]


class LegacyCorpus:
    """Lazy read-only views of the legacy replica tables."""

    def __init__(self, con: Any, p0c: P0cEvidence | Path | str | None = None) -> None:
        self.con = con
        self.p0c = p0c if isinstance(p0c, P0cEvidence) else load_p0c(p0c)
        self.tables = ir._tables(con)
        self.live = _rows(con, "legacy_papers", self.tables)
        self.archive = _rows(con, "legacy_papers_archive", self.tables)
        self.pub_ids = {r[0] for r in con.execute("SELECT publication_id FROM publications").fetchall()}
        self._out: dict[str, set[str]] | None = None
        self._in: dict[str, list[str]] = {}
        self._sections: Counter[str] | None = None

    def side(self, legacy_id: str) -> dict[str, Any] | None:
        """Side record for a legacy id from the live or archive table (completed with P0c data), None if unknown."""
        if legacy_id in self.live:
            pub = "legacy_pub_" + legacy_id
            side = legacy_side("live:" + legacy_id, self.live[legacy_id], kind="live", publication_id=pub if pub in self.pub_ids else None)
            return self.p0c.fill(legacy_id, side)
        if legacy_id in self.archive:
            return self.p0c.fill(legacy_id, legacy_side("arch:" + legacy_id, self.archive[legacy_id], kind="archive", publication_id=None))
        return None

    def _citations(self) -> None:
        self._out = {}
        if "legacy_citations" in self.tables:
            for citing, cited, printed in self.con.execute("SELECT citing_id, cited_id, cited_title FROM legacy_citations").fetchall():
                self._out.setdefault(_text(citing), set()).add(_text(cited))
                self._in.setdefault(_text(cited), []).append(_text(printed))

    def outgoing(self, legacy_id: str) -> set[str]:
        """Legacy ids cited by this legacy paper."""
        if self._out is None:
            self._citations()
        return self._out.get(legacy_id, set())  # type: ignore[union-attr]

    def incoming_titles(self, legacy_id: str) -> list[str]:
        """The cited-title strings printed in citing papers' references to this legacy id, one per incoming citation."""
        if self._out is None:
            self._citations()
        return self._in.get(legacy_id, [])

    def sections(self, legacy_id: str) -> int:
        """Number of legacy section rows stored for this legacy id."""
        if self._sections is None:
            self._sections = Counter()
            if "legacy_sections" in self.tables:
                for (pid,) in self.con.execute("SELECT paper_id FROM legacy_sections").fetchall():
                    self._sections[_text(pid)] += 1
        return self._sections[legacy_id]

    # -- hooks for the generic module ------------------------------------
    def enrich(self, side: dict[str, Any]) -> dict[str, Any]:
        """Route B side: add legacy ids/text for ``legacy_pub_*`` publications."""
        pid = side.get("publication_id") or ""
        legacy = pid[len("legacy_pub_"):] if pid.startswith("legacy_pub_") else None
        if legacy and legacy in self.live:
            extra = legacy_side(side["key"], self.live[legacy], kind=side["kind"], publication_id=pid)
            for field in ("doi", "arxiv", "s2_paper_id"):
                extra[field] = extra[field] or side.get(field)
            return self.p0c.fill(legacy, extra)
        return side

    def evidence(self, a: Mapping[str, Any], b: Mapping[str, Any]) -> dict[str, Any]:
        """Pair evidence from the legacy data: `cite_overlap` (Jaccard of cited ids, None if neither cites), `cited_title_votes`,
        `edges` (incoming citations of both), `data` (raw text/section counts per side), plus the P0c facts."""
        la, lb = _legacy_id(a), _legacy_id(b)
        out_a = self.outgoing(la) if la else set()
        out_b = self.outgoing(lb) if lb else set()
        union = out_a | out_b
        data = {}
        for name, side, legacy in (("a", a, la), ("b", b, lb)):
            sections = self.sections(legacy) if legacy else 0
            if _text(side.get("raw_text")) or sections:
                data[name] = {"raw_text": bool(_text(side.get("raw_text"))), "sections": sections}
        return {
            "cite_overlap": round(len(out_a & out_b) / len(union), 3) if union else None,
            "cited_title_votes": self.votes(a, b),
            "edges": sum(len(self.incoming_titles(i)) for i in {la, lb} if i),
            "data": data,
            **self.p0c.evidence(la, lb),
        }

    def votes(self, a: Mapping[str, Any], b: Mapping[str, Any]) -> dict[str, int]:
        """How many citers' cited_title name A vs B (title_key equality)."""
        votes = {"a": 0, "b": 0, "none": 0}
        key_a, key_b = title_key(a.get("title")), title_key(b.get("title"))
        for legacy in {i for i in (_legacy_id(a), _legacy_id(b)) if i}:
            for printed in self.incoming_titles(legacy):
                key = title_key(printed)
                slot = "a" if key and key == key_a != key_b else "b" if key and key == key_b != key_a else "none"
                votes[slot] += 1
        return votes


def _legacy_id(side: Mapping[str, Any]) -> str | None:
    if side["key"].startswith(("live:", "arch:")):
        return side["key"].split(":", 1)[1]
    pid = side.get("publication_id") or ""
    return pid[len("legacy_pub_"):] if pid.startswith("legacy_pub_") else None


def route_a_pairs(corpus: LegacyCorpus) -> list[tuple[str, str, dict[str, Any]]]:
    """Every archive alias: archived row vs its stored canonical."""
    return [
        (archived, _text(row.get("canonical_id")), {"route": "A", "prior": "legacy_alias"})
        for archived, row in sorted(corpus.archive.items())
        if _text(row.get("canonical_id")) and _text(row.get("canonical_id")) != archived
    ]


def route_c_pairs(corpus: LegacyCorpus) -> list[tuple[str, str, dict[str, Any]]]:
    """Each logged ``archive alias X -> Y`` hop as its own pair (never transitive)."""
    if "legacy__changes" not in corpus.tables or "description" not in ir._columns(corpus.con, "legacy__changes"):
        return []
    out, seen = [], set()
    for (description,) in corpus.con.execute("SELECT description FROM legacy__changes WHERE description ILIKE '%archive alias%'").fetchall():
        match = _CHANGE.search(_text(description))
        if match and match.group(1) != match.group(2) and match.groups() not in seen:
            seen.add(match.groups())
            out.append((match.group(1), match.group(2), {"route": "C", "prior": "legacy_alias_hop"}))
    return out


def candidates(con: Any, scope: str = "all", *, recheck: bool = False, p0c: P0cEvidence | Path | str | None = None) -> list[dict[str, Any]]:
    """All assessed pairs for ``scope`` (dedup by pair id; routes merged). ``p0c``: evidence object or directory."""
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of {SCOPES}")
    corpus = LegacyCorpus(con, p0c)
    pairs: dict[str, dict[str, Any]] = {}
    if scope in ("legacy_aliases", "all"):
        for left, right, meta in route_a_pairs(corpus) + route_c_pairs(corpus):
            a, b = corpus.side(left), corpus.side(right)
            if a is None or b is None or a["key"] == b["key"]:
                continue
            pid = a["key"] + "|" + b["key"]
            if pid in pairs:
                if meta["route"] not in pairs[pid]["routes"]:
                    pairs[pid]["routes"].append(meta["route"])
                continue
            pairs[pid] = ir.assess(a, b, corpus.evidence(a, b), **meta)
    if scope in ("legacy_duplicates", "all"):
        for pair in ir.duplicate_candidates(con, recheck=recheck, side_hook=corpus.enrich, evidence_hook=corpus.evidence):
            pairs.setdefault(pair["pair_id"], pair)
    return sorted(pairs.values(), key=lambda p: p["pair_id"])


def confusion(pairs: Sequence[Mapping[str, Any]], labels: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """P0b label (merge_labels.json rows) x band, route-A pairs only."""
    label_of = {(_text(r.get("archive_id")), _text(r.get("canonical_id"))): _text(r.get("label")) for r in labels}
    matrix: dict[str, Counter[str]] = {}
    for pair in pairs:
        key = (_legacy_id(pair["a"]), _legacy_id(pair["b"]))
        if "A" in pair["routes"] and key in label_of:
            matrix.setdefault(label_of[key], Counter())[pair["band"]] += 1  # type: ignore[index]
    return {label: dict(counts) for label, counts in sorted(matrix.items())}


def dry_run(con: Any, scope: str = "all", *, labels: Path | str | Sequence[Mapping[str, Any]] | None = None,
            p0c: P0cEvidence | Path | str | None = None) -> dict[str, Any]:
    """Assess every candidate and report; writes nothing. Returns the report incl. ``markdown``."""
    pairs = candidates(con, scope, p0c=p0c)
    report = ir.summarize(pairs, scope)
    if labels is not None:
        rows = json.loads(Path(labels).read_text()) if isinstance(labels, (str, Path)) else list(labels)
        report["confusion"] = confusion(pairs, rows)
    report["markdown"] = ir.render_markdown(report)
    return report


# ---------------------------------------------------------------------------
# Write side: a "different" decision on an archived alias (called by ir.apply_batch; removed in P7)
# ---------------------------------------------------------------------------

REPOINT_MIN_SIM = 0.80  # cited_title vs archive title
REPOINT_MARGIN = 0.15  # ... and this much above its similarity to the canonical title
_ANALYSIS_TABLES = ("claims", "keywords", "topics", "methodology", "questions")
_ID_COLUMNS = (("doi", "doi"), ("arxiv", "arxiv_id"), ("s2", "s2_id"), ("pmid", "pubmed_id"), ("pmcid", "pmc_id"))


def _sim(printed: str, title: str) -> float:
    """Title similarity with prefix containment counted as a full match (cited titles are often truncated)."""
    left, right = normalize_title(printed), normalize_title(title)
    if not left or not right:
        return 0.0
    key_l, key_r = title_key(printed), title_key(title)
    short, long_ = sorted((key_l, key_r), key=len)
    if len(short) >= ir.PREFIX_MIN_KEY and long_.startswith(short):
        return 1.0
    return float(title_similarity(left, right)[0])


def _archive_row(con: Any, archive_id: str) -> dict[str, Any] | None:
    if "legacy_papers_archive" not in ir._tables(con):
        return None
    cols = [c for c in ("paper_id", "title", "authors", "year", "type", "journal", "abstract", "raw_text", "doi", "arxiv_id", "s2_id", "pubmed_id", "pmc_id")
            if c in ir._columns(con, "legacy_papers_archive")]
    row = con.execute(f"SELECT {', '.join(cols)} FROM legacy_papers_archive WHERE paper_id = ?", [archive_id]).fetchone()
    return dict(zip(cols, row)) if row else None


def _legacy_data(con: Any, archive_id: str, row: Mapping[str, Any]) -> dict[str, int]:
    tables = ir._tables(con)
    found = {"raw_text": int(bool(_text(row.get("raw_text"))))}
    for name in ("sections",) + _ANALYSIS_TABLES:
        table = "legacy_" + name
        if table in tables:
            found[name] = con.execute(f"SELECT COUNT(*) FROM {table} WHERE paper_id = ?", [archive_id]).fetchone()[0]
    return found


def materialize_different(con: Any, decision: Mapping[str, Any], batch_id: str) -> dict[str, Any]:
    """Make an archived alias its own publication (link-only; the canonical is never merged or edited).

    Creates ``legacy_pub_<archive_id>`` (state ``legacy_owned`` with text/sections/analysis, else ``legacy_stub``;
    a ``retired`` one from an undone batch is revived), moves ``legacy_id`` (and a DOI/arXiv only when the P0c
    ``doi_owner`` says the archive side owns it; otherwise the pair is flagged for the human queue), re-points the
    citation links whose cited title names the archive paper, re-matches links that relied on a moved identifier
    by exact identifier, and only reports child rows. Returns the details stored in ``identity_reviews``.
    """
    a_key, b_key = decision["a"], decision["b"]
    if not a_key.startswith("arch:"):
        return {"skipped": "left side is not an archived alias"}
    archive_id = a_key[len("arch:"):]
    row = _archive_row(con, archive_id)
    if row is None:
        return {"skipped": "no archive row"}
    canonical_pub = ir.resolve_publication(con, b_key)
    pub = "legacy_pub_" + archive_id
    data = _legacy_data(con, archive_id, row)
    state = "legacy_owned" if any(data.values()) else "legacy_stub"
    out: dict[str, Any] = {"new_pub": pub, "new_pub_created": False, "state": state, "legacy_data": data, "identifiers": [],
                           "links_repointed": [], "links_flagged": [], "human_flags": [], "canonical_publication": canonical_pub}
    existing = con.execute("SELECT state FROM publications WHERE publication_id = ?", [pub]).fetchone()
    provenance = {"kind": "legacy_duckdb", "legacy_table": "papers_archive", "legacy_key": archive_id, "batch_id": batch_id}
    if existing is None:
        authors = ir._authors_list(row.get("authors"))
        year = year_value(row.get("year"))
        con.execute(
            """INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, abstract, venue)
               VALUES (?, ?, ?, CAST(? AS JSON), ?, ?, CAST(? AS JSON), ?, ?)""",
            [pub, "legacy:" + archive_id, _text(row.get("title")) or None, json.dumps(authors), year, state,
             json.dumps({"identity_review": {"batch_id": batch_id, "legacy_archive_id": archive_id}}),
             _text(row.get("abstract")) or None, _text(row.get("journal")) or None])
        con.execute(
            """INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at)
               VALUES (?, ?, 'legacy_imported', NULL, ?, CAST(? AS JSON), current_timestamp)""",
            [pub, "legacy:" + archive_id, "identity_review:" + batch_id, json.dumps(provenance)])
        write_key_rows(con, "publication_keys", [publication_key_row(pub, row.get("title"), authors, year)])
        out["new_pub_created"] = True
    elif existing[0] == "retired":
        con.execute("UPDATE publications SET state = ? WHERE publication_id = ?", [state, pub])
        out["new_pub_created"] = True  # revived after an undo; undo retires it again
    out["state"] = con.execute("SELECT state FROM publications WHERE publication_id = ?", [pub]).fetchone()[0]

    # identifiers -------------------------------------------------------
    owner_says = ((decision.get("features") or {}).get("extra") or {}).get("doi_owner")
    legacy_owner = ir.identifier_owner(con, "legacy_id", archive_id)
    if legacy_owner is None:
        out["identifiers"].append(ir.add_identifier(con, pub, "legacy_id", archive_id, batch_id))
    elif legacy_owner != pub:
        out["identifiers"].append(ir.move_identifier(con, legacy_owner, pub, "legacy_id", archive_id, batch_id))
    moved_ids: dict[str, set[str]] = {}
    for scheme, column in _ID_COLUMNS:
        value = row.get(column)
        value = normalize_doi(value) if scheme == "doi" else normalize_arxiv(value) if scheme == "arxiv" else (_text(value).lower() or None)
        if scheme == "doi" and value is None and normalize_arxiv(row.get(column)):
            continue
        if not value:
            continue
        holder = ir.identifier_owner(con, scheme, value)
        if holder == pub:
            continue
        if holder is None:
            out["identifiers"].append(ir.add_identifier(con, pub, scheme, value, batch_id))
        elif scheme in ("doi", "arxiv") and owner_says == "a" and canonical_pub and holder == canonical_pub:
            out["identifiers"].append(ir.move_identifier(con, holder, pub, scheme, value, batch_id))
            moved_ids.setdefault(scheme, set()).add(value)
        else:
            out["human_flags"].append({"flag": "identifier_ambiguous", "scheme": scheme, "value": value, "held_by": holder})

    # citation links to the canonical's legacy reference handle ------------
    if canonical_pub and b_key.startswith("live:"):
        canonical_title = con.execute("SELECT title FROM publications WHERE publication_id = ?", [canonical_pub]).fetchone()[0] or ""
        for link_id, reference_id, printed in con.execute(
                """SELECT l.link_id, l.reference_id, r.printed_text FROM reference_links l
                   JOIN bibliography_references r USING(reference_id)
                   WHERE l.status = 'accepted' AND l.publication_id = ? AND r.handle = ? ORDER BY l.link_id""",
                [canonical_pub, "legacy:" + b_key[len("live:"):]]).fetchall():
            sim_a, sim_c = _sim(printed or "", _text(row.get("title"))), _sim(printed or "", canonical_title)
            if sim_a >= REPOINT_MIN_SIM and sim_a - sim_c >= REPOINT_MARGIN:
                add_reference_link(con, reference_id=reference_id, publication_id=pub, method="legacy_import", origin="manual",
                                   batch_id=batch_id, supersede=True)
                out["links_repointed"].append({"reference_id": reference_id, "from_link": link_id, "sim_archive": round(sim_a, 3), "sim_canonical": round(sim_c, 3)})
            elif not (sim_c >= REPOINT_MIN_SIM and sim_c - sim_a >= REPOINT_MARGIN):
                out["links_flagged"].append({"reference_id": reference_id, "link_id": link_id, "flag": "identity_ambiguous",
                                             "sim_archive": round(sim_a, 3), "sim_canonical": round(sim_c, 3)})

    # downstream links that relied on a moved identifier: exact-identifier re-match to the new owner
    for scheme, values in moved_ids.items():
        column = scheme
        for value in sorted(values):
            for link_id, reference_id, method, origin in con.execute(
                    f"""SELECT l.link_id, l.reference_id, l.method, l.origin FROM reference_links l
                        JOIN reference_keys k USING(reference_id)
                        WHERE l.status = 'accepted' AND l.publication_id = ? AND l.origin IN ('auto', 'worker', 's2')
                          AND l.method IN ('doi', 'arxiv') AND k.{column} = ? ORDER BY l.link_id""",
                    [holder_before(con, out, scheme, value, pub), value]).fetchall():
                add_reference_link(con, reference_id=reference_id, publication_id=pub, method=scheme, origin="auto", confidence="exact",
                                   batch_id=batch_id, supersede=True)
                out["links_flagged"].append({"reference_id": reference_id, "link_id": link_id, "flag": "identifier_moved", "rematched": True})

    # child rows stay where they are (only reported)
    if canonical_pub:
        out["child_rows"] = {
            "note": "not moved; review manually",
            "canonical_sections": con.execute("SELECT COUNT(*) FROM sections WHERE publication_id = ?", [canonical_pub]).fetchone()[0],
            "canonical_analysis_records": con.execute("SELECT COUNT(*) FROM analysis_records WHERE publication_id = ?", [canonical_pub]).fetchone()[0],
            "legacy_rows_of_archive_id": data,
        }
    return out


def holder_before(con: Any, out: Mapping[str, Any], scheme: str, value: str, new_pub: str) -> str:
    """The publication an identifier was moved away from (from this decision's own move record)."""
    for item in out["identifiers"]:
        if item.get("action") == "move" and item["scheme"] == scheme and item["value"] == value and item["to"] == new_pub:
            return item["from"]
    return ""

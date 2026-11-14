"""Full-text sidecar index (disposable, rebuildable): a copy of the corpus text lines and paper metadata plus a DuckDB
fts index, in its own file. The corpus schema is untouched.

* `build_index(corpus, out)` reads the corpus read-only (ATTACH ... READ_ONLY, `text_lines` view), writes `<out>.tmp`
  and `os.replace`s it into place. Only `LOAD fts`, never INSTALL.
* Queries open the sidecar read-only on a direct connection per call (DuckDB caches instances by path, so a long-lived
  handle would keep answering from a replaced file) and never attach it into the corpus connection (the fts macros
  look up their tables in the current catalog).
* `parse_src` is the one parser of locators: `<pub>`, `<pub>:L12`, `<pub>:L12-L30`, `<pub>:S<section_id>`.
"""
from __future__ import annotations

import hashlib
import os
import re
from pathlib import Path
from typing import Any

import duckdb

from .config import env_value
from .corpus import revision_scope_sql, schema_version

FTS_OPTIONS = "stemmer='english', stopwords='none', lower=1, strip_accents=1, overwrite=1"
SNIPPET_CHARS = 240


class IndexError_(Exception):
    """A user-facing index failure (fts missing, bad corpus)."""


def sidecar_path(corpus_path: Path) -> Path:
    """PAPERCLAW_SEARCH_DATABASE, else search.duckdb next to the corpus (= <root>/data/search.duckdb by default)."""
    override = env_value("PAPERCLAW_SEARCH_DATABASE")
    return Path(override).expanduser() if override else Path(corpus_path).with_name("search.duckdb")


# --------------------------------------------------------------------------- locators

_LINE = re.compile(r"L(\d+)(?:\s*-\s*L?(\d+))?")


def parse_src(src: str) -> dict[str, Any]:
    """`<pub>[:L12 | :L12-L30 | :S<section_id> | :abstract]` -> {publication_id, start, end, section_id, field} (unused parts None;
    field is "abstract" for the paper's abstract)."""
    pub, sep, tail = str(src).strip().partition(":")
    if not pub:
        raise ValueError(f"bad locator {src!r}: expected <pub>[:L12|:L12-L30|:S<section_id>|:abstract]")
    out: dict[str, Any] = {"publication_id": pub, "start": None, "end": None, "section_id": None, "field": None}
    if not sep:
        return out
    tail = tail.strip()
    if m := _LINE.fullmatch(tail):
        a = int(m.group(1))
        if a < 1:
            raise ValueError(f"bad locator {src!r}: line numbers start at L1")
        if m.group(2) is None:          # `L12`: open-ended, the caller picks the window
            out["start"] = a
        else:
            b = int(m.group(2))
            if b < 1:
                raise ValueError(f"bad locator {src!r}: line numbers start at L1")
            out["start"], out["end"] = (a, b) if a <= b else (b, a)
    elif tail.lower() == "abstract":
        out["field"] = "abstract"
    elif tail.startswith("S") and len(tail) > 1:
        out["section_id"] = tail[1:]
    else:
        raise ValueError(f"bad locator {src!r}: expected <pub>[:L12|:L12-L30|:S<section_id>|:abstract]")
    return out


# --------------------------------------------------------------------------- fingerprint

def _tables(con: Any, cat: str | None) -> set[str]:
    where = "" if cat is None else f" WHERE table_catalog = '{cat}'"
    return {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables" + where).fetchall()}


def fingerprint(con: Any, cat: str | None = None) -> str:
    """Cheap hash over the corpus: schema version, counts and max timestamps of the publication / text / section / S2-link
    tables, plus a state hash of the publications (visibility depends on state). `cat` = attached catalog name."""
    t = (lambda n: f"{cat}.{n}") if cat else (lambda n: n)
    have = _tables(con, cat)
    parts: list[Any] = []
    if "corpus_schema" in have:
        parts.append(con.execute(f"SELECT COALESCE(MAX(version), 0) FROM {t('corpus_schema')}").fetchone()[0])
    probes = {
        "publications": "COUNT(*), MAX(finalized_at), SUM(hash(publication_id || '|' || state))",
        "publication_texts": "COUNT(*), MAX(created_at), SUM(n_lines)",
        "publication_lines": "COUNT(*)",
        "sections": "COUNT(*)",
        "s2_citer_links": "COUNT(*), SUM(hash(publication_id || '|' || status))",
        "legacy_papers": "COUNT(*), SUM(length(raw_text))",
    }
    for name, expr in probes.items():
        parts.append((name, con.execute(f"SELECT {expr} FROM {t(name)}").fetchone() if name in have else None))
    return hashlib.sha256(repr(parts).encode()).hexdigest()


# --------------------------------------------------------------------------- build

def _load_fts(con: Any) -> None:
    try:
        con.execute("LOAD fts")
    except duckdb.Error as exc:
        raise IndexError_("fts: off (DuckDB fts extension is not installed; run `INSTALL fts` once in an "
                          f"online environment): {exc}") from exc


def _visible(cat: str, have: set[str]) -> str:
    """WHERE clause over {cat}.publications (alias p): the same visibility the substring search applies."""
    from .query import HIDDEN_STATES
    hidden = ", ".join(f"'{s}'" for s in HIDDEN_STATES)
    where = f"p.state NOT IN ({hidden})"
    if "s2_citer_links" in have:
        where += (f" AND NOT (p.state = 's2_stub' AND NOT EXISTS (SELECT 1 FROM {cat}.s2_citer_links k "
                  "WHERE k.publication_id = p.publication_id AND k.status = 'accepted'))")
    return where


def build_index(corpus_path: Path, out_path: Path) -> dict[str, Any]:
    """Build the sidecar for `corpus_path` into `out_path` (tmp file + os.replace). Returns the meta row as a dict."""
    corpus_path, out_path = Path(corpus_path), Path(out_path)
    if not corpus_path.is_file():
        raise IndexError_(f"corpus database does not exist: {corpus_path}")
    tmp = out_path.with_name(out_path.name + ".tmp")
    for p in (tmp, tmp.with_name(tmp.name + ".wal")):
        p.unlink(missing_ok=True)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(tmp))
    try:
        _load_fts(con)
        con.execute(f"ATTACH '{str(corpus_path).replace(chr(39), chr(39) * 2)}' AS c (READ_ONLY)")
        have = _tables(con, "c")
        schema = con.execute("SELECT COALESCE(MAX(version), 0) FROM c.corpus_schema").fetchone()[0] \
            if "corpus_schema" in have else 0
        fp = fingerprint(con, "c")
        cols = {r[0] for r in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_catalog = 'c' AND table_name = 'publications'").fetchall()}
        sel = lambda c: f"p.{c}" if c in cols else "NULL"          # noqa: E731
        con.execute(f"""CREATE TABLE papers AS SELECT p.publication_id, p.representative_revision_id AS revision_id,
            p.year, p.title, {sel('abstract')} AS abstract, {sel('venue')} AS venue, p.state,
            COALESCE(array_to_string(from_json(p.authors, '["VARCHAR"]'), '; '), '') AS authors,
            COALESCE(from_json(p.authors, '["VARCHAR"]')[1], '') AS first_author,
            COALESCE(len(from_json(p.authors, '["VARCHAR"]')), 0) AS n_authors
            FROM c.publications p WHERE {_visible('c', have)}""")
        if schema >= 9 and "text_lines" in {r[0] for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'c'").fetchall()}:
            sec = "NULL::VARCHAR AS section_id, NULL::VARCHAR AS heading"
            join = ""
            sscope = revision_scope_sql(schema, "x", publications="c.publications")[0]
            lscope = revision_scope_sql(schema, "l", publications="c.publications")[0]
            if "sections" in have:
                con.execute(f"""CREATE TEMP TABLE sec_lines AS
                    SELECT publication_id, line_no, section_id, heading FROM (
                        SELECT s.publication_id, s.section_id, s.heading, s.ordinal,
                               TRY_CAST(substr(u, 2) AS INTEGER) AS line_no,
                               row_number() OVER (PARTITION BY s.publication_id, TRY_CAST(substr(u, 2) AS INTEGER)
                                                  ORDER BY s.ordinal DESC) AS rn
                        FROM (SELECT publication_id, section_id, heading, ordinal,
                                     unnest(from_json(source_units, '["VARCHAR"]')) AS u FROM c.sections x
                              WHERE source_units IS NOT NULL AND {sscope}) s
                        WHERE u LIKE 'L%')
                    WHERE rn = 1 AND line_no IS NOT NULL""")
                sec = "s.section_id, s.heading"
                join = "LEFT JOIN sec_lines s ON s.publication_id = l.publication_id AND s.line_no = l.line_no"
            con.execute(f"""CREATE TABLE lines AS SELECT row_number() OVER (ORDER BY l.publication_id, l.line_no) AS line_key,
                l.publication_id, l.revision_id, l.line_no, {sec}, l.text
                FROM c.text_lines l JOIN papers p ON p.publication_id = l.publication_id {join} WHERE {lscope}""")
        else:
            con.execute("""CREATE TABLE lines (line_key BIGINT, publication_id VARCHAR, revision_id VARCHAR, line_no INTEGER,
                           section_id VARCHAR, heading VARCHAR, text VARCHAR)""")
        n_lines = con.execute("SELECT COUNT(*) FROM lines").fetchone()[0]
        n_papers = con.execute("SELECT COUNT(*) FROM papers").fetchone()[0]
        con.execute(f"PRAGMA create_fts_index('lines', 'line_key', 'text', {FTS_OPTIONS})")
        con.execute(f"PRAGMA create_fts_index('papers', 'publication_id', 'title', 'abstract', 'authors', {FTS_OPTIONS})")
        con.execute("CREATE TABLE meta (built_at TIMESTAMP, fingerprint VARCHAR, n_lines BIGINT, n_papers BIGINT, corpus_schema INTEGER)")
        con.execute("INSERT INTO meta VALUES (current_timestamp::TIMESTAMP, ?, ?, ?, ?)", [fp, n_lines, n_papers, schema])
        meta = dict(zip(("built_at", "fingerprint", "n_lines", "n_papers", "corpus_schema"),
                        con.execute("SELECT * FROM meta").fetchone()))
        con.execute("DETACH c")
        con.execute("CHECKPOINT")
    except BaseException:
        con.close()
        tmp.unlink(missing_ok=True)
        raise
    con.close()
    tmp.with_name(tmp.name + ".wal").unlink(missing_ok=True)
    os.replace(tmp, out_path)
    return meta


# --------------------------------------------------------------------------- query side

class Index:
    """A read-only sidecar handle; use as a context manager (open per call)."""

    def __init__(self, con: Any, meta: dict[str, Any]) -> None:
        self.con, self.meta = con, meta

    def __enter__(self) -> "Index":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.con.close()


def open_index(path: Path) -> Index | None:
    """None when the file is missing, unreadable or fts cannot be loaded (callers fall back and say so)."""
    path = Path(path)
    if not path.is_file():
        return None
    try:
        con = duckdb.connect(str(path), read_only=True)
    except duckdb.Error:
        return None
    try:
        _load_fts(con)
        row = con.execute("SELECT built_at, fingerprint, n_lines, n_papers, corpus_schema FROM meta").fetchone()
    except (IndexError_, duckdb.Error):
        con.close()
        return None
    return Index(con, dict(zip(("built_at", "fingerprint", "n_lines", "n_papers", "corpus_schema"), row)))


def is_stale(idx: Index, corpus_con: Any) -> bool:
    return fingerprint(corpus_con) != idx.meta["fingerprint"]


def stale_note(idx: Index) -> str:
    return f"index stale (built {str(idx.meta['built_at'])[:16]}): paperclaw index"


def ranked_papers(idx: Index, terms: list[str], limit: int, exclude_states: list[str]) -> dict[str, Any]:
    """BM25 over title+abstract+authors, then id/title substring hits to fill the page (score 0)."""
    query = " ".join(terms)
    cols = "publication_id, year, first_author, n_authors, state, title"
    ex = " AND state NOT IN (SELECT unnest(?))"
    rows = idx.con.execute(
        f"SELECT {cols}, score FROM (SELECT *, fts_main_papers.match_bm25(publication_id, ?) AS score FROM papers) "
        f"WHERE score IS NOT NULL{ex} ORDER BY score DESC, publication_id LIMIT ?",
        [query, exclude_states, limit]).fetchall()
    out = [[*r[:6], float(f"{r[6]:.3g}")] for r in rows]
    if len(out) < limit:
        seen = {r[0] for r in out}
        clause = " OR ".join("contains(lower(publication_id), lower(?)) OR contains(lower(revision_id), lower(?)) "
                             "OR contains(lower(COALESCE(title, '')), lower(?))" for _ in terms)
        params: list[Any] = [t for t in terms for _ in range(3)]
        for r in idx.con.execute(f"SELECT {cols} FROM papers WHERE ({clause}){ex} ORDER BY title NULLS LAST, publication_id",
                                 [*params, exclude_states]).fetchall():
            if r[0] not in seen and len(out) < limit:
                out.append([*r, 0.0])
    return {"columns": ["id", "year", "first_author", "n_authors", "state", "title", "score"], "rows": out}


def passages(idx: Index, query: str, in_ids: list[str] | None, top: int, by_pub: bool, count: bool) -> dict[str, Any]:
    base = (f"SELECT *, fts_main_lines.match_bm25(line_key, ?) AS score FROM lines"
            f"{' WHERE publication_id IN (SELECT unnest(?))' if in_ids else ''}")
    params: list[Any] = [query] + ([in_ids] if in_ids else [])
    if count:
        rows = idx.con.execute(f"SELECT publication_id, COUNT(*) AS n_lines, max(score) AS best FROM ({base}) "
                               "WHERE score IS NOT NULL GROUP BY 1 ORDER BY 2 DESC, 3 DESC, 1 LIMIT ?", [*params, top]).fetchall()
        return {"columns": ["id", "n_lines", "score"], "rows": [[a, b, float(f"{c:.3g}")] for a, b, c in rows]}
    sel = "publication_id, line_no, section_id, heading, text, score"
    if by_pub:
        sql = (f"SELECT {sel}, hits FROM (SELECT *, row_number() OVER (PARTITION BY publication_id ORDER BY score DESC, line_key) AS rn, "
               f"COUNT(*) OVER (PARTITION BY publication_id) AS hits FROM ({base}) WHERE score IS NOT NULL) "
               "WHERE rn = 1 ORDER BY score DESC, publication_id LIMIT ?")
    else:
        sql = f"SELECT {sel} FROM ({base}) WHERE score IS NOT NULL ORDER BY score DESC, line_key LIMIT ?"
    fetched = idx.con.execute(sql, [*params, top]).fetchall()
    return passage_result(fetched, by_pub)


def passage_result(fetched: list[tuple], by_pub: bool) -> dict[str, Any]:
    cols = ["id", "src", "section", "heading", "snippet", "score"] + (["hits"] if by_pub else [])
    rows = []
    for pid, n, sec, heading, text, score, *rest in fetched:
        snippet = " ".join(str(text).split())[:SNIPPET_CHARS]
        rows.append([pid, f"{pid}:L{n}", sec, heading, snippet, None if score is None else float(f"{score:.3g}"), *rest])
    return {"columns": cols, "rows": rows}


def fallback_passages(con: Any, query: str, in_ids: list[str] | None, top: int, by_pub: bool) -> dict[str, Any]:
    """No index: case-insensitive substring of the whole query over the corpus `text_lines` view (no section, no score)."""
    from .query import HIDDEN_STATES
    have = _tables(con, None)
    hidden = ", ".join(f"'{s}'" for s in HIDDEN_STATES)
    vis = f"p.state NOT IN ({hidden})"
    if "s2_citer_links" in have:
        vis += (" AND NOT (p.state = 's2_stub' AND NOT EXISTS (SELECT 1 FROM s2_citer_links k "
                "WHERE k.publication_id = p.publication_id AND k.status = 'accepted'))")
    if "text_lines" not in have:
        return passage_result([], by_pub)
    params: list[Any] = [query]
    flt = ""
    if in_ids:
        flt, params = " AND l.publication_id IN (SELECT unnest(?))", [query, in_ids]
    base = (f"SELECT l.publication_id, l.line_no, NULL::VARCHAR AS section_id, NULL::VARCHAR AS heading, l.text, "
            f"NULL::DOUBLE AS score FROM text_lines l JOIN publications p USING (publication_id) "
            f"WHERE {vis} AND {revision_scope_sql(schema_version(con), 'l')[0]} AND contains(lower(l.text), lower(?)){flt}")
    if by_pub:
        sql = (f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY publication_id ORDER BY line_no) AS rn, "
               f"COUNT(*) OVER (PARTITION BY publication_id) AS hits FROM ({base})) WHERE rn = 1 "
               "ORDER BY publication_id LIMIT ?")
        fetched = [r[:6] + (r[7],) for r in con.execute(sql, [*params, top]).fetchall()]
    else:
        fetched = con.execute(f"{base} ORDER BY l.publication_id, l.line_no LIMIT ?", [*params, top]).fetchall()
    return passage_result(fetched, by_pub)

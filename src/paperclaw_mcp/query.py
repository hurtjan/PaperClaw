"""Read-only query facade for a published PaperClaw corpus database."""
from __future__ import annotations

import difflib
import json
import re
import time as _time
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from .corpus import (_LOCK_RETRY_SECONDS, REVISION_SCOPE_VERSION, CorpusStore, publication_text_info, read_publication_lines,
                     revision_scope_sql, schema_version)
from .markup import strip_markers
from .visibility import HIDDEN_STATES, visible_sql


_MAX_ROWS = 500
# text(): at most this many lines / characters per call; the rest is offered as ``next``.
TEXT_MAX_LINES = 200
TEXT_MAX_CHARS = 6000
_UNIT = re.compile(r"L(\d+)")
_RANGE = re.compile(r"\s*L?(\d+)\s*(?:-\s*L?(\d+))?\s*")


def unit_ranges(units: Any) -> Any:
    """``["L29", "L30", "L31", "L103"]`` -> ``"L29-L31, L103"``; non-``L#`` units stay as-is, in order.

    Anything that is not a list of strings is returned unchanged.
    """
    if not isinstance(units, (list, tuple)) or not units or not all(isinstance(u, str) for u in units):
        return units
    parts: list[str] = []
    start = prev = None
    def close() -> None:
        if start is not None:
            parts.append(f"L{start}" if start == prev else f"L{start}-L{prev}")
    for unit in units:
        m = _UNIT.fullmatch(unit)
        if m and start is not None and int(m.group(1)) == prev + 1:
            prev = int(m.group(1))
            continue
        close()
        if m:
            start = prev = int(m.group(1))
        else:
            start = prev = None
            parts.append(unit)
    close()
    return ", ".join(parts)


def rangify(value: Any) -> Any:
    """Recursively print every ``*units`` list inside dicts/lists as ranges (see ``unit_ranges``)."""
    if isinstance(value, dict):
        return {k: unit_ranges(v) if str(k).endswith("units") else rangify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [rangify(v) for v in value]
    return value


def parse_lines(spec: str) -> list[int]:
    """``"L29-L46, L103"`` or ``"29-46"`` -> sorted unique line numbers."""
    out: set[int] = set()
    for part in str(spec).split(","):
        if not part.strip():
            continue
        m = _RANGE.fullmatch(part)
        if m is None:
            raise ValueError(f"bad line range: {part.strip()!r} (use e.g. 'L29-L46, L103')")
        a = int(m.group(1)); b = int(m.group(2) or a)
        if b < a:
            a, b = b, a
        out.update(range(a, b + 1))
    return sorted(out)


def _plain(value: Any) -> Any:
    """Convert DuckDB scalar values into values suitable for JSON responses."""
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return _plain(value)


def compact(value: Any) -> str:
    """Serialize a tool result as one compact JSON text."""
    return json.dumps(_plain(value), separators=(",", ":"), ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------------------------------
# Unified agent views (query v2 P1b).  DuckDB 1.5.5 allows CREATE TEMP VIEW on a read-only connection,
# so they are created on every connection QueryService opens (sql() and schema()); nothing is stored.
# The publication column is ``publication_id`` in every view.  Each view is created only when its source
# tables exist (older schemas).
# ---------------------------------------------------------------------------------------------------
AGENT_VIEWS = ("papers", "lines", "refs", "cites", "summaries_all")


def _revision_scope(alias: str, version: int = 0) -> str:
    """SQL predicate restricting revisioned rows (alias = table/view alias carrying revision_id) to the
    publication's representative revision (corpus.revision_scope_sql; TRUE below schema v10)."""
    return revision_scope_sql(version, alias)[0]


def _view_sql(version: int = 0) -> dict[str, tuple[tuple[str, ...], Any]]:
    """view name -> (required tables, builder(columns_of) -> SQL).  Order matters only for readability.
    ``version`` is the corpus schema version (revision scoping from v10)."""

    def papers(have: Any) -> str:
        # Mirrors CorpusStore.publication (venue/abstract only when the columns exist), search_columnar
        # (first_author / n_authors from the authors JSON; unidentified s2_stub hidden), and HIDDEN_STATES.
        venue = "p.venue" if "venue" in have("publications") else "CAST(NULL AS VARCHAR)"
        abstract = "p.abstract" if "abstract" in have("publications") else "CAST(NULL AS VARCHAR)"
        doi = ("(SELECT min(i.value) FROM publication_identifiers i WHERE i.publication_id = p.publication_id AND i.scheme = 'doi')"
               if have("publication_identifiers") else "CAST(NULL AS VARCHAR)")
        visible = visible_sql("s2_citer_links" if have("s2_citer_links") else None)
        # work_id: connected components over accepted same_work relations (publication_relations), min-label propagation.
        if have("publication_relations"):
            accepted = " AND status = 'accepted'" if "status" in have("publication_relations") else ""
            # Size proxy, no line scan: publication_texts.n_lines (pipeline), else length(legacy_papers.raw_text)/50 (~chars per line).
            parts = []
            if have("publication_texts") and "n_lines" in have("publication_texts"):
                parts.append("SELECT publication_id, max(n_lines) AS n FROM publication_texts WHERE publication_id IN (SELECT node FROM comp) GROUP BY 1")
            if have("legacy_papers"):
                parts.append("SELECT 'legacy_pub_' || paper_id, length(raw_text) // 50 FROM legacy_papers "
                             "WHERE 'legacy_pub_' || paper_id IN (SELECT node FROM comp) AND raw_text IS NOT NULL")
            nlines = ("SELECT publication_id, max(n) AS n FROM (" + " UNION ALL ".join(parts) + ") GROUP BY 1") if parts else \
                "SELECT CAST(NULL AS VARCHAR) AS publication_id, 0 AS n WHERE false"
            cte = f"""WITH RECURSIVE
        e AS (SELECT publication_id AS a, related_publication_id AS b FROM publication_relations WHERE kind = 'same_work'{accepted}
              UNION SELECT related_publication_id, publication_id FROM publication_relations WHERE kind = 'same_work'{accepted}),
        cc(node, lbl) AS (SELECT a, a FROM e UNION SELECT e.b, cc.lbl FROM cc JOIN e ON e.a = cc.node),
        comp AS (SELECT node, min(lbl) AS comp FROM cc GROUP BY node),
        multi AS (SELECT comp FROM comp GROUP BY comp HAVING count(*) >= 2),
        nl AS ({nlines}),
        rep AS (  -- representative per work: state finalized > legacy_owned > legacy_stub > other, most text lines, smallest id
          SELECT comp, publication_id AS rep FROM (
            SELECT c.comp, p.publication_id, row_number() OVER (PARTITION BY c.comp ORDER BY
              CASE p.state WHEN 'finalized' THEN 0 WHEN 'legacy_owned' THEN 1 WHEN 'legacy_stub' THEN 2 ELSE 3 END,
              COALESCE(nl.n, 0) DESC, p.publication_id) AS rn
            FROM comp c JOIN multi USING (comp) JOIN publications p ON p.publication_id = c.node
            LEFT JOIN nl ON nl.publication_id = p.publication_id
            WHERE {visible}) WHERE rn = 1)
        """
            work = "COALESCE(rep.rep, p.publication_id)"
            join = "LEFT JOIN comp ON comp.node = p.publication_id LEFT JOIN rep ON rep.comp = comp.comp"
        else:
            cte, work, join = "", "p.publication_id", ""
        return f"""{cte}SELECT p.publication_id, {work} AS work_id, p.year,
               json_extract_string(p.authors, '$[0]') AS first_author, p.authors,
               COALESCE(json_array_length(p.authors), 0) AS n_authors,
               p.title, {venue} AS venue, {abstract} AS abstract, {doi} AS doi, p.state,
               CASE WHEN p.publication_id LIKE 'legacy_pub_%' OR p.state LIKE 'legacy%' THEN 'legacy' ELSE 'pipeline' END AS source,
               p.representative_revision_id
        FROM publications p {join}
        WHERE {visible}"""

    def lines(have: Any) -> str:
        # Mirrors the text_lines view (corpus._ensure_text_lines_view / read_publication_lines).
        return f"SELECT t.publication_id, t.revision_id, t.line_no, t.text FROM text_lines t WHERE {_revision_scope('t', version)}"

    def refs(have: Any) -> str:
        # Mirrors CorpusStore.references_for: bibliography + the accepted reference_links row.
        if have("reference_links"):
            return ("SELECT r.publication_id, r.reference_id, l.publication_id AS target_id, l.method, r.printed_text "
                    "FROM bibliography_references r LEFT JOIN reference_links l ON l.reference_id = r.reference_id AND l.status = 'accepted' "
                    f"WHERE {_revision_scope('r', version)}")
        return ("SELECT r.publication_id, r.reference_id, CAST(NULL AS VARCHAR) AS target_id, CAST(NULL AS VARCHAR) AS method, r.printed_text "
                f"FROM bibliography_references r WHERE {_revision_scope('r', version)}")

    def cites(have: Any) -> str:
        # Mirrors the citation_edges view that CorpusStore.cited_by/rank/related read (printed + s2 rows).
        source = "e.source" if "source" in have("citation_edges") else "'printed'"
        return (f"SELECT e.citing_publication_id AS citing_id, e.cited_publication_id AS cited_id, {source} AS source, "
                f"count(e.occurrence_id) AS n_occurrences FROM citation_edges e WHERE {_revision_scope('e')} GROUP BY 1, 2, 3")

    def summaries(have: Any) -> str:
        # Mirrors CorpusStore.summaries_for: document_summaries (scope paper) + sections x section_summaries (scope section).
        level = "s.level" if "level" in have("sections") else "CAST(NULL AS INTEGER)"
        parts = []
        if have("document_summaries"):
            parts.append("SELECT d.publication_id, 'paper' AS scope, CAST(NULL AS VARCHAR) AS section_id, CAST(NULL AS INTEGER) AS level, "
                         "CAST(NULL AS VARCHAR) AS heading, d.summary FROM document_summaries d"
                         + ("" if version < REVISION_SCOPE_VERSION else f" WHERE {_revision_scope('d', version)}"))
        if have("sections") and have("section_summaries"):
            parts.append(f"SELECT s.publication_id, 'section', s.section_id, {level}, s.heading, x.summary "
                         f"FROM sections s LEFT JOIN section_summaries x ON x.section_id = s.section_id AND {revision_scope_sql(version, 'x', 's.publication_id')[0]} "
                         f"WHERE {_revision_scope('s', version)}")
        return " UNION ALL ".join(parts)

    return {
        "papers": (("publications",), papers), "lines": (("text_lines",), lines),
        "refs": (("bibliography_references",), refs), "cites": (("citation_edges",), cites),
        "summaries_all": (("document_summaries",), summaries),
    }


def create_agent_views(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Create the TEMP views whose source tables exist; returns the created names (a failing view is skipped)."""
    cols: dict[str, set[str]] = {}
    for table, column in con.execute(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = current_schema()").fetchall():
        cols.setdefault(table, set()).add(column)

    def have(table: str) -> set[str]:  # column names; empty (falsy) when the table does not exist
        return cols.get(table, set())
    created = []
    for name, (needs, build) in _view_sql(schema_version(con) if "corpus_schema" in cols else 0).items():
        if not all(t in cols for t in needs):
            continue
        try:
            sql = build(have)
            if sql:
                con.execute(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")
                created.append(name)
        except duckdb.Error:
            continue
    return created


class QueryService:
    """Expose corpus reads and constrained ad hoc SQL without opening workflow state."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.store = CorpusStore(self.path)

    def connect(self, views: bool = False) -> duckdb.DuckDBPyConnection:
        """A fresh read-only connection (the caller closes it); `views=True` adds the TEMP agent views (sql/schema only)."""
        if not self.path.is_file():
            raise FileNotFoundError(f"corpus database does not exist: {self.path}")
        deadline = _time.monotonic() + _LOCK_RETRY_SECONDS      # a finalize write may hold the file for a moment
        while True:
            try:
                con = duckdb.connect(str(self.path), read_only=True, config={"enable_external_access": "false"})
                break
            except (duckdb.IOException, duckdb.ConnectionException) as error:
                text = str(error).lower()
                if ("lock" not in text and "different configuration" not in text) or _time.monotonic() >= deadline:
                    raise
                _time.sleep(0.05)
        if views:
            create_agent_views(con)
        return con

    def schema(self) -> dict[str, Any]:
        """List tables and columns in the current schema without reading rows."""
        con = self.connect(views=True)
        try:
            return self._schema(con)
        finally:
            con.close()

    @staticmethod
    def _schema(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        tables = con.execute(
            """SELECT table_name
               FROM information_schema.tables
               WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'
               ORDER BY table_name"""
        ).fetchall()
        result = []
        for (table_name,) in tables:
            columns = con.execute(
                """SELECT column_name, data_type, is_nullable, ordinal_position
                   FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = ?
                   ORDER BY ordinal_position""",
                [table_name],
            ).fetchall()
            result.append({
                "name": table_name,
                "columns": [
                    {"name": name, "type": data_type, "nullable": nullable == "YES"}
                    for name, data_type, nullable, _ in columns
                ],
            })
        views = []
        for (view_name,) in con.execute(
            """SELECT table_name FROM information_schema.tables
               WHERE table_schema = current_schema() AND table_type = 'VIEW' ORDER BY table_name"""
        ).fetchall():
            columns = con.execute(
                """SELECT column_name, data_type FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = ? ORDER BY ordinal_position""",
                [view_name]).fetchall()
            views.append({"name": view_name, "columns": [{"name": n, "type": t} for n, t in columns]})
        return {"tables": result, "views": views}

    def sql(self, query: str, max_rows: int = 50) -> dict[str, Any]:
        """Run one SELECT against the existing corpus and return a bounded result."""
        if not 1 <= max_rows <= _MAX_ROWS:
            raise ValueError(f"max_rows must be between 1 and {_MAX_ROWS}")
        if not query or not query.strip():
            raise ValueError("query must not be empty")

        con = self.connect(views=True)
        try:
            statements = con.extract_statements(query)
            if len(statements) != 1:
                raise ValueError("query must contain exactly one statement")
            if statements[0].type != duckdb.StatementType.SELECT:
                raise ValueError("only result-producing SELECT queries are allowed")
            try:
                cursor = con.execute(query)
            except (duckdb.BinderException, duckdb.CatalogException) as exc:
                try:
                    hint = sql_error_hint(self._schema(con), query, str(exc))
                except Exception:
                    hint = ""
                raise ValueError(f"{exc}\n{hint}" if hint else str(exc)) from None
            columns = [description[0] for description in cursor.description or ()]
            is_json = [str(description[1]).upper() == "JSON" for description in cursor.description or ()]
            fetched = cursor.fetchmany(max_rows + 1)
            truncated = len(fetched) > max_rows
            rows = [
                [_json_value(value) if flag else _plain(value) for value, flag in zip(row, is_json, strict=True)]
                for row in fetched[:max_rows]
            ]
            rows = [[unit_ranges(v) if c.endswith("units") else rangify(v) for c, v in zip(columns, row)] for row in rows]
            return {
                "columns": columns,
                "rows": rows,
                "truncated": truncated,
            }
        finally:
            con.close()

    @staticmethod
    def hidden_states(exclude_states: list[str] | None) -> list[str]:
        """The caller's exclude_states plus the states no read path returns."""
        return sorted({*(exclude_states or ()), *HIDDEN_STATES})

    def search(self, query: str | list[str], limit: int = 20, exclude_states: list[str] | None = None) -> dict[str, Any]:
        return self.store.search_columnar(query, limit=limit, exclude_states=self.hidden_states(exclude_states))

    def publication(self, publication_id: str) -> dict[str, Any] | None:
        """The publication's record, with stored S2 rows under `external` and `s2_cites` when present; None if unknown."""
        item = self.store.publication(publication_id)
        if item is not None and (external := self._external(publication_id)):
            item["external"] = external
        if item is not None and (cites := self.store.s2_cites(publication_id)):
            item["s2_cites"] = cites
        return item

    def _external(self, publication_id: str) -> dict[str, Any] | None:
        """Stored S2 rows only (read-only); nothing here can reach the network."""
        return self.store.s2_external(publication_id)

    def citations(self, publication_id: str, revision: str | None = None) -> list[dict[str, Any]]:
        return self.store.citations_for(publication_id, revision=revision)

    def references(self, publication_id: str, revision: str | None = None) -> list[dict[str, Any]]:
        return self.store.references_for(publication_id, revision=revision)

    def cited_by(
        self, publication_id: str, limit: int = 200, include_contexts: bool = False,
        include_s2: bool = True, offset: int = 0,
    ) -> dict[str, Any]:
        """Publications citing this one, paged by `limit`/`offset`, optionally with citation contexts and S2
        citers; stored S2 rows are added under `external`."""
        result = self.store.cited_by(publication_id, limit=limit, include_contexts=include_contexts,
                                     include_s2=include_s2, offset=offset)
        if external := self._external(publication_id):
            result["external"] = external
        return result

    def rank(self, seeds: list[str] | None = None, limit: int = 50, reverse: bool = False,
             include_s2: bool = True, exclude_seeds: bool = True, states: list[str] | None = None,
             exclude_states: list[str] | None = None) -> dict[str, Any]:
        """PageRank over the citation graph (`reverse` ranks by what a paper cites), optionally personalized
        on `seeds`; hidden states are always excluded."""
        return self.store.rank(seeds=seeds, limit=limit, reverse=reverse, include_s2=include_s2,
                               exclude_seeds=exclude_seeds, states=states, exclude_states=self.hidden_states(exclude_states))

    def related(self, seeds: list[str], method: str = "cocited", limit: int = 50, include_s2: bool = True,
                exclude_states: list[str] | None = None) -> dict[str, Any]:
        """Publications related to the seeds by `method` (default "cocited"); hidden states are always excluded."""
        return self.store.related(seeds, method=method, limit=limit, include_s2=include_s2,
                                  exclude_states=self.hidden_states(exclude_states))

    def text(self, publication_id: str, lines: str | None = None, section_id: str | None = None) -> dict[str, Any]:
        """Stored full text by line range or section: ``L<n> text`` lines, markers stripped, capped.

        Caps: ``TEXT_MAX_LINES`` lines / ``TEXT_MAX_CHARS`` characters; the rest is returned as
        ``next`` (a range string to pass as ``lines``).  No stored text (v8 corpus, no row) gives
        ``{"publication_id", "error": "no stored text ..."}``.
        """
        con = self.connect()
        try:
            info = publication_text_info(con, publication_id)
            if info is None:
                return {"publication_id": publication_id, "error": "no stored text for this publication (or corpus schema < 9)"}
            if section_id is not None:
                scope, sparams = revision_scope_sql(schema_version(con), "s")
                if scope == "TRUE":
                    found = con.execute("SELECT source_units FROM sections WHERE section_id = ? AND publication_id = ?",
                                        [section_id, publication_id]).fetchone()
                else:
                    found = con.execute(f"SELECT source_units FROM sections s WHERE section_id = ? AND publication_id = ? AND {scope}",
                                        [section_id, publication_id, *sparams]).fetchone()
                    if found is None and con.execute("SELECT 1 FROM sections WHERE section_id = ? AND publication_id = ?",
                                                     [section_id, publication_id]).fetchone():
                        return {"publication_id": publication_id,
                                "error": f"section {section_id} is not in the current revision (use outline {publication_id})"}
                if found is None:
                    return {"publication_id": publication_id, "error": f"unknown section: {section_id}"}
                units = json.loads(found[0]) if isinstance(found[0], str) else (found[0] or [])
                wanted = [int(m.group(1)) for u in units if (m := _UNIT.fullmatch(str(u)))]
            elif lines:
                wanted = parse_lines(lines)
            else:
                wanted = list(range(1, (info["n_lines"] or 0) + 1))
            body = dict(read_publication_lines(con, publication_id, min(wanted), max(wanted),
                                               revision_id=info["revision_id"] if info["source"] == "pipeline" else None)) if wanted else {}
        finally:
            con.close()
        revision_id, source, n_lines = info["revision_id"], info["source"], info["n_lines"]
        wanted = [n for n in wanted if n in body]
        out, used = [], 0
        for n in wanted:
            line = f"L{n} {strip_markers(body[n])}"
            if len(out) >= TEXT_MAX_LINES or (out and used + len(line) + 1 > TEXT_MAX_CHARS):
                break
            out.append(line)
            used += len(line) + 1
        result: dict[str, Any] = {"publication_id": publication_id, "revision_id": revision_id, "source": source,
                                  "n_lines": n_lines, "lines": out}
        if len(out) < len(wanted):
            result["truncated"] = True
            result["next"] = unit_ranges([f"L{n}" for n in wanted[len(out):]])
        return result

    def full_text(self, publication_id: str) -> list[str] | None:
        """Every stored line (markers stripped, uncapped; missing lines empty) or None when the publication has no stored text."""
        con = self.connect()
        try:
            info = publication_text_info(con, publication_id)
            if info is None:
                return None
            body = dict(read_publication_lines(con, publication_id, 1, info["n_lines"] or None,
                                               revision_id=info["revision_id"] if info["source"] == "pipeline" else None))
        finally:
            con.close()
        return [strip_markers(body.get(i, "")) for i in range(1, int(info["n_lines"] or 0) + 1)]

    def summaries(self, publication_id: str, revision: str | None = None) -> dict[str, Any]:
        return self.store.summaries_for(publication_id, revision=revision)

    def analysis(self, publication_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        return self.store.analysis_for(publication_id, kind=kind)


# ------------------------------------------------------------- SQL error hints
# Used by QueryService.sql on a Binder/Catalog error; the results themselves are never reshaped here.

_REF =re.compile(r"\b(?:from|join)\s+([A-Za-z_][\w]*)", re.I)
_HINT_MAX = 800


def sql_error_hint(schema: dict[str, Any], query: str, message: str) -> str:
    """Extra text for a Binder/Catalog error: close column or table names and the referenced tables' columns."""
    items = {t["name"]: [c["name"] for c in t["columns"]] for kind in ("tables", "views") for t in schema.get(kind, [])}
    refs = [r for r in dict.fromkeys(m.lower() for m in _REF.findall(query)) if r in items]
    parts: list[str] = []
    if (m := re.search(r"Table with name (\w+) does not exist", message)):
        close = difflib.get_close_matches(m.group(1).lower(), list(items), n=3, cutoff=0.5)
        parts.append("did you mean table: " + ", ".join(close) if close else "unknown table; call schema()")
    elif (m := re.search(r'column "?([\w.]+)"? ', message, re.I) or re.search(r'Referenced column "([\w.]+)"', message)):
        bad = m.group(1).split(".")[-1].lower()
        pool = sorted({c for r in refs for c in items[r]})
        in_views = [v for v in AGENT_VIEWS if v in items and bad in items[v] and v not in refs]
        if in_views:
            parts.append(f"'{bad}' is a column of view {', '.join(in_views)}: use it instead (views: {', '.join(v for v in AGENT_VIEWS if v in items)})")
        close = difflib.get_close_matches(bad, pool, n=3, cutoff=0.5)
        if close:
            parts.append("did you mean: " + ", ".join(close))
        for r in refs:
            parts.append(f"columns of {r}: " + ", ".join(items[r]))
    else:
        for r in refs:
            parts.append(f"columns of {r}: " + ", ".join(items[r]))
    hint = "; ".join(parts)
    return hint[:_HINT_MAX] + ("..." if len(hint) > _HINT_MAX else "")

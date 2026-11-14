"""Pure flattening of QueryService results into (columns, rows) tables, shared by the CLI and MCP tools."""
from __future__ import annotations

import re
from typing import Any, NamedTuple

from .query import AGENT_VIEWS, compact, rangify


class Table(NamedTuple):
    """Unpacks as ``columns, rows, notes``; ``info`` carries non-error extras (printed only in TSV mode)."""
    columns: list[str]
    rows: list[list[Any]]
    notes: list[str] = []
    info: list[str] = []


def cell(value: Any) -> Any:
    """Scalar form of a value: str/int/float/bool/None stay; nested lists/dicts become compact JSON."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return compact(value)


def _judged(item: dict[str, Any]) -> list[Any]:
    return [item.get("purpose"), item.get("stance"), item.get("confidence")]


def _ctx_text(item: dict[str, Any]) -> str | None:
    ctx = item.get("context")
    current = ctx.get("current") if isinstance(ctx, dict) else None
    return current.get("text") if isinstance(current, dict) else None


def _join(values: list[Any]) -> str:
    return ",".join(sorted({str(v) for v in values if v}))


def columnar_rows(result: dict[str, Any]) -> Table:
    """Result shaped {columns, rows, total?, truncated?} (sql, search, rank, related)."""
    columns = list(result["columns"])
    rows = [[r[c] for c in columns] if isinstance(r, dict) else list(r) for r in result["rows"]]
    notes = []
    if result.get("truncated"):
        total = result.get("total")
        cut = f"{total - len(rows)} rows cut, " if isinstance(total, int) else ""
        notes.append(f"truncated: {cut}showing {len(rows)} of {total if total is not None else '?'} rows")
    return Table(columns, rows, notes)


sql_rows = search_rows = rank_rows = related_rows = columnar_rows


SCHEMA_NOTE = "start with the agent views; schema NAME… shows types"


def schema_rows(result: dict[str, Any], names: list[str] | None = None) -> Table:
    """`schema`: one row per table/view (agent views, other views, tables); with names, one row per column of each named one."""
    views = {v["name"]: v for v in result["views"]}
    tables = sorted(result["tables"], key=lambda t: t["name"])
    if names:
        known = {**{t["name"]: ("table", t) for t in tables}, **{n: ("view", v) for n, v in views.items()}}
        rows = []
        for name in dict.fromkeys(names):
            kind, item = known[name]
            rows += [[kind, name, c["name"], c["type"]] for c in item["columns"]]
        return Table(["kind", "table", "column", "type"], rows)
    entries = [("agent view", views[n]) for n in AGENT_VIEWS if n in views]
    entries += [("view", views[n]) for n in sorted(views) if n not in AGENT_VIEWS]
    entries += [("table", t) for t in tables]
    rows = []
    for kind, item in entries:
        cols = ",".join(c["name"] for c in item["columns"])
        if len(cols) > 200:
            cols = cols[:199] + "…"
        rows.append([kind, item["name"], len(item["columns"]), cols])
    return Table(["kind", "name", "n_cols", "columns"], rows, [SCHEMA_NOTE])


def publication_rows(item: dict[str, Any]) -> Table:
    """One-row table of a publication record (id, revision, state, year, authors, S2 fields, venue, abstract, title)."""
    authors = item.get("authors") or []
    names = "; ".join(authors) if all(isinstance(x, str) for x in authors) else authors
    cols = ["publication_id", "revision_id", "state", "year", "authors", "external", "s2_cites", "manifest", "venue", "abstract", "title"]
    row = [item.get("publication_id"), item.get("revision_id"), item.get("state"), item.get("year"), names,
           item.get("external"), item.get("s2_cites"), item.get("manifest"), item.get("venue"),
           item.get("abstract"), item.get("title")]
    return Table(cols, [row])


def citations_rows(occurrences: list[dict[str, Any]]) -> Table:
    """Table of a publication's in-text citation occurrences, one row per occurrence and cited reference."""
    rows = []
    for occ in occurrences:
        for ref in occ.get("references") or [{}]:
            rows.append([occ.get("occurrence_id"), ref.get("reference_id"), ref.get("target_publication_id"),
                         *_judged(occ), occ.get("resolution_state"), occ.get("visible_text"),
                         occ.get("claim"), _ctx_text(occ)])
    return Table(["occurrence_id", "reference_id", "target_id", "purpose", "stance", "confidence",
                  "resolution_state", "visible_text", "claim", "text"], rows)


def references_rows(refs: list[dict[str, Any]], contexts: bool = False) -> Table:
    """Table of a bibliography: one row per reference with its link target and mention counts, or with
    `contexts` one row per citing context."""
    rows = []
    if contexts:
        for ref in refs:
            link = ref.get("link") or {}
            for ctx in ref.get("contexts") or [{}]:
                rows.append([ref.get("reference_id"), link.get("publication_id"), ctx.get("occurrence_id"),
                             *_judged(ctx), link.get("method"), ref.get("printed_text"),
                             ctx.get("claim"), _ctx_text(ctx)])
        cols = ["reference_id", "target_id", "occurrence_id", "purpose", "stance", "confidence",
                "method", "printed_text", "claim", "text"]
    else:
        for ref in refs:
            link = ref.get("link") or {}
            ctxs = ref.get("contexts") or []
            rows.append([ref.get("reference_id"), link.get("publication_id"), link.get("method"), len(ctxs),
                         _join([c.get("purpose") for c in ctxs]), _join([c.get("stance") for c in ctxs]),
                         ref.get("printed_text")])
        cols = ["reference_id", "target_id", "method", "mentions", "purposes", "stances", "printed_text"]
    return Table(cols, rows)


def cited_by_rows(result: dict[str, Any], target_id: str, contexts: bool = False,
                  with_contexts_only: bool = False, offset: int = 0) -> Table:
    """Table of the publications citing `target_id`: one row per citer, or with `contexts` one row per
    citing context. A note says how to page on when the result was truncated."""
    rows = []
    if contexts:
        for c in result["citing"]:
            for ctx in c.get("contexts") or [{}]:
                if with_contexts_only and not ctx:
                    continue
                rows.append([c.get("citing_publication_id"), target_id, ctx.get("occurrence_id"), *_judged(ctx),
                             c.get("source"), c.get("citing_year"), c.get("citing_title"),
                             ctx.get("claim"), _ctx_text(ctx)])
        cols = ["citing_id", "target_id", "occurrence_id", "purpose", "stance", "confidence",
                "source", "year", "title", "claim", "text"]
    else:
        for c in result["citing"]:
            ms = c.get("mentions") or []
            rows.append([c.get("citing_publication_id"), c.get("source"), c.get("state"), c.get("citing_year"),
                         c.get("method"), c.get("confidence"), c.get("occurrences"),
                         _join([m.get("purpose") for m in ms]), _join([m.get("stance") for m in ms]),
                         c.get("citing_title")])
        cols = ["citing_id", "source", "state", "year", "method", "confidence", "occurrences",
                "purposes", "stances", "title"]
    notes, info = [], []
    if result.get("truncated"):
        notes.append(f"{len(result['citing'])} of {result['total']} shown; use --offset "
                     f"{offset + len(result['citing'])} for more")
    if result.get("by_stance"):
        info.append(f"by_purpose={compact(result.get('by_purpose'))} by_stance={compact(result['by_stance'])}")
    return Table(cols, rows, notes, info)


SUMMARY_COLUMNS = ["scope", "section_id", "heading", "level", "status", "summary", "evidence"]


def summaries_rows(result: dict[str, Any]) -> Table:
    """Shared by the CLI and MCP: heading indented by (level - 1) * 2 spaces, evidence as unit ranges."""
    rows = []
    if result.get("paper"):
        p = result["paper"]
        rows.append(["paper", None, None, None, p.get("status"), p.get("summary"), cell(rangify(p.get("evidence")))])
    for s in result.get("sections") or []:
        heading = (s.get("heading") or "").lstrip("# ")
        level = s.get("level")
        if heading and level:
            heading = " " * (2 * (int(level) - 1)) + heading
        rows.append(["section", s.get("section_id"), heading or None, level, s.get("status"), s.get("summary"),
                     cell(rangify(s.get("evidence")))])
    return Table(list(SUMMARY_COLUMNS), rows)


def analysis_rows(records: list[dict[str, Any]]) -> Table:
    rows = [[r.get("record_id"), r.get("kind"), r.get("status"), r.get("payload")] for r in records]
    return Table(["record_id", "kind", "status", "payload"], rows)


def tsv_cell(value: Any) -> str:
    """One TSV field: None -> "", bools lower-case, scalar lists comma-joined, nested values compact JSON; tabs/newlines -> space."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)) and all(isinstance(v, (str, int, float)) for v in value):
        text = ",".join(str(v) for v in value)
    elif isinstance(value, (dict, list, tuple)):
        text = compact(value)
    else:
        text = str(value)
    return re.sub(r"[\t\r\n]+", " ", text)


def render_tsv(table: Table) -> str:
    """Header line plus one line per row, each newline-terminated (shared by the CLI and the script engine)."""
    return "\n".join(["\t".join(table.columns), *("\t".join(tsv_cell(v) for v in row) for row in table.rows)]) + "\n"


def table_text(table: Table) -> str:
    """The script engine's output form of a table: TSV, then its notes and info as `# ` lines."""
    return render_tsv(table) + "".join(f"# {n}\n" for n in [*table.notes, *table.info])

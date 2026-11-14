"""Command registry: every read command is defined once (argparse spec, handler -> Table, column docs).

The CLI parser (cli.py), the script engine (engine.py: built-ins, guard allowlist) and the guide's command table are
generated from REGISTRY. This module holds the registry plumbing and the query/graph handlers; the session, grounding
and reading handlers live in sessions.py, grounding.py and reading.py."""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from . import grounding, reading, rows, search_index, sessions
from .chain import ChainError
from .cmdbase import CliError
from .config import Settings, env_value
from .query import AGENT_VIEWS, QueryService
from .sessions import log_search
from .tablechain import apply_table_chain

STUBS = ["s2_stub", "legacy_stub"]


def default_service() -> QueryService:
    root = Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))
    return QueryService(Settings(root).corpus_database)


@dataclass
class Arg:
    """One argparse argument of a command: its flag/positional names and the keyword options for add_argument."""

    names: tuple[str, ...]
    kw: dict[str, Any] = field(default_factory=dict)

    def __init__(self, *names: str, **kw: Any) -> None:
        self.names, self.kw = names, kw


@dataclass
class Command:
    """Definition of one read command: name, help, arguments, handler returning a Table, and documented columns."""

    name: str
    help: str
    args: list[Arg]
    handler: Callable[[Any, argparse.Namespace, "rows.Table | None"], rows.Table]
    columns: dict[str, str]
    ids_from_stdin: bool = False      # `-` among the positionals = the ids of the piped table
    id_list: bool = False             # positional takes many ids (one call) instead of one id (one call per id)
    chain: bool = False               # the CLI offers --py (a row chain over the handler's table)
    page: tuple[str, int] | None = None   # (limit attribute, rows) the handler fetches under --py, whatever the user passed


def add_arguments(parser: argparse.ArgumentParser, cmd: Command, common: bool = True) -> None:
    """cmd's flags on `parser`; common=True adds --json (and --py where the command has a chain form)."""
    if common:
        parser.add_argument("--json", action="store_true", help="JSON lines (one object per row)")
        if cmd.chain:
            parser.add_argument("--py", metavar="CHAIN", help="post-process rows with a chain, e.g. 'where(year>2020)[:5]'")
    for a in cmd.args:
        parser.add_argument(*a.names, **a.kw)


def run_command(cmd: Command, svc: Any, ns: argparse.Namespace, stdin: "rows.Table | None" = None,
                session_dir: Path | None = None, stdin_text: str | None = None) -> rows.Table:
    """The command's Table; with --py (CLI) the chain is applied to it, fetched with the command's large internal page.
    session_dir (the run engine's key dir) reaches the handlers as `ns.session_dir`, per call: never state on svc."""
    ns.session_dir = session_dir
    ns.stdin_text = stdin_text      # raw stdin of the call (only `check` reads it)
    if not (getattr(ns, "py", None) and cmd.chain):
        return cmd.handler(svc, ns, stdin)
    if cmd.page:
        setattr(ns, *cmd.page)
    try:
        table = cmd.handler(svc, ns, stdin)
    except (CliError, ValueError, ChainError):
        raise
    except Exception:
        raise ChainError(f"internal error in chain step {cmd.name}") from None
    return apply_table_chain(table, ns.py, svc)


# ------------------------------------------------------------------ handlers

def _stubs(ns) -> list[str] | None:
    return STUBS if ns.no_stubs else None


def _schema(svc, ns, stdin):
    result = svc.schema()
    known = {t["name"] for key in ("tables", "views") for t in result[key]}
    missing = [n for n in ns.names if n not in known]
    if missing:
        raise CliError(f"unknown table or view: {', '.join(missing)} (agent views: {', '.join(AGENT_VIEWS)})")
    return rows.schema_rows(result, ns.names or None)


def _sql(svc, ns, stdin):
    return rows.sql_rows(svc.sql(ns.query, max_rows=ns.max_rows))


def _terms(ns):
    return ns.terms if len(ns.terms) > 1 else ns.terms[0]


def _open_idx(svc):
    """(index, stale note) or (None, None): the sidecar next to the corpus, opened read-only for this call."""
    path = getattr(svc, "path", None)
    idx = search_index.open_index(search_index.sidecar_path(path)) if path else None
    if idx is None:
        return None, None
    con = svc.connect()
    try:
        stale = search_index.is_stale(idx, con)
    finally:
        con.close()
    return idx, (search_index.stale_note(idx) if stale else None)


def _search(svc, ns, stdin):
    idx, note = _open_idx(svc)
    if idx is None:       # no sidecar: today's substring search, byte-identical
        table = rows.search_rows(svc.search(_terms(ns), limit=ns.limit, exclude_states=_stubs(ns)))
        log_search(ns, "search", " ".join(ns.terms), table)
        return table
    terms = [t.strip() for t in ns.terms if t.strip()]
    if not terms:
        raise CliError("query must not be empty")
    if not 1 <= ns.limit <= 100:
        raise CliError("limit must be between 1 and 100")
    with idx:
        result = search_index.ranked_papers(idx, terms, ns.limit, svc.hidden_states(_stubs(ns)))
    table = rows.Table(result["columns"], result["rows"], [note] if note else [])
    log_search(ns, "search", " ".join(terms), table)
    return table


def _passages(svc, ns, stdin):
    ids = [i for i in (ns.ids or []) if i != "-"] or None
    query = " ".join(ns.query).strip()
    if not query:
        raise CliError("query must not be empty")
    if not 1 <= ns.top <= 200:
        raise CliError("--top must be between 1 and 200")
    idx, note = _open_idx(svc)
    if idx is not None:
        with idx:
            result = search_index.passages(idx, query, ids, ns.top, ns.by_pub, ns.count)
        table = rows.Table(result["columns"], result["rows"], [note] if note else [])
        log_search(ns, "passages", query, table)
        return table
    if ns.count:
        raise CliError("--count needs the index: paperclaw index")
    con = svc.connect()
    try:
        result = search_index.fallback_passages(con, query, ids, ns.top, ns.by_pub)
    finally:
        con.close()
    table = rows.Table(result["columns"], result["rows"], ["index missing: substring fallback (no ranking); paperclaw index"])
    log_search(ns, "passages", query, table)
    return table


def _pub(svc, ns, stdin):
    item = svc.publication(ns.id)
    if item is None:
        raise CliError(f"unknown publication id: {ns.id}")
    return rows.publication_rows(item)


def _rev(ns) -> dict:
    """``--revision R`` as reader kwargs (audit of a non-representative revision); empty without the flag."""
    rev = getattr(ns, "revision", None)
    return {"revision": rev} if rev else {}


def _citations(svc, ns, stdin):
    return rows.citations_rows(svc.citations(ns.id, **_rev(ns)))


def _refs(svc, ns, stdin):
    return rows.references_rows(svc.references(ns.id, **_rev(ns)), contexts=ns.contexts)


def _include_s2(ns) -> bool:
    return not (ns.no_s2 or ns.printed_only)


def _cited_by(svc, ns, stdin):
    result = svc.cited_by(ns.id, limit=ns.limit, include_contexts=ns.contexts, include_s2=_include_s2(ns), offset=ns.offset)
    return rows.cited_by_rows(result, ns.id, contexts=ns.contexts, with_contexts_only=ns.with_contexts_only, offset=ns.offset)


def _rank(svc, ns, stdin):
    return rows.rank_rows(svc.rank(seeds=ns.seeds or None, limit=ns.limit, reverse=ns.reverse, include_s2=not ns.no_s2,
                                   exclude_states=_stubs(ns)))


def _related(svc, ns, stdin):
    return rows.related_rows(svc.related(ns.seeds, method=ns.method, limit=ns.limit, include_s2=not ns.no_s2,
                                         exclude_states=_stubs(ns)))


def _summaries(svc, ns, stdin):
    return rows.summaries_rows(svc.summaries(ns.id, **_rev(ns)))


def _analysis(svc, ns, stdin):
    return rows.analysis_rows(svc.analysis(ns.id, kind=ns.kind))


# ------------------------------------------------------------------ registry

_NO_STUBS = Arg("--no-stubs", action="store_true", help="hide stub rows (the graph still uses them)")
_NO_S2 = Arg("--no-s2", action="store_true")
_REVISION = Arg("--revision", metavar="R", help="audit: rows of revision R instead of the representative one (schema v10)")
_JUDGED = {"purpose": "judged purpose of the mention", "stance": "judged stance", "confidence": "judge confidence",
           "claim": "the claim the mention supports", "text": "sentence containing the mention"}

_COMMANDS = [
    Command("schema", "agent views, other views, tables (no args); `schema NAME...` gives the columns", [Arg("names", nargs="*")], _schema,
            {"kind": "agent view, view or table", "name": "table/view name", "n_cols": "column count",
             "columns": "column names (cut at 200 chars)", "table": "table/view name (schema NAME...)",
             "column": "column name (schema NAME...)", "type": "SQL type (schema NAME...)"},
            chain=True),
    Command("sql", "one read-only SELECT", [Arg("query"), Arg("--max-rows", type=int, default=50)], _sql,
            {"*": "the SELECT's own columns"}, chain=True, page=("max_rows", 500)),
    Command("search", "ranked (BM25 over title/abstract/authors when the index exists, else title/id substring); several terms = union",
            [Arg("terms", nargs="+"), Arg("--limit", type=int, default=20),
             Arg("--no-stubs", action="store_true", help="hide s2_stub/legacy_stub rows")], _search,
            {"id": "publication id", "year": "year", "first_author": "first author", "n_authors": "author count",
             "state": "publication state", "title": "title", "score": "BM25 score (only with the index)"},
            chain=True, page=("limit", 100)),
    Command("passages", "full-text passages (BM25 over text lines; substring fallback without the index)",
            [Arg("query", nargs="+"), Arg("--in", dest="ids", nargs="+", metavar="ID", help="only these papers (`-` = piped ids)"),
             Arg("--top", type=int, default=20), Arg("--by-pub", action="store_true", help="best line per paper, plus hits"),
             Arg("--count", action="store_true", help="matching lines per paper")], _passages,
            {"id": "publication id", "src": "locator <pub>:L<n> (read/context take it)", "section": "section id",
             "heading": "section heading", "snippet": "line text", "score": "BM25 score", "hits": "matching lines (--by-pub)",
             "n_lines": "matching lines (--count)"}, ids_from_stdin=True, id_list=True),
    Command("outline", "section outline of a paper", [Arg("id"), Arg("--level", type=int, help="deepest level shown"), _REVISION], reading.outline,
            {"section_id": "section id", "level": "heading level", "heading": "heading", "lines": "line ranges (L29-L46)",
             "n_lines": "line count"}, ids_from_stdin=True),
    Command("read", "lines from a locator: <pub>, <pub>:L12, <pub>:L12-L30, <pub>:S<section_id> or <pub>:abstract (the whole abstract)",
            [Arg("src"), Arg("--lines", type=int, default=40, help="window size for open-ended locators")], reading.read,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("context", "lines around <pub>:L<n>", [Arg("src"), Arg("-n", type=int, default=5, help="lines each side")], reading.context,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("section", "one section's lines", [Arg("id"), Arg("section_id", nargs="?"), Arg("--lines", type=int, default=40)], reading.section,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("start", "new session key (pass it as key= to run, and to subagents); prunes sessions older than 7 days",
            [Arg("--label", default="", help="free text")], sessions.start, {"key": "session key", "label": "label"}),
    Command("unread", "line ranges of a paper not yet read in this session", [Arg("id")], sessions.unread,
            {"publication_id": "publication id", "unread": "line ranges (L1-L28, L47-L120)", "n_unread": "lines unread",
             "n_lines": "lines in the text"}, ids_from_stdin=True),
    Command("progress", "reading progress per paper in this session", [Arg("ids", nargs="*", help="ids or -; default: all read")], sessions.progress,
            {"publication_id": "publication id", "n_lines": "lines in the text", "n_read": "lines read", "pct": "percent read",
             "last_read": "UTC time of the last read"}, ids_from_stdin=True, id_list=True),
    Command("searches", "searches already run in this session, newest first", [Arg("--last", type=int, default=20)], sessions.searches,
            {"ts": "UTC time", "cmd": "search or passages", "query": "query text", "n_hits": "rows returned", "top_ids": "first 5 ids"}),
    Command("cite", "citation tags {src:<pub>:L<a>-L<b> \"quote\"} for locators (or `-` = the src column of the piped table)",
            [Arg("src", nargs="+")], grounding.cite, {"src": "locator", "tag": "tag to paste into the answer (empty: see the note)"},
            ids_from_stdin=True, id_list=True),
    Command("check", "verify the {src:...} tags (and untagged paragraphs) of the answer text given as run input",
            [], grounding.check, {"tag": "tag or untagged paragraph", "ok": "yes/no", "problem": "what is wrong"}),
    Command("pub", "publication metadata", [Arg("id")], _pub,
            {"publication_id": "publication id", "revision_id": "representative revision", "state": "state", "year": "year",
             "authors": "authors, '; '-joined", "external": "external ids (JSON)", "s2_cites": "S2 citation count",
             "manifest": "ingest manifest (JSON)", "venue": "venue", "abstract": "abstract", "title": "title"},
            ids_from_stdin=True, chain=True),
    Command("citations", "in-text citation occurrences", [Arg("id"), _REVISION], _citations,
            {"occurrence_id": "occurrence id", "reference_id": "reference entry", "target_id": "linked paper (empty if none)",
             **_JUDGED, "resolution_state": "marker resolution", "visible_text": "marker as printed"},
            ids_from_stdin=True, chain=True),
    Command("refs", "bibliography with link targets",
            [Arg("id"), Arg("--contexts", action="store_true", help="one row per in-text mention"), _REVISION], _refs,
            {"reference_id": "reference entry", "target_id": "linked paper (empty if none)", "method": "link method",
             "mentions": "in-text mention count", "purposes": "mention purposes", "stances": "mention stances",
             "printed_text": "reference as printed", "occurrence_id": "with --contexts", **_JUDGED},
            ids_from_stdin=True, chain=True),
    Command("cited-by", "publications citing this one",
            [Arg("id"), Arg("--limit", type=int, default=200), Arg("--offset", type=int, default=0),
             Arg("--contexts", action="store_true", help="one row per mention (up to 3 per citing paper)"), _NO_S2,
             Arg("--printed-only", action="store_true", help="alias of --no-s2 (faster on big seeds)"),
             Arg("--with-contexts-only", action="store_true", help="with --contexts: drop citers without contexts")],
            _cited_by,
            {"citing_id": "citing paper", "target_id": "cited paper (with --contexts)", "source": "printed or s2",
             "state": "citer state", "year": "citer year", "method": "link method", "confidence": "link confidence",
             "occurrences": "mention count", "purposes": "mention purposes", "stances": "mention stances",
             "title": "citer title", "occurrence_id": "with --contexts", **_JUDGED},
            ids_from_stdin=True, chain=True, page=("limit", 1000)),
    Command("rank", "PageRank over the citation graph",
            [Arg("seeds", nargs="*"), Arg("--limit", type=int, default=50), Arg("--reverse", action="store_true"), _NO_S2,
             _NO_STUBS], _rank,
            {"rank": "position", "id": "publication id", "score": "relative PageRank", "state": "state", "year": "year",
             "first_author": "first author", "title": "title", "in_printed": "incoming printed edges",
             "in_s2": "incoming S2 edges"}, ids_from_stdin=True, id_list=True, chain=True, page=("limit", 300)),
    Command("related", "papers related to all seeds",
            [Arg("seeds", nargs="+"), Arg("--method", choices=["cocited", "coupling"], default="cocited"),
             Arg("--limit", type=int, default=50), _NO_S2, _NO_STUBS], _related,
            {"rank": "position", "id": "publication id", "shared": "shared links", "seeds": "seed indexes", "state": "state",
             "year": "year", "first_author": "first author", "title": "title"},
            ids_from_stdin=True, id_list=True, chain=True, page=("limit", 300)),
    Command("summaries", "paper and section summaries", [Arg("id"), _REVISION], _summaries,
            {"scope": "paper or section", "section_id": "section id", "heading": "heading, indented by level",
             "level": "heading level", "status": "summary status", "summary": "summary text",
             "evidence": "evidence line ranges (L29-L46, L103)"}, ids_from_stdin=True, chain=True),
    Command("analysis", "analysis records", [Arg("id"), Arg("--kind")], _analysis,
            {"record_id": "record id", "kind": "record kind", "status": "status", "payload": "JSON payload"},
            ids_from_stdin=True, chain=True),
    Command("text", "stored full text: L-anchored lines by range or section",
            [Arg("id"), Arg("--lines", metavar="RANGE", help='"L29-L46, L103" or "29-46"; default: whole text, 200 lines per reply'),
             Arg("--section", metavar="SECTION_ID", help="one section's lines (not with --lines)")], reading.text,
            {"line": "line anchor (L29)", "text": "line text"}),
]

REGISTRY: dict[str, Command] = {c.name: c for c in _COMMANDS}
READ_COMMANDS = frozenset({"text", "read", "context", "section"})   # per-line cap 2000 instead of 300


def lookup(name: str) -> Command | None:
    return REGISTRY.get(name)

"""Reading commands: `outline`, `read`, `context`, `section`, `text` (line windows over a publication's stored text)."""
from __future__ import annotations

import json
import re

from . import rows
from .cmdbase import CliError, abstract_text, src_locator
from .corpus import revision_scope_sql, schema_version
from .query import unit_ranges
from .sessions import log_read


def outline(svc, ns, stdin):
    """Command `outline`: a publication's sections up to `ns.level`. Table (section_id, level, heading, lines,
    n_lines); an unknown publication raises CliError."""
    con = svc.connect()
    try:
        info = con.execute("SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'sections' AND column_name = 'level'").fetchone()[0]
        level = "level" if info else "NULL"
        scope, params = revision_scope_sql(schema_version(con), "s", revision=getattr(ns, "revision", None))
        found = con.execute(f"SELECT section_id, {level}, heading, source_units FROM sections s WHERE publication_id = ? AND {scope} ORDER BY ordinal",
                            [ns.id, *params]).fetchall()
    finally:
        con.close()
    out = []
    for sid, lvl, heading, units in found:
        if ns.level is not None and lvl is not None and lvl > ns.level:
            continue
        units = json.loads(units) if isinstance(units, str) else (units or [])
        out.append([sid, lvl, heading, unit_ranges([str(u) for u in units]) if units else None, len(units)])
    if not out and svc.publication(ns.id) is None:
        raise CliError(f"unknown publication id: {ns.id}")
    notes = [f"no sections stored for {ns.id}; read {ns.id}:L1 for its lines"] if not found else []
    return rows.Table(["section_id", "level", "heading", "lines", "n_lines"], out, notes)


def _no_text(svc, pub: str, error: str):
    """Raise the text error; when the paper has no full text but an abstract, point at `read PUB:abstract`."""
    if error.startswith("no stored text"):
        item = svc.publication(pub)
        if item and str(item.get("abstract") or "").strip():
            error += f"; try read {pub}:abstract"
    raise CliError(error)


def _window(svc, pub: str, start: int, end: int | None, n: int, section_id: str | None = None,
            ns=None, cmd: str = "read") -> rows.Table:
    """Lines from `start` (to `end`, else n lines) or one section; `# next: read <pub>:L<m>` when more remain."""
    if section_id is not None:
        result = svc.text(pub, section_id=section_id)
    else:
        hi = end if end is not None else start + n - 1
        result = svc.text(pub, lines=f"L{start}-L{hi}")
    if "error" in result:
        _no_text(svc, pub, result["error"])
    body = [e.split(" ", 1) for e in result["lines"]]
    nxt = None
    if section_id is not None and len(body) > n:
        body, nxt = body[:n], int(body[n][0][1:])
    elif result.get("truncated"):
        nxt = int(re.match(r"L(\d+)", result["next"]).group(1))
    elif end is None and section_id is None and body and int(body[-1][0][1:]) < (result["n_lines"] or 0):
        nxt = int(body[-1][0][1:]) + 1
    notes = [f"next: read {pub}:L{nxt}"] if nxt else []
    table = rows.Table(["line", "text"], body, notes,
                       [f"{pub}: {result['n_lines']} lines, source {result['source']}, revision {result['revision_id']}"])
    if ns is not None:
        log_read(ns, pub, table, cmd)
    return table


def _abstract_parts(text: str, limit: int = 1500) -> list[str]:
    """Whole abstract in chunks of at most `limit` chars, split at sentence boundaries (long sentences at spaces)."""
    parts, cur = [], ""
    for sent in re.split(r"(?<=[.!?])\s+", " ".join(text.split())):
        while len(sent) > limit:
            cut = sent.rfind(" ", 0, limit) or limit
            cut = cut if cut > 0 else limit
            sent, rest = sent[:cut], sent[cut:].lstrip()
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(sent)
            sent = rest
        if cur and len(cur) + 1 + len(sent) > limit:
            parts.append(cur)
            cur = ""
        cur = f"{cur} {sent}".strip()
    if cur:
        parts.append(cur)
    return parts


def read(svc, ns, stdin):
    """Command `read`: lines for a locator (`<pub>:L12-L30`, `:S<section>`), or the abstract split into
    parts (table part, text)."""
    loc = src_locator(ns.src)
    if loc["field"] == "abstract":
        pub = loc["publication_id"]
        parts = _abstract_parts(abstract_text(svc, pub))
        return rows.Table(["part", "text"], [[i, p] for i, p in enumerate(parts, 1)],
                          [f'tag as {{src:{pub}:abstract "quote"}}'], [f"{pub}: abstract, {len(parts)} parts"])
    return _window(svc, loc["publication_id"], loc["start"] or 1, loc["end"], ns.lines, loc["section_id"], ns, "read")


def context(svc, ns, stdin):
    """Command `context`: the lines around a line locator, `ns.n` lines on each side, with a note naming the centre."""
    loc = src_locator(ns.src)
    if loc["field"]:
        raise CliError("context needs a line locator: <pub>:L12 (for the abstract: read <pub>:abstract)")
    if loc["start"] is None:
        raise CliError("context needs a line locator: <pub>:L12")
    lo = max(1, loc["start"] - ns.n)
    table = _window(svc, loc["publication_id"], lo, (loc["end"] or loc["start"]) + ns.n, ns.n, ns=ns, cmd="context")
    return table._replace(notes=[f"center L{loc['start']}", *table.notes])


def section(svc, ns, stdin):
    """Command `section`: the lines of one section, given as `<pub> <section_id>` or `<pub>:S<section_id>`."""
    if ns.section_id is None:
        loc = src_locator(ns.id)
        if loc["section_id"] is None:
            raise CliError("section needs <pub> <section_id> or <pub>:S<section_id>")
        return _window(svc, loc["publication_id"], 1, None, ns.lines, loc["section_id"], ns, "section")
    return _window(svc, ns.id, 1, None, ns.lines, ns.section_id, ns, "section")


def text(svc, ns, stdin):
    """Command `text`: stored full text by `--lines` or `--section` (not both). Table (line, text); a note gives the
    continuation range when the output was truncated."""
    if ns.lines and ns.section:
        raise CliError("use --lines or --section, not both")
    result = svc.text(ns.id, lines=ns.lines, section_id=ns.section)
    if "error" in result:
        _no_text(svc, ns.id, result["error"])
    body = [entry.split(" ", 1) for entry in result["lines"]]  # "L<n> text" -> ["L<n>", "text"]
    notes = [f'truncated: continue with --lines "{result["next"]}"'] if result.get("truncated") else []
    info = [f"{ns.id}: {result['n_lines']} lines, source {result['source']}, revision {result['revision_id']}"]
    return rows.Table(["line", "text"], body, notes, info)

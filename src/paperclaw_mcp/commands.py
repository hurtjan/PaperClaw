"""Command registry: every read command is defined once (argparse spec, handler -> Table, column docs).

The CLI parser (cli.py), the script engine (engine.py: built-ins, guard allowlist) and the guide's command table are
generated from REGISTRY. Handlers wrap the existing rows.*_rows; column names are unchanged."""
from __future__ import annotations

import argparse
import bisect
import fcntl
import json
import os
import re
import shutil
import time
import uuid
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from . import rows, search_index
from .config import Settings, env_value
from .corpus import publication_text_info, read_publication_lines, revision_scope_sql, schema_version
from .markup import strip_markers
from .query import AGENT_VIEWS, QueryService, chain_table, unit_ranges

STUBS = ["s2_stub", "legacy_stub"]


class CliError(Exception):
    """A user-facing failure: printed to stderr without a traceback."""


def default_service() -> QueryService:
    root = Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))
    return QueryService(Settings(root).corpus_database)


@dataclass
class Arg:
    names: tuple[str, ...]
    kw: dict[str, Any] = field(default_factory=dict)

    def __init__(self, *names: str, **kw: Any) -> None:
        self.names, self.kw = names, kw


@dataclass
class Command:
    name: str
    help: str
    args: list[Arg]
    handler: Callable[[Any, argparse.Namespace, "rows.Table | None"], rows.Table]
    columns: dict[str, str]
    ids_from_stdin: bool = False      # `-` among the positionals = the ids of the piped table
    id_list: bool = False             # positional takes many ids (one call) instead of one id (one call per id)
    aliases: tuple[str, ...] = ()
    chain: Callable[[Any, argparse.Namespace], tuple[str, dict[str, Any], bool]] | None = None   # (tool, args, contexts) for --py


def add_arguments(parser: argparse.ArgumentParser, cmd: Command, common: bool = True) -> None:
    """cmd's flags on `parser`; common=True adds --json (and --py where the command has a chain form)."""
    if common:
        parser.add_argument("--json", action="store_true", help="JSON lines (one object per row)")
        if cmd.chain is not None:
            parser.add_argument("--py", metavar="CHAIN", help="post-process rows with a chain, e.g. 'where(year>2020)[:5]'")
    for a in cmd.args:
        parser.add_argument(*a.names, **a.kw)


def run_command(cmd: Command, svc: Any, ns: argparse.Namespace, stdin: "rows.Table | None" = None,
                session_dir: Path | None = None, stdin_text: str | None = None) -> rows.Table:
    """The command's Table; with --py (CLI) the chain is applied to the fetched rows.
    session_dir (the run engine's key dir) reaches the handlers as `ns.session_dir`, per call: never state on svc."""
    ns.session_dir = session_dir
    ns.stdin_text = stdin_text      # raw stdin of the call (only `check` reads it)
    if getattr(ns, "py", None) and cmd.chain is not None:
        tool, args, contexts = cmd.chain(svc, ns)
        return chain_table(svc, tool, ns.py, args, contexts=contexts)
    return cmd.handler(svc, ns, stdin)


# ------------------------------------------------------------------ session state

SESSION_TTL = timedelta(days=7)
_READS = ("ts", "pub", "start", "end", "cmd")
_SEARCHES = ("ts", "cmd", "query", "n_hits", "top_ids")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sdir(ns) -> Path | None:
    return getattr(ns, "session_dir", None)


def _append(sdir: Path | None, name: str, header: tuple[str, ...], values: list[Any]) -> None:
    """One TSV line under flock; a failure never fails the command."""
    if sdir is None:
        return
    try:
        sdir.mkdir(parents=True, exist_ok=True)
        line = "\t".join(re.sub(r"[\t\r\n]+", " ", str(v)) for v in values) + "\n"
        with open(sdir / name, "a+", encoding="utf-8") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            try:
                if fh.tell() == 0:
                    fh.write("\t".join(header) + "\n")
                fh.write(line)
                fh.flush()
            finally:
                fcntl.flock(fh, fcntl.LOCK_UN)
    except OSError:
        pass


def _log_read(ns, pub: str, table: rows.Table, cmd: str) -> None:
    nums = [int(r[0][1:]) for r in table.rows if isinstance(r[0], str) and re.fullmatch(r"L\d+", r[0])]
    if nums:
        _append(_sdir(ns), "reads.tsv", _READS, [_now(), pub, min(nums), max(nums), cmd])


def _log_search(ns, cmd: str, query: str, table: rows.Table) -> None:
    key = next((c for c in ("id", "publication_id") if c in table.columns), None)
    k = table.columns.index(key) if key else 0
    ids = [str(r[k]) for r in table.rows[:5]] if table.rows else []
    _append(_sdir(ns), "searches.tsv", _SEARCHES, [_now(), cmd, query, len(table.rows), ",".join(ids)])


def _load(sdir: Path | None, name: str) -> list[dict[str, str]]:
    if sdir is None or not (sdir / name).is_file():
        return []
    try:
        with open(sdir / name, encoding="utf-8") as fh:
            fcntl.flock(fh, fcntl.LOCK_SH)
            lines = fh.read().splitlines()
    except OSError:
        return []
    if not lines:
        return []
    head = lines[0].split("\t")
    return [dict(zip(head, ln.split("\t"))) for ln in lines[1:] if ln]


def _session_dir_for(ns) -> Path:
    from .engine import session_dir
    return _sdir(ns) or session_dir(None)


def _merged_reads(sdir: Path, pub: str) -> list[list[int]]:
    spans = sorted([int(r["start"]), int(r["end"])] for r in _load(sdir, "reads.tsv") if r.get("pub") == pub)
    merged: list[list[int]] = []
    for lo, hi in spans:
        if merged and lo <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return merged


def _n_lines(svc, pub: str) -> int:
    result = svc.text(pub, lines="L1-L1")
    if "error" in result:
        raise CliError(result["error"])
    return int(result["n_lines"] or 0)


def _fmt(lo: int, hi: int) -> str:
    return f"L{lo}" if lo == hi else f"L{lo}-L{hi}"


def _start(svc, ns, stdin):
    from .engine import overflow_root
    root = overflow_root()
    key = f"q{uuid.uuid4().hex[:8]}"
    notes: list[str] = []
    keep = {"default", key}
    if _sdir(ns) is not None:
        keep.add(_sdir(ns).name)             # never the caller's own session
    try:
        (root / key).mkdir(parents=True, exist_ok=True)
        (root / key / "meta.json").write_text(json.dumps({"label": ns.label or "", "created": _now()}), encoding="utf-8")
        entries = list(root.iterdir())
    except OSError as exc:
        notes.append(f"session dir not writable: {exc}")
        entries = []
    cutoff = time.time() - SESSION_TTL.total_seconds()
    for d in entries:
        try:
            if not d.is_dir() or d.name in keep or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", d.name):
                continue
            newest = max([d.stat().st_mtime, *(f.stat().st_mtime for f in d.iterdir())])
            if newest < cutoff:
                shutil.rmtree(d, ignore_errors=True)
        except OSError:
            continue
    notes.append(f"pass key={key} to run (CLI: run --key {key}) and to subagents")
    return rows.Table(["key", "label"], [[key, ns.label or ""]], notes)


def _unread(svc, ns, stdin):
    _known_pub(svc, ns)
    n = _n_lines(svc, ns.id)
    gaps, nxt = [], 1
    for lo, hi in _merged_reads(_session_dir_for(ns), ns.id):
        if lo > nxt:
            gaps.append((nxt, min(lo - 1, n)))
        nxt = max(nxt, hi + 1)
    if nxt <= n:
        gaps.append((nxt, n))
    gaps = [(a, b) for a, b in gaps if a <= b]
    return rows.Table(["publication_id", "unread", "n_unread", "n_lines"],
                      [[ns.id, ", ".join(_fmt(a, b) for a, b in gaps), sum(b - a + 1 for a, b in gaps), n]])


def _progress(svc, ns, stdin):
    sdir = _session_dir_for(ns)
    log = _load(sdir, "reads.tsv")
    last: dict[str, str] = {}
    for r in log:
        last[r["pub"]] = max(last.get(r["pub"], ""), r["ts"])
    ids = [i for i in (ns.ids or []) if i != "-"] or sorted(last)
    out = []
    for pub in ids:
        n = _n_lines(svc, pub)
        read = sum(hi - lo + 1 for lo, hi in _merged_reads(sdir, pub))
        read = min(read, n) if n else read
        out.append([pub, n, read, int(100 * read / n) if n else 0, last.get(pub, "")])
    out.sort(key=lambda r: r[4], reverse=True)
    return rows.Table(["publication_id", "n_lines", "n_read", "pct", "last_read"], out)


def _searches(svc, ns, stdin):
    log = _load(_session_dir_for(ns), "searches.tsv")[::-1][:max(ns.last, 0)]
    return rows.Table(["ts", "cmd", "query", "n_hits", "top_ids"],
                      [[r.get("ts"), r.get("cmd"), r.get("query"), r.get("n_hits"), r.get("top_ids")] for r in log])


# ------------------------------------------------------------------ grounding: cite / check

_TAG = re.compile(r'\{src:([^\s:{}"]+):(?:L(\d+)(?:-L(\d+))?|(abstract))(?:\s+"([^"]{0,300})")?\s*\}')
MAX_CHECK_TAGS = 500
_MALFORMED = 'malformed tag (expected {src:<pub>:L<a>[-L<b>] "quote"} or {src:<pub>:abstract "quote"})'
_HEAD = re.compile(r'\{src:[^\s:{}"]+(?::L(\d+)(?:-L(\d+))?|:(abstract))?')


def _norm(text: str) -> str:
    """casefold; every non-alphanumeric character (quotes, dashes, punctuation) -> one space."""
    return re.sub(r"[\W_]+", " ", text.casefold()).strip()


def _lines_of(svc, pub: str, lo: int, hi: int) -> tuple[dict[int, str], int]:
    """{line_no: text} for lo..hi (clipped to the text) and n_lines. Raises CliError (unknown pub / no text)."""
    result = svc.text(pub, lines=f"L{lo}-L{hi}")
    if "error" in result:
        raise CliError(result["error"])
    out = {}
    for e in result["lines"]:
        a, _, t = e.partition(" ")
        out[int(a[1:])] = t
    return out, int(result["n_lines"] or 0)


def _cite(svc, ns, stdin):
    out, notes = [], []
    for src in ns.src:
        try:
            loc = search_index.parse_src(src)
            if loc["field"] == "abstract":
                _abstract(svc, loc["publication_id"])
                out.append([src, f'{{src:{loc["publication_id"]}:abstract}}'])
                continue
            if loc["start"] is None:
                raise CliError("needs a line locator <pub>:L12 or <pub>:L12-L30")
            a, b = loc["start"], loc["end"] or loc["start"]
            lines, n = _lines_of(svc, loc["publication_id"], a, min(b, a + 60))
            if b > n:
                raise CliError(f"line out of range (n_lines {n})")
            quote = " ".join(t.strip() for _, t in sorted(lines.items()))
            quote = quote.replace('"', "'")
            if len(quote) > 120:
                quote = quote[:120].rsplit(" ", 1)[0].rstrip() if " " in quote[:121] else quote[:120]
            quote = quote.strip()
            if len(_norm(quote).split()) < 3 and len(_norm(quote)) < 15:
                quote = ""          # check would refuse it as too short: cite the range without a quote
            out.append([src, f'{{src:{loc["publication_id"]}:L{a}-L{b}' + (f' "{quote}"}}' if quote else "}")])
        except (CliError, ValueError) as exc:
            out.append([src, ""])
            notes.append(f"{src}: {exc}")
    return rows.Table(["src", "tag"], out, notes)


class _Doc:
    """One publication's full text, normalised once: two joined variants (plain, and hyphen-break join) with line offsets."""

    def __init__(self, lines: list[str]) -> None:
        self.n = len(lines)
        self.variants = []
        for hyphen in (False, True):
            text, starts, nos, join_next = " ", [], [], False
            for no, raw in enumerate(lines, 1):
                piece = _norm(raw)
                if not piece:
                    continue
                if hyphen and join_next:
                    text = text[:-1] if text.endswith(" ") else text
                starts.append(len(text))
                nos.append(no)
                text += piece + " "
                join_next = raw.rstrip().endswith("-")
            self.variants.append((text, starts, nos))

    def spans(self, quote: str) -> list[tuple[int, int]]:
        """(first line, last line) of every occurrence of the quote; `...` / `…` parts must follow each other in order."""
        parts = [p for p in (_norm(x) for x in re.split(r"\.\.\.|\u2026", quote)) if p]
        found = []
        for text, starts, nos in self.variants:
            k = text.find(f" {parts[0]} ")
            while k >= 0:
                end, ok = k + len(parts[0]) + 1, True
                for part in parts[1:]:
                    j = text.find(f" {part} ", end - 1)
                    if j < 0:
                        ok = False
                        break
                    end = j + len(part) + 1
                if not ok:
                    break
                lo = nos[max(bisect.bisect_right(starts, k + 1) - 1, 0)]
                hi = nos[max(bisect.bisect_right(starts, end - 1) - 1, 0)]
                found.append((lo, hi))
                k = text.find(f" {parts[0]} ", k + 1)
        return found


def _load_doc(svc, pub: str) -> "_Doc | str":
    """The cached unit of `check`: a _Doc, or the problem text."""
    if svc.publication(pub) is None:
        return "unknown publication"
    con = svc._connect()
    try:
        info = publication_text_info(con, pub)
        if info is None:
            return "no stored text"
        body = dict(read_publication_lines(con, pub, 1, info["n_lines"] or None,
                                           revision_id=info["revision_id"] if info["source"] == "pipeline" else None))
    finally:
        con.close()
    return _Doc([strip_markers(body.get(i, "")) for i in range(1, int(info["n_lines"] or 0) + 1)])


def _abstract(svc, pub: str) -> str:
    """The paper's abstract (the `papers` view's source: publications.abstract). Raises CliError."""
    item = svc.publication(pub)
    if item is None:
        raise CliError(f"unknown publication id: {pub}")
    text = str(item.get("abstract") or "").strip()
    if not text:
        raise CliError(f"{pub} has no abstract")
    return text


def _load_abstract(svc, pub: str) -> "_Doc | str":
    try:
        return _Doc([_abstract(svc, pub)])
    except CliError as exc:
        return "unknown publication" if "unknown publication" in str(exc) else "no abstract"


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


def _malformed(text: str, pos: int) -> str:
    seg = text[pos:pos + 400]
    head = _HEAD.match(seg)
    if head is None or (head.group(1) is None and head.group(3) is None):
        return "needs a line locator"
    q = seg.find('"', head.end())
    if q < 0 or seg[head.end():q].strip():
        return _MALFORMED
    close = text.find('"', pos + q + 1)
    if close < 0:
        return "malformed tag"
    return "quote too long (max 300)" if close - (pos + q + 1) > 300 else _MALFORMED


def _check(svc, ns, stdin):
    text = getattr(ns, "stdin_text", None) or ""
    if not text.strip():
        raise CliError("check needs the answer text as input: run(..., input=<text>) or `paperclaw run --input FILE check`")
    out, docs, notes, n_tags, n_ok, n_bad, seen = [], {}, [], 0, 0, 0, 0
    pos = text.find("{src:")
    while pos >= 0:
        if seen >= MAX_CHECK_TAGS:
            notes.append(f"only the first {MAX_CHECK_TAGS} tags checked")
            break
        seen += 1
        m = _TAG.match(text, pos)
        if m is None:
            ends = [len(text)]
            if (i := text.find("}", pos)) >= 0:
                ends.append(i + 1)
            if (i := text.find("\n\n", pos)) >= 0:
                ends.append(i)
            if (i := text.find("{src:", pos + 1)) >= 0:
                ends.append(i)
            n_bad += 1
            out.append([text[pos:min(min(ends), pos + 60)], "no", _malformed(text, pos)])
            pos = text.find("{src:", pos + 5)
            continue
        n_tags += 1
        pub, quote_raw = m.group(1), m.group(5)
        problem, ok = "", "yes"
        if m.group(4):                       # {src:PUB:abstract "quote"}: checked against the normalised abstract
            if (pub, "abstract") not in docs:
                docs[(pub, "abstract")] = _load_abstract(svc, pub)
            doc = docs[(pub, "abstract")]
            if isinstance(doc, str):
                problem = doc
            elif not quote_raw or not _norm(quote_raw):
                problem = "no quote"
            else:
                quote = _norm(quote_raw)
                if len(quote.split()) < 3 and len(quote) < 15:
                    problem = "quote too short (min 3 words or 15 chars)"
                elif not doc.spans(quote_raw):
                    problem = "quote not found"
        else:
            a = int(m.group(2))
            b = int(m.group(3)) if m.group(3) else a
            a, b = min(a, b), max(a, b)
            if pub not in docs:
                docs[pub] = _load_doc(svc, pub)
            doc = docs[pub]
            if isinstance(doc, str):
                problem = doc
            elif a < 1 or b > doc.n:
                problem = f"line out of range (n_lines {doc.n})"
            elif not quote_raw or not _norm(quote_raw):
                problem = "no quote"
            else:
                quote = _norm(quote_raw)
                if len(quote.split()) < 3 and len(quote) < 15:
                    problem = "quote too short (min 3 words or 15 chars)"
                else:
                    spans = doc.spans(quote_raw)
                    if any(a <= lo and hi <= b for lo, hi in spans):
                        pass
                    elif any(lo <= b and hi >= a for lo, hi in spans):
                        lo, hi = next((lo, hi) for lo, hi in spans if lo <= b and hi >= a)
                        problem = f"quote runs past the range: found at {_fmt(lo, hi)}"
                    elif spans:
                        lo, hi = min(spans, key=lambda x: min(abs(x[0] - b), abs(x[1] - a)))
                        problem = f"quote found at {_fmt(lo, hi)}, outside {_fmt(a, b)}"
                    else:
                        problem = "quote not found"
        if problem and problem != "no quote":
            ok, n_bad = "no", n_bad + 1
        else:
            n_ok += 1
        out.append([m.group(0), ok, problem])
        pos = text.find("{src:", m.end())
    malformed = sum(1 for r in out if r[2].startswith(("malformed", "needs a line", "quote too long")))
    untagged = _untagged(text)
    for n, para in untagged:
        out.append([f"(paragraph {n}: {' '.join(para.split())[:60]}...)", "no", "no tag"])
    notes.insert(0, f"{n_tags + malformed} tags: {n_ok} ok, {n_bad} problems, {malformed} malformed; {len(untagged)} untagged paragraphs")
    return rows.Table(["tag", "ok", "problem"], out, notes)


def _untagged(text: str) -> list[tuple[int, str]]:
    body, fence = [], False
    for ln in text.splitlines():
        if ln.lstrip().startswith("```"):
            fence = not fence
            continue
        if not fence:
            body.append(ln)
    out = []
    for n, para in enumerate([p.strip() for p in re.split(r"\n\s*\n", "\n".join(body)) if p.strip()], 1):
        if _TAG.search(para) or len(para) < 80 or para[0] in "#|":
            continue
        toks = [t for t in re.split(r"[\s,;]+", para) if t]
        if all(re.fullmatch(r"[\w:.-]+", t) and re.search(r"[_:\d]", t) for t in toks):
            continue
        out.append((n, para))
    return out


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
    con = svc._connect()
    try:
        stale = search_index.is_stale(idx, con)
    finally:
        con.close()
    return idx, (search_index.stale_note(idx) if stale else None)


def _search(svc, ns, stdin):
    idx, note = _open_idx(svc)
    if idx is None:       # no sidecar: today's substring search, byte-identical
        table = rows.search_rows(svc.search(_terms(ns), limit=ns.limit, exclude_states=_stubs(ns)))
        _log_search(ns, "search", " ".join(ns.terms), table)
        return table
    terms = [t.strip() for t in ns.terms if t.strip()]
    if not terms:
        raise CliError("query must not be empty")
    if not 1 <= ns.limit <= 100:
        raise CliError("limit must be between 1 and 100")
    with idx:
        result = search_index.ranked_papers(idx, terms, ns.limit, svc._hidden(_stubs(ns)))
    table = rows.Table(result["columns"], result["rows"], [note] if note else [])
    _log_search(ns, "search", " ".join(terms), table)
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
        _log_search(ns, "passages", query, table)
        return table
    if ns.count:
        raise CliError("--count needs the index: paperclaw index")
    con = svc._connect()
    try:
        result = search_index.fallback_passages(con, query, ids, ns.top, ns.by_pub)
    finally:
        con.close()
    table = rows.Table(result["columns"], result["rows"], ["index missing: substring fallback (no ranking); paperclaw index"])
    _log_search(ns, "passages", query, table)
    return table


def _outline(svc, ns, stdin):
    con = svc._connect()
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
        _log_read(ns, pub, table, cmd)
    return table


def _no_text(svc, pub: str, error: str):
    """Raise the text error; when the paper has no full text but an abstract, point at `read PUB:abstract`."""
    if error.startswith("no stored text"):
        item = svc.publication(pub)
        if item and str(item.get("abstract") or "").strip():
            error += f"; try read {pub}:abstract"
    raise CliError(error)


def _read(svc, ns, stdin):
    loc = _src(ns.src)
    if loc["field"] == "abstract":
        pub = loc["publication_id"]
        parts = _abstract_parts(_abstract(svc, pub))
        return rows.Table(["part", "text"], [[i, p] for i, p in enumerate(parts, 1)],
                          [f'tag as {{src:{pub}:abstract "quote"}}'], [f"{pub}: abstract, {len(parts)} parts"])
    return _window(svc, loc["publication_id"], loc["start"] or 1, loc["end"], ns.lines, loc["section_id"], ns, "read")


def _context(svc, ns, stdin):
    loc = _src(ns.src)
    if loc["field"]:
        raise CliError("context needs a line locator: <pub>:L12 (for the abstract: read <pub>:abstract)")
    if loc["start"] is None:
        raise CliError("context needs a line locator: <pub>:L12")
    lo = max(1, loc["start"] - ns.n)
    table = _window(svc, loc["publication_id"], lo, (loc["end"] or loc["start"]) + ns.n, ns.n, ns=ns, cmd="context")
    return table._replace(notes=[f"center L{loc['start']}", *table.notes])


def _section(svc, ns, stdin):
    if ns.section_id is None:
        loc = _src(ns.id)
        if loc["section_id"] is None:
            raise CliError("section needs <pub> <section_id> or <pub>:S<section_id>")
        return _window(svc, loc["publication_id"], 1, None, ns.lines, loc["section_id"], ns, "section")
    return _window(svc, ns.id, 1, None, ns.lines, ns.section_id, ns, "section")


def _src(text: str) -> dict[str, Any]:
    try:
        return search_index.parse_src(text)
    except ValueError as exc:
        raise CliError(str(exc)) from exc


def _known_pub(svc, ns) -> None:
    if svc.publication(ns.id) is None:
        raise CliError(f"unknown publication id: {ns.id}")


def _pub(svc, ns, stdin):
    item = svc.publication(ns.id)
    if item is None:
        raise CliError(f"unknown publication id: {ns.id}")
    return rows.publication_rows(item)


def _citations(svc, ns, stdin):
    return rows.citations_rows(svc.citations(ns.id, **_rev(ns)))


def _refs(svc, ns, stdin):
    return rows.references_rows(svc.references(ns.id, **_rev(ns)), contexts=ns.contexts)


def _rev(ns) -> dict:
    """``--revision R`` as reader kwargs (audit of a non-representative revision); empty without the flag."""
    rev = getattr(ns, "revision", None)
    return {"revision": rev} if rev else {}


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


def _text(svc, ns, stdin):
    if ns.lines and ns.section:
        raise CliError("use --lines or --section, not both")
    result = svc.text(ns.id, lines=ns.lines, section_id=ns.section)
    if "error" in result:
        _no_text(svc, ns.id, result["error"])
    body = [entry.split(" ", 1) for entry in result["lines"]]  # "L<n> text" -> ["L<n>", "text"]
    notes = [f'truncated: continue with --lines "{result["next"]}"'] if result.get("truncated") else []
    info = [f"{ns.id}: {result['n_lines']} lines, source {result['source']}, revision {result['revision_id']}"]
    return rows.Table(["line", "text"], body, notes, info)


# ------------------------------------------------------- chain (--py) forms

def _c_schema(svc, ns):
    if ns.names:
        raise CliError("--py works on the schema listing: drop the names")
    return "schema", {}, False


def _c_sql(svc, ns):
    return "sql", {"query": ns.query}, False


def _c_search(svc, ns):
    return "search", {"query": _terms(ns), "exclude_states": _stubs(ns)}, False


def _c_pub(svc, ns):
    _known_pub(svc, ns)
    return "publication", {"publication_id": ns.id}, False


def _c_citations(svc, ns):
    return "citations", {"publication_id": ns.id, **_rev(ns)}, False


def _c_refs(svc, ns):
    return "references", {"publication_id": ns.id, **_rev(ns)}, ns.contexts


def _c_cited_by(svc, ns):
    return "cited_by", {"publication_id": ns.id, "offset": ns.offset, "include_s2": _include_s2(ns)}, ns.contexts


def _c_rank(svc, ns):
    return "rank", {"seeds": ns.seeds or None, "reverse": ns.reverse, "include_s2": not ns.no_s2,
                    "exclude_states": _stubs(ns)}, False


def _c_related(svc, ns):
    return "related", {"seeds": ns.seeds, "method": ns.method, "include_s2": not ns.no_s2,
                       "exclude_states": _stubs(ns)}, False


def _c_summaries(svc, ns):
    return "summaries", {"publication_id": ns.id, **_rev(ns)}, False


def _c_analysis(svc, ns):
    return "analysis", {"publication_id": ns.id, "kind": ns.kind}, False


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
            chain=_c_schema),
    Command("sql", "one read-only SELECT", [Arg("query"), Arg("--max-rows", type=int, default=50)], _sql,
            {"*": "the SELECT's own columns"}, chain=_c_sql),
    Command("search", "ranked (BM25 over title/abstract/authors when the index exists, else title/id substring); several terms = union",
            [Arg("terms", nargs="+"), Arg("--limit", type=int, default=20),
             Arg("--no-stubs", action="store_true", help="hide s2_stub/legacy_stub rows")], _search,
            {"id": "publication id", "year": "year", "first_author": "first author", "n_authors": "author count",
             "state": "publication state", "title": "title", "score": "BM25 score (only with the index)"},
            chain=_c_search),
    Command("passages", "full-text passages (BM25 over text lines; substring fallback without the index)",
            [Arg("query", nargs="+"), Arg("--in", dest="ids", nargs="+", metavar="ID", help="only these papers (`-` = piped ids)"),
             Arg("--top", type=int, default=20), Arg("--by-pub", action="store_true", help="best line per paper, plus hits"),
             Arg("--count", action="store_true", help="matching lines per paper")], _passages,
            {"id": "publication id", "src": "locator <pub>:L<n> (read/context take it)", "section": "section id",
             "heading": "section heading", "snippet": "line text", "score": "BM25 score", "hits": "matching lines (--by-pub)",
             "n_lines": "matching lines (--count)"}, ids_from_stdin=True, id_list=True),
    Command("outline", "section outline of a paper", [Arg("id"), Arg("--level", type=int, help="deepest level shown"), _REVISION], _outline,
            {"section_id": "section id", "level": "heading level", "heading": "heading", "lines": "line ranges (L29-L46)",
             "n_lines": "line count"}, ids_from_stdin=True),
    Command("read", "lines from a locator: <pub>, <pub>:L12, <pub>:L12-L30, <pub>:S<section_id> or <pub>:abstract (the whole abstract)",
            [Arg("src"), Arg("--lines", type=int, default=40, help="window size for open-ended locators")], _read,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("context", "lines around <pub>:L<n>", [Arg("src"), Arg("-n", type=int, default=5, help="lines each side")], _context,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("section", "one section's lines", [Arg("id"), Arg("section_id", nargs="?"), Arg("--lines", type=int, default=40)], _section,
            {"line": "line anchor (L29)", "text": "line text"}, ids_from_stdin=True),
    Command("start", "new session key (pass it as key= to run, and to subagents); prunes sessions older than 7 days",
            [Arg("--label", default="", help="free text")], _start, {"key": "session key", "label": "label"}),
    Command("unread", "line ranges of a paper not yet read in this session", [Arg("id")], _unread,
            {"publication_id": "publication id", "unread": "line ranges (L1-L28, L47-L120)", "n_unread": "lines unread",
             "n_lines": "lines in the text"}, ids_from_stdin=True),
    Command("progress", "reading progress per paper in this session", [Arg("ids", nargs="*", help="ids or -; default: all read")], _progress,
            {"publication_id": "publication id", "n_lines": "lines in the text", "n_read": "lines read", "pct": "percent read",
             "last_read": "UTC time of the last read"}, ids_from_stdin=True, id_list=True),
    Command("searches", "searches already run in this session, newest first", [Arg("--last", type=int, default=20)], _searches,
            {"ts": "UTC time", "cmd": "search or passages", "query": "query text", "n_hits": "rows returned", "top_ids": "first 5 ids"}),
    Command("cite", "citation tags {src:<pub>:L<a>-L<b> \"quote\"} for locators (or `-` = the src column of the piped table)",
            [Arg("src", nargs="+")], _cite, {"src": "locator", "tag": "tag to paste into the answer (empty: see the note)"},
            ids_from_stdin=True, id_list=True),
    Command("check", "verify the {src:...} tags (and untagged paragraphs) of the answer text given as run input",
            [], _check, {"tag": "tag or untagged paragraph", "ok": "yes/no", "problem": "what is wrong"}),
    Command("pub", "publication metadata", [Arg("id")], _pub,
            {"publication_id": "publication id", "revision_id": "representative revision", "state": "state", "year": "year",
             "authors": "authors, '; '-joined", "external": "external ids (JSON)", "s2_cites": "S2 citation count",
             "manifest": "ingest manifest (JSON)", "venue": "venue", "abstract": "abstract", "title": "title"},
            ids_from_stdin=True, chain=_c_pub),
    Command("citations", "in-text citation occurrences", [Arg("id"), _REVISION], _citations,
            {"occurrence_id": "occurrence id", "reference_id": "reference entry", "target_id": "linked paper (empty if none)",
             **_JUDGED, "resolution_state": "marker resolution", "visible_text": "marker as printed"},
            ids_from_stdin=True, chain=_c_citations),
    Command("refs", "bibliography with link targets",
            [Arg("id"), Arg("--contexts", action="store_true", help="one row per in-text mention"), _REVISION], _refs,
            {"reference_id": "reference entry", "target_id": "linked paper (empty if none)", "method": "link method",
             "mentions": "in-text mention count", "purposes": "mention purposes", "stances": "mention stances",
             "printed_text": "reference as printed", "occurrence_id": "with --contexts", **_JUDGED},
            ids_from_stdin=True, chain=_c_refs),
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
            ids_from_stdin=True, chain=_c_cited_by),
    Command("rank", "PageRank over the citation graph",
            [Arg("seeds", nargs="*"), Arg("--limit", type=int, default=50), Arg("--reverse", action="store_true"), _NO_S2,
             _NO_STUBS], _rank,
            {"rank": "position", "id": "publication id", "score": "relative PageRank", "state": "state", "year": "year",
             "first_author": "first author", "title": "title", "in_printed": "incoming printed edges",
             "in_s2": "incoming S2 edges"}, ids_from_stdin=True, id_list=True, chain=_c_rank),
    Command("related", "papers related to all seeds",
            [Arg("seeds", nargs="+"), Arg("--method", choices=["cocited", "coupling"], default="cocited"),
             Arg("--limit", type=int, default=50), _NO_S2, _NO_STUBS], _related,
            {"rank": "position", "id": "publication id", "shared": "shared links", "seeds": "seed indexes", "state": "state",
             "year": "year", "first_author": "first author", "title": "title"},
            ids_from_stdin=True, id_list=True, chain=_c_related),
    Command("summaries", "paper and section summaries", [Arg("id"), _REVISION], _summaries,
            {"scope": "paper or section", "section_id": "section id", "heading": "heading, indented by level",
             "level": "heading level", "status": "summary status", "summary": "summary text",
             "evidence": "evidence line ranges (L29-L46, L103)"}, ids_from_stdin=True, chain=_c_summaries),
    Command("analysis", "analysis records", [Arg("id"), Arg("--kind")], _analysis,
            {"record_id": "record id", "kind": "record kind", "status": "status", "payload": "JSON payload"},
            ids_from_stdin=True, chain=_c_analysis),
    Command("text", "stored full text: L-anchored lines by range or section",
            [Arg("id"), Arg("--lines", metavar="RANGE", help='"L29-L46, L103" or "29-46"; default: whole text, 200 lines per reply'),
             Arg("--section", metavar="SECTION_ID", help="one section's lines (not with --lines)")], _text,
            {"line": "line anchor (L29)", "text": "line text"}),
]

REGISTRY: dict[str, Command] = {c.name: c for c in _COMMANDS}
ALIASES: dict[str, str] = {a: c.name for c in _COMMANDS for a in c.aliases}
READ_COMMANDS = frozenset({"text", "read", "context", "section"})   # per-line cap 2000 instead of 300


def lookup(name: str) -> Command | None:
    return REGISTRY.get(ALIASES.get(name, name))


def command_table() -> str:
    """One line per command with its columns, for the guide."""
    return "\n".join(f"{c.name}: {', '.join(k for k in c.columns)}" for c in REGISTRY.values())

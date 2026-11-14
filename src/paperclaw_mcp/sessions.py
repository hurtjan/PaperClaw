"""Query sessions: the key directory under the overflow root, the reads/searches logs the read commands append to, and
the `start`, `unread`, `progress` and `searches` commands."""
from __future__ import annotations

import fcntl
import json
import re
import shutil
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from . import rows
from .cmdbase import known_pub, n_lines, overflow_root, session_dir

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


def log_read(ns, pub: str, table: rows.Table, cmd: str) -> None:
    """Record the line range shown by a read command in the session's `reads.tsv`; nothing when no lines were shown."""
    nums = [int(r[0][1:]) for r in table.rows if isinstance(r[0], str) and re.fullmatch(r"L\d+", r[0])]
    if nums:
        _append(_sdir(ns), "reads.tsv", _READS, [_now(), pub, min(nums), max(nums), cmd])


def log_search(ns, cmd: str, query: str, table: rows.Table) -> None:
    """Record a search (command, query, hit count, first five result ids) in the session's `searches.tsv`."""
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


def fmt_range(lo: int, hi: int) -> str:
    return f"L{lo}" if lo == hi else f"L{lo}-L{hi}"


def start_session(label: str | None, caller_dir: Path | None = None) -> rows.Table:
    """Create a new session key dir and prune sessions older than 7 days (never `caller_dir`, the caller's own)."""
    root = overflow_root()
    key = f"q{uuid.uuid4().hex[:8]}"
    notes: list[str] = []
    keep = {"default", key}
    if caller_dir is not None:
        keep.add(caller_dir.name)
    try:
        (root / key).mkdir(parents=True, exist_ok=True)
        (root / key / "meta.json").write_text(json.dumps({"label": label or "", "created": _now()}), encoding="utf-8")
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
    return rows.Table(["key", "label"], [[key, label or ""]], notes)


def start(svc, ns, stdin):
    return start_session(ns.label, _sdir(ns))


def unread(svc, ns, stdin):
    """Command `unread`: the line ranges of a publication this session has not read yet.
    Table (publication_id, unread, n_unread, n_lines)."""
    known_pub(svc, ns.id)
    n = n_lines(svc, ns.id)
    gaps, nxt = [], 1
    for lo, hi in _merged_reads(_session_dir_for(ns), ns.id):
        if lo > nxt:
            gaps.append((nxt, min(lo - 1, n)))
        nxt = max(nxt, hi + 1)
    if nxt <= n:
        gaps.append((nxt, n))
    gaps = [(a, b) for a, b in gaps if a <= b]
    return rows.Table(["publication_id", "unread", "n_unread", "n_lines"],
                      [[ns.id, ", ".join(fmt_range(a, b) for a, b in gaps), sum(b - a + 1 for a, b in gaps), n]])


def progress(svc, ns, stdin):
    """Command `progress`: how much of each publication (given ids, else all read in the session) was read,
    latest first. Table (publication_id, n_lines, n_read, pct, last_read)."""
    sdir = _session_dir_for(ns)
    log = _load(sdir, "reads.tsv")
    last: dict[str, str] = {}
    for r in log:
        last[r["pub"]] = max(last.get(r["pub"], ""), r["ts"])
    ids = [i for i in (ns.ids or []) if i != "-"] or sorted(last)
    out = []
    for pub in ids:
        n = n_lines(svc, pub)
        read = sum(hi - lo + 1 for lo, hi in _merged_reads(sdir, pub))
        read = min(read, n) if n else read
        out.append([pub, n, read, int(100 * read / n) if n else 0, last.get(pub, "")])
    out.sort(key=lambda r: r[4], reverse=True)
    return rows.Table(["publication_id", "n_lines", "n_read", "pct", "last_read"], out)


def searches(svc, ns, stdin):
    """Command `searches`: the last `ns.last` searches of the session, newest first. Table (ts, cmd, query, n_hits, top_ids)."""
    log = _load(_session_dir_for(ns), "searches.tsv")[::-1][:max(ns.last, 0)]
    return rows.Table(["ts", "cmd", "query", "n_hits", "top_ids"],
                      [[r.get("ts"), r.get("cmd"), r.get("query"), r.get("n_hits"), r.get("top_ids")] for r in log])

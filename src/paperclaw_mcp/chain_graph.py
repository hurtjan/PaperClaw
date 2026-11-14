"""Citation-graph steps for row chains: refs, cited_by, pub, related, rank.

Each step takes the name (or 1-based number) of an id column as first argument and works on
the unique ids in it, through the QueryService passed as chain context (read-only).
"""
from __future__ import annotations

import time
from typing import Any

from .chain import ChainError, graph_budget_left, register_step
from .rows import cell, cited_by_rows, columnar_rows, publication_rows, references_rows

MAX_IDS = 50
MAX_OUT_ROWS = 20_000
CITED_BY_LIMIT = 1000
STEP_BUDGET = 20.0          # seconds of service calls per step

_registered = False


def _id_column(columns: list, args: list, what: str) -> int:
    if not args:
        raise ChainError(f"{what}() needs an id column, e.g. {what}(\"id\")")
    ref = args[0]
    if isinstance(ref, bool) or not isinstance(ref, (str, int)):
        raise ChainError(f"{what}(): first argument must be a column name or 1-based number")
    if isinstance(ref, int):
        if 1 <= ref <= len(columns):
            return ref - 1
    elif ref in columns:
        return columns.index(ref)
    raise ChainError(f"{what}(): unknown column {ref!r}. Columns: {', '.join(map(str, columns))}")


def _flags(args: list, allowed: set[str], what: str) -> set[str]:
    flags = set()
    for a in args[1:]:
        if a not in allowed:
            raise ChainError(f"{what}(): unknown option {a!r}; options: {', '.join(sorted(allowed)) or 'none'}")
        flags.add(a)
    return flags


def _ids(rows: list, ci: int, what: str) -> list[str]:
    seen: dict[str, None] = {}
    for r in rows:
        v = r[ci] if ci < len(r) else None
        if v not in (None, ""):
            seen.setdefault(str(v))
    if len(seen) > MAX_IDS:
        raise ChainError(f"{what}(): {len(seen)} distinct ids, max {MAX_IDS}. Narrow first, e.g. [:{MAX_IDS}] or "
                         "where(...)")
    return list(seen)


def _service(context: Any, what: str):
    if context is None:
        raise ChainError(f"{what}() needs a corpus connection; not available here")
    return context


class _Budget:
    def __init__(self, what: str):
        self.what, self.end = what, time.monotonic() + min(STEP_BUDGET, graph_budget_left())

    def check(self):
        if time.monotonic() > self.end:
            raise ChainError(f"{self.what}(): took too long; use fewer ids ([:10])")


def _fan_out(columns, rows, args, context, what, allowed, fetch):
    ci = _id_column(columns, args, what)
    flags = _flags(args, allowed, what)
    svc = _service(context, what)
    budget = _Budget(what)
    out_cols: list = []
    out: list = []
    for pid in _ids(rows, ci, what):
        budget.check()
        table = fetch(svc, pid, flags)
        out_cols = ["from_id", *table.columns]
        for r in table.rows:
            out.append([pid, *(cell(x) for x in r)])
        if len(out) > MAX_OUT_ROWS:
            raise ChainError(f"{what}(): more than {MAX_OUT_ROWS} rows; use fewer ids or add contexts-free "
                             "options and filter first")
    if not out_cols:
        out_cols = ["from_id"]
    return out_cols, out


def _refs(columns, rows, args, context):
    def fetch(svc, pid, flags):
        return references_rows(svc.references(pid), contexts="contexts" in flags)
    return _fan_out(columns, rows, args, context, "refs", {"contexts"}, fetch)


def _cited_by(columns, rows, args, context):
    def fetch(svc, pid, flags):
        res = svc.cited_by(pid, limit=CITED_BY_LIMIT, include_contexts="contexts" in flags,
                           include_s2="printed" not in flags)
        return cited_by_rows(res, pid, contexts="contexts" in flags)
    return _fan_out(columns, rows, args, context, "cited_by", {"contexts", "printed"}, fetch)


def _first_author(item: dict) -> Any:
    authors = item.get("authors") or []
    if not authors:
        return None
    a = authors[0]
    if isinstance(a, dict):
        return a.get("name") or a.get("family") or cell(a)
    return str(a)


def _pub(columns, rows, args, context):
    ci = _id_column(columns, args, "pub")
    _flags(args, set(), "pub")
    svc = _service(context, "pub")
    budget = _Budget("pub")
    info: dict[str, list] = {}
    for pid in _ids(rows, ci, "pub"):
        budget.check()
        item = svc.publication(pid)
        info[pid] = ([item.get("year"), item.get("state"), _first_author(item), item.get("title")]
                     if item else [None] * 4)
    names = [c if c not in columns else f"pub_{c}" for c in ("year", "state", "first_author", "title")]
    keep = [i for i, n in enumerate(names) if n not in columns]      # already joined (pub twice): skip
    out = []
    for r in rows:
        v = r[ci] if ci < len(r) else None
        extra = info.get(str(v), [None] * 4) if v not in (None, "") else [None] * 4
        out.append([*r, *([None] * (len(columns) - len(r))), *(extra[i] for i in keep)])
    return [*columns, *(names[i] for i in keep)], out


def _seed_step(what, allowed, call):
    def step(columns, rows, args, context):
        ci = _id_column(columns, args, what)
        flags = _flags(args, allowed, what)
        svc = _service(context, what)
        ids = _ids(rows, ci, what)
        if not ids:
            return ["from_id"], []
        table = columnar_rows(call(svc, ids, flags))
        return table.columns, [[cell(x) for x in r] for r in table.rows]
    return step


def register_graph_steps() -> None:
    """Add the graph steps to the chain registry (idempotent)."""
    global _registered
    if _registered:
        return
    register_step("refs", _refs)
    register_step("cited_by", _cited_by)
    register_step("pub", _pub)
    register_step("related", _seed_step(
        "related", {"cocited", "coupling"},
        lambda svc, ids, f: svc.related(ids, method=next(iter(f), "cocited"), limit=200)))
    register_step("rank", _seed_step(
        "rank", {"reverse"}, lambda svc, ids, f: svc.rank(seeds=ids, limit=200, reverse="reverse" in f)))
    _registered = True

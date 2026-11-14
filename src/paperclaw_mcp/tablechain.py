"""The one place a row chain is applied to a rows.Table: the script engine's `py`/`where`/`cols`/... stages and the CLI --py flag."""
from __future__ import annotations

from . import chain_graph  # noqa: F401  (registers the graph steps: refs, cited_by, pub, related, rank)
from .chain import ChainError, apply_chain
from .rows import Table, cell


def apply_table_chain(table: Table, chain: str, svc) -> Table:
    """`chain` applied to `table` (cells flattened to scalars first); notes and info stay. `svc` is the graph steps' context.
    Raises ChainError for a bad chain; an unexpected failure becomes a generic ChainError (no internals in the message)."""
    cooked = [[cell(v) for v in r] for r in table.rows]
    try:
        cols, out = apply_chain(chain, table.columns, cooked, context=svc)
    except ChainError:
        raise
    except Exception:
        raise ChainError("internal error in chain step") from None
    return Table(list(cols), [list(r) for r in out], table.notes, table.info)

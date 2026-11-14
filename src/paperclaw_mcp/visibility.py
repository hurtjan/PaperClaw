"""The one visibility rule of the read paths: which publications a search/rank/related/passages result may show."""
from __future__ import annotations

# States no search/rank/related result returns, on top of the caller's exclude_states. An identity-review undo
# retires the publications it created; they stay in the corpus (audit trail), only the read paths hide them.
HIDDEN_STATES = ("retired",)


def visible_sql(s2_links: str | None, alias: str = "p") -> str:
    """WHERE predicate over a publications table (`alias`): not hidden, and no s2_stub without an accepted citer link.
    `s2_links` is the (qualified) s2_citer_links table, or None when the corpus has none."""
    hidden = ", ".join(f"'{s}'" for s in HIDDEN_STATES)
    where = f"{alias}.state NOT IN ({hidden})"
    if s2_links:
        where += (f" AND NOT ({alias}.state = 's2_stub' AND NOT EXISTS (SELECT 1 FROM {s2_links} k "
                  f"WHERE k.publication_id = {alias}.publication_id AND k.status = 'accepted'))")
    return where

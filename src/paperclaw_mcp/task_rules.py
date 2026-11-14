"""Leaf module: the service's error type and the task-scheduling rules that the
service, dispatcher, autopilot and rerun code all share."""

from __future__ import annotations


class ValidationError(ValueError):
    """A request to the service is invalid (bad argument, unknown id, disallowed state)."""

    pass


_STANDARD_TIER_KINDS = {"citation_contexts", "summaries", "matching", "identity_review"}

# SQL fragment for ready tasks; needs `t` (tasks) and `parent` (the dependency task, LEFT JOINed).
_READY_PREDICATE = (
    "t.state IN ('pending', 'retry_required') AND t.attempts < t.max_attempts "
    "AND (t.dependency_task_id IS NULL "
    "OR parent.state IN ('accepted', 'accepted_with_warnings'))"
)


def _worker_agent_for(kind: str, attempts: int, maximum: int) -> str:
    """Worker profile for a task: the last retries escalate to the strong tier."""
    if attempts >= 1 and attempts >= maximum - 1:
        return "paperclaw-worker-strong"
    return (
        "paperclaw-worker-standard"
        if kind in _STANDARD_TIER_KINDS
        else "paperclaw-worker-mini"
    )

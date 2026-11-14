"""Shared steps of the stage acceptors (front matter, structure, bibliography, citations)."""
from __future__ import annotations

import json
from collections.abc import Collection
from typing import Any

from .diagnostics import Concerns, reject
from .markup import ensure_preserved, reject_disallowed_markers
from .patch import addressed_units, apply_fragments


def apply_stage(
    addressed: str,
    content: str,
    *,
    allowed: Collection[str],
    code: str,
    message: str,
    allow_empty: bool = True,
    allow_whitespace_variance: bool = True,
) -> tuple[list[str], list[str]]:
    """Apply a worker's fragments and check them; returns ``(before, after)`` units."""
    before = addressed_units(addressed)
    after = apply_fragments(
        content,
        before,
        allow_empty=allow_empty,
        allow_whitespace_variance=allow_whitespace_variance,
    )
    ensure_preserved(before, after)
    reject_disallowed_markers(
        before, after, allowed=allowed, code=code, message=message
    )
    return before, after


def document_header(
    revision_id: str, stage: str, status: str = "complete"
) -> dict[str, str]:
    """The `document` header (revision_id, stage, status) at the top of every stage's records."""
    return {"revision_id": revision_id, "stage": stage, "status": status}


def coverage_concerns(
    waived: frozenset[str], require_coverage: bool, code: str
) -> Concerns:
    """Concerns collector that records ``code`` as a warning when coverage cannot be judged."""
    return Concerns(waived if require_coverage else waived | {code})


def parse_json_object(content: str, stage: str) -> dict[str, Any]:
    """The worker's response as one JSON object; ``stage`` names it in the message."""
    try:
        value = json.loads(content)
    except (TypeError, json.JSONDecodeError):
        value = None
    if not isinstance(value, dict):
        reject(
            "invalid_json_response",
            f"The {stage} response must be one complete JSON object.",
        )
    return value

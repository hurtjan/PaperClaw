"""Shared answer builder for the judgment-only citation_contexts task."""
from __future__ import annotations

import json
from typing import Any


def judgments(assignment: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    """One valid judgment record per assigned occurrence."""
    return {
        "contexts": [
            {
                "occurrence_id": item["occurrence_id"],
                "purpose": "support",
                "stance": "neutral",
                "claim": "The paper cites this work for the stated point.",
                "confidence": "medium",
                "uncertainty": None,
                **overrides,
            }
            for item in assignment["occurrences"]
        ]
    }


def judgments_json(assignment: dict[str, Any], **overrides: Any) -> str:
    return json.dumps(judgments(assignment, **overrides))

"""Shared answer builder for the judgment-only citation_contexts task."""
from __future__ import annotations

import json
from typing import Any


def occurrence_ids(assignment: dict[str, Any]) -> list[str]:
    """Full occurrence ids of a v1 (objects) or v2 (table + prefix) assignment."""
    if "occ" in assignment:
        return [assignment["occ_prefix"] + row[0] for row in assignment["occ"]["rows"]]
    return [item["occurrence_id"] for item in assignment["occurrences"]]


def section_rows(assignment: dict[str, Any]) -> list[dict[str, Any]]:
    """[{section_id, first_line}] of a v1 (objects) or v2 (table) assignment."""
    if "secs" in assignment:
        return [
            {"section_id": row[0], "first_line": int(row[3].split(",")[0].split("-")[0])}
            for row in assignment["secs"]["rows"]
        ]
    return [
        {"section_id": s["section_id"], "first_line": int(s["source_units"][0][1:])}
        for s in assignment["sections"]
    ]


def read_rows(reply: str) -> dict[int, str]:
    """{line: text} from a plain-text read_task_lines reply."""
    rows: dict[int, str] = {}
    for row in reply.split("\n")[1:]:
        number, _, text = row.partition("\t")
        if number.startswith("L") and number[1:].isdigit() and _:
            rows[int(number[1:])] = text
    return rows


def judgments(assignment: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    """One valid judgment record per assigned occurrence."""
    return {
        "contexts": [
            {
                "occurrence_id": occurrence_id,
                "purpose": "support",
                "stance": "neutral",
                "claim": "The paper cites this work for the stated point.",
                "confidence": "medium",
                "uncertainty": None,
                **overrides,
            }
            for occurrence_id in occurrence_ids(assignment)
        ]
    }


def judgments_json(assignment: dict[str, Any], **overrides: Any) -> str:
    return json.dumps(judgments(assignment, **overrides))

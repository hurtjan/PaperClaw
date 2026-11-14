"""Shared test helper: answer a ``front_matter`` task the minimal valid way."""
from __future__ import annotations

import re
from typing import Any


def answer_front_matter(service: Any, task_id: str, claimed: dict[str, Any] | None = None) -> dict[str, Any]:
    """Mark the whole first line as one author (valid for any paper) and submit."""
    task = claimed if claimed is not None else service.get_task(task_id)
    assert "claim_token" in task, task
    read = service.read_task_lines(task_id, 1, 1, task["claim_token"])
    first = read.split("\n", 1)[1].split("\t", 1)[1]
    result = service.submit_task(
        task_id, f"@@ [L1] @@\n<pc-author>{first}</pc-author>", task["claim_token"]
    )
    assert result["outcome"] in {"accepted", "accepted_with_warnings"}, result
    return result

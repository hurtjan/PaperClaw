"""Golden output of every query command with its main flags, through the script engine.
Record with PAPERCLAW_WRITE_GOLDEN=1 (only when the output is meant to change)."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from paperclaw_mcp import engine
from paperclaw_mcp.query import QueryService
from query_helpers import _corpus

GOLDEN = Path(__file__).parent / "fixtures" / "command_golden.json"

CASES = [
    "schema | where 'kind == \"table\"' | head 3",
    "sql 'SELECT publication_id, state FROM publications ORDER BY 1'",
    "sql 'SELECT publication_id, state FROM publications ORDER BY 1' --max-rows 1",
    "sql 'DROP TABLE publications'",
    "search target", "search target rev --limit 5", "search target --no-stubs", "search target | cols id",
    "pub pub_rev_1", "pub nope", "pub pub_target | cols title",
    "citations pub_rev_1", "refs pub_rev_1", "refs pub_rev_1 --contexts",
    "cited-by pub_target", "cited-by pub_target --contexts", "cited-by pub_target --contexts --with-contexts-only",
    "cited-by pub_target --printed-only", "cited-by pub_target --no-s2 --limit 1 --offset 0",
    "rank", "rank pub_rev_1 --limit 3", "rank pub_target --reverse --no-stubs",
    "related pub_rev_1", "related pub_rev_1 --method coupling --no-s2 --limit 5",
    "summaries pub_rev_1", "analysis pub_rev_1", "analysis pub_rev_1 --kind x",
    "text pub_rev_1", "text pub_rev_1 --lines L1-L2", "text pub_rev_1 --lines 1 --section s",
    "outline pub_rev_1", "read pub_rev_1:L1-L3", "context pub_rev_1:L3 -n 1",
]


def test_command_output_matches_golden(tmp_path):
    service = _corpus(tmp_path)
    svc = QueryService(service.path)
    got = {script: engine.run_script(script, None, svc).replace(str(tmp_path), "<tmp>") for script in CASES}
    if os.environ.get("PAPERCLAW_WRITE_GOLDEN"):
        GOLDEN.write_text(json.dumps(got, indent=1, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
        pytest.skip("golden recorded")
    assert got == json.loads(GOLDEN.read_text(encoding="utf-8"))

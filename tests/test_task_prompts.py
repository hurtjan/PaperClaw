from __future__ import annotations

from paperclaw_mcp.service import IngestService


def _prompt(stage: str, phase: str = "main") -> str:
    return IngestService._prompt(stage, phase)


def test_citation_context_prompt_asks_for_judgments_not_source_text() -> None:
    prompt = _prompt("citation_contexts")

    for word in ("purpose", "stance", "claim", "confidence", "uncertainty"):
        assert f"`{word}`" in prompt
    assert "tool_software" in prompt and "contrast_critique" in prompt
    assert "300 characters" in prompt
    assert "you do not copy, quote or edit any source" in prompt
    assert "\"summary\"" not in prompt
    assert "exact substring" not in prompt
    assert "decline=" in prompt


def test_bibliography_index_prompt_forbids_repeating_existing_markers() -> None:
    prompt = _prompt("bibliography", "index")

    assert "Never repeat markers already present in the source" in prompt
    assert "`</pc-bibliography>`" in prompt
    assert "`<pc-heading>`" in prompt
    assert "`</pc-bib>` right after the entry's last printed character" in prompt
    assert "Each read must fit" in prompt


def test_summary_prompt_states_the_single_range_read_rule() -> None:
    prompt = _prompt("summaries")

    assert "Each read must fit entirely" in prompt
    assert "inside one allowed range" in prompt
    assert "invalid_line_range" in prompt
    assert "(Vale, 2021)" in prompt
    assert "never copy them" in prompt


def test_other_stage_prompts_carry_the_read_and_marker_rules() -> None:
    for stage, phase in (("citations", "main"), ("bibliography", "enrich")):
        prompt = _prompt(stage, phase)
        assert "Each read must fit" in prompt
        assert "never" in prompt and "repeat a" in prompt

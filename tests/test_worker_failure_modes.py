"""Worker failure modes seen in live runs: unkeyed affiliations, resubmission,
footnote ranges, diagnostics causes, content+decline, ambiguous quotes."""
from __future__ import annotations

import pytest

from fm_helpers import answer_front_matter
from paperclaw_mcp.front_matter import accept_front_matter, front_matter_scope
from paperclaw_mcp.patch import addressed_view
from paperclaw_mcp.service import IngestService, ValidationError, _worker_diagnostics
from paperclaw_mcp.summaries import _evidence_block
from test_ingest_recovery import _STRUCTURE


def _accept(lines: list[str], content: str) -> dict:
    return accept_front_matter(addressed_view("\n".join(lines) + "\n"), content, "rev_x")[1]


def test_unkeyed_affiliations_get_server_keys() -> None:
    lines = ["Title", "Jan Hurt (Harvard), Ada Lovelace (MIT)", "Harvard", "MIT"]
    content = (
        '@@ [L2] @@\n<pc-author affils="u1">Jan Hurt</pc-author> (Harvard), '
        '<pc-author affils="u2">Ada Lovelace</pc-author> (MIT)\n'
        "@@ [L3] @@\n<pc-affil>Harvard</pc-affil>\n@@ [L4] @@\n<pc-affil>MIT</pc-affil>"
    )
    result = _accept(lines, content)
    assert [a["key"] for a in result["affiliations"]] == ["u1", "u2"]
    assert [a["affil_keys"] for a in result["authors"]] == [["u1"], ["u2"]]


def test_footnote_without_cue_words_is_in_scope() -> None:
    lines = ["Title", "Jan Hurt 3", "Abstract", "x"] + ["text"] * 30 + ["3 Max Planck Society, Bonn"]
    structure = addressed_view("\n".join(lines) + "\n")
    records = {"sections": [{"role": "introduction", "source_units": ["L5"]}], "bibliographies": []}
    ranges = front_matter_scope(structure, records)
    assert any(start <= len(lines) <= end for start, end in ranges)


def test_rejected_fragment_does_not_block_resubmission(ingest_service: IngestService) -> None:
    ingest_service.ingest()
    task_id = None
    for _ in range(10):
        ready = ingest_service.ready_tasks()
        item = next((i for i in ready if i["stage"] == "front_matter"), ready[0])
        task = ingest_service.get_task(item["task_id"])
        if item["stage"] == "front_matter":
            task_id = item["task_id"]
            break
        assert item["stage"] == "structure", ready
        ingest_service.submit_task(item["task_id"], _STRUCTURE, task["claim_token"])
    assert task_id
    bad = ingest_service.submit_task(
        task_id, '@@ [L2] @@\n<pc-author affils="9">Ada Author</pc-author>', task["claim_token"]
    )
    assert bad["outcome"] == "retry_required"
    task = ingest_service.get_task(task_id)
    good = ingest_service.submit_task(
        task_id, '@@ [L2] @@\n<pc-author>Ada Author</pc-author>', task["claim_token"]
    )
    assert good["outcome"] in {"accepted", "accepted_with_warnings"}, good


def test_retry_diagnostics_name_cause_and_confirm_condition() -> None:
    diag = [
        {
            "code": "incomplete_bibliography_entry",
            "message": "Declared bibliography type is numeric: each entry must begin with its printed number",
            "units": ["L6"],
        }
    ]
    [item] = _worker_diagnostics(diag, ["a"] * 6, can_retry=True)
    assert item["check"] == ["incomplete_bibliography_entry"]
    assert "numeric" in item["cause"][0]
    assert "confirm=true only if" in item["instruction"]
    assert "L6" == item["line"]


def test_content_with_decline_is_an_error_and_uses_no_attempt(ingest_service: IngestService) -> None:
    ingest_service.ingest()
    item = ingest_service.ready_tasks()[0]
    task = ingest_service.get_task(item["task_id"])
    with pytest.raises(ValidationError, match="either content or decline, not both"):
        ingest_service.submit_task(
            item["task_id"],
            _STRUCTURE,
            task["claim_token"],
            decline={"code": "cannot_complete", "reason": "placeholder"},
        )
    again = ingest_service.submit_task(item["task_id"], _STRUCTURE, task["claim_token"])
    assert again["outcome"] in {"accepted", "accepted_with_warnings"}, again


def test_duplicate_quote_in_one_line_takes_first_occurrence() -> None:
    lines = ["Outlining the building blocks and Outlining the building blocks again"]
    block = {"source_units": ["L1"], "quote": "Outlining the building blocks"}
    out = _evidence_block(block, visible_lines=lines, allowed_lines={1}, field="f")
    assert out["quote"] == "Outlining the building blocks"


def test_duplicate_quote_across_lines_says_how_many() -> None:
    from paperclaw_mcp.diagnostics import ProposalValidationError

    lines = ["same words", "same words"]
    block = {"source_units": ["L1", "L2"], "quote": "same words"}
    with pytest.raises(ProposalValidationError) as error:
        _evidence_block(block, visible_lines=lines, allowed_lines={1, 2}, field="f")
    assert "occurs 2 times; use a longer quote" in error.value.diagnostics[0].hint or "occurs 2 times" in error.value.diagnostics[0].hint


def _citations_task(tmp_path):
    """Drive a tiny paper to its citations task; returns (service, task_id, token)."""
    from test_ingest_citations import _index_one, _service, _structure

    service = _service(
        tmp_path,
        "Title\nAda Author\n2024\nSee Smith (2020) and [16, 96].\n"
        "References\n[1] Smith. 2020. A Book.\n",
    )
    run = service.ingest()
    _structure(
        service, run["ready_tasks"][0]["task_id"], references_line=5, final_line=6,
        bibliography_type="numeric",
    )
    bib_id = service.ready_tasks()[0]["task_id"]
    assert _index_one(service, bib_id, 6, "[1] Smith. 2020. A Book.", "bib_1")["outcome"] == "continue"
    enrich = service.get_task(bib_id)
    entry = (
        '<pc-bib id="bib_1">[<pc-label>1</pc-label>] <pc-author>Smith</pc-author>. '
        "<pc-year>2020</pc-year>. <pc-title>A Book</pc-title>.</pc-bib>"
    )
    assert service.submit_task(bib_id, f"@@ [L6] @@\n{entry}", enrich["claim_token"])["outcome"] == "accepted"
    cite_id = next(i["task_id"] for i in service.ready_tasks() if i["stage"] == "citations")
    return service, cite_id, service.get_task(cite_id)["claim_token"]


def test_retry_keeps_claim_and_names_divergence_and_dropped_citation(tmp_path) -> None:
    service, cite_id, token = _citations_task(tmp_path)

    # Anchor miss: the reply says where the text diverges; the claim stays valid.
    typo = '@@ [L4] @@\nSee <pc-cite ref="bib_1">Smith (2021)</pc-cite> and [16, 96].'
    first = service.submit_task(cite_id, typo, token)
    assert first["outcome"] == "retry_required"
    assert first["next"]["claim_token_invalidated"] is False
    assert first["next"]["action"] == "resubmit_fragments"
    (item,) = first["diagnostics"]
    assert item["check"] == ["source_anchor_missing"]
    assert "Smith (202" in item["expected_around"] and "Smith (2021)" in item["submitted_around"]
    assert "source_line" not in item and "diverges_at" in item

    # Dropping the printed citation [16, 96] is rejected and named; same token.
    dropped = '@@ [L4] @@\nSee <pc-cite ref="bib_1">Smith (2020)</pc-cite> and [16, 96].'
    second = service.submit_task(cite_id, dropped, token)
    assert second["outcome"] == "retry_required"
    (item,) = second["diagnostics"]
    assert item["check"] == ["citation_dropped"]
    assert item["line"] == "L4" and item["citation"] == "[16, 96]"
    assert second["confirmable"] is True

    # Resubmit only the corrected fragment with the same claim_token.
    fixed = (
        '@@ [L4] @@\nSee <pc-cite ref="bib_1">Smith (2020)</pc-cite> and '
        '<pc-cite ref="bib_1">[16, 96]</pc-cite>.'
    )
    assert service.submit_task(cite_id, fixed, token)["outcome"] == "accepted"


def test_citation_dropped_can_be_confirmed(tmp_path) -> None:
    service, cite_id, token = _citations_task(tmp_path)
    partial = '@@ [L4] @@\nSee <pc-cite ref="bib_1">Smith (2020)</pc-cite> and [16, 96].'
    assert service.submit_task(cite_id, partial, token)["outcome"] == "retry_required"
    done = service.submit_task(cite_id, partial, token, confirm=True)
    assert done["outcome"] == "accepted_with_warnings", done

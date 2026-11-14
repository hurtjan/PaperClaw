from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from ctx_helpers import judgments
from fm_helpers import answer_front_matter
from paperclaw_mcp.citations import accept_citations
from paperclaw_mcp.config import Settings
from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.patch import addressed_units
from paperclaw_mcp.service import ExtractedPdf, IngestService
from paperclaw_mcp.summaries import accept_summaries


def _service(tmp_path: Path, text: str) -> IngestService:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=text,
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )
    return service


def _structure(
    service: IngestService,
    task_id: str,
    *,
    references_line: int,
    final_line: int,
    bibliography_type: str,
) -> dict:
    task = service.get_task(task_id)
    fragments = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            f"@@ [L{references_line}] @@",
            f'<pc-bibliography type="{bibliography_type}">'
            "<pc-heading>References</pc-heading>",
            f"@@ [L{final_line}] @@",
            service.read_task_lines(
                task_id,
                final_line,
                final_line,
                task["claim_token"],
            ).split("\n")[1].removeprefix(f"L{final_line}\t")
            + "</pc-bibliography>",
        ]
    )
    return service.submit_task(task_id, fragments, task["claim_token"])


def _index_one(
    service: IngestService,
    task_id: str,
    line: int,
    text: str,
    proposed_id: str,
) -> dict:
    task = service.get_task(task_id)
    return service.submit_task(
        task_id,
        f'@@ [L{line}] @@\n<pc-bib id="{proposed_id}">{text}</pc-bib>',
        task["claim_token"],
    )


def test_staged_ingest_scopes_bibliography_and_stitches_citations(
    tmp_path: Path,
) -> None:
    service = _service(
        tmp_path,
        "Title\nAda Author\n2024\nSee Smith (2020) and [1].\n"
        "References\n[1] Smith. 2020. A Book.\n",
    )
    service.task_format = 1  # this test asserts the legacy (v1) assignment objects
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    structure_task = service.get_task(structure_id)
    assert structure_task["max_attempts"] == 8
    assert structure_task["response_format"] == "anchored_pc_markup_fragments"

    structure = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L2] @@",
            "<pc-author>Ada Author</pc-author>",
            "@@ [L3] @@",
            "<pc-year>2024</pc-year>",
            "@@ [L5] @@",
            '<pc-bibliography type="numeric"><pc-heading>References</pc-heading>',
            "@@ [L6] @@",
            "[1] Smith. 2020. A Book.</pc-bibliography>",
        ]
    )
    assert (
        service.submit_task(
            structure_id,
            structure,
            structure_task["claim_token"],
        )["outcome"]
        == "accepted"
    )

    bibliography_id = service.ready_tasks()[0]["task_id"]
    bibliography_task = service.get_task(bibliography_id)
    assert bibliography_task["phase"] == "index"
    assert bibliography_task["source"]["allowed_ranges"] == [
        {"start_line": 6, "end_line": 6}
    ]
    assert "context-only" in service.read_task_lines(
        bibliography_id, 1, 5, bibliography_task["claim_token"]
    ).split("\n")[0]
    assert service.read_task_lines(
        bibliography_id, 1, 99, bibliography_task["claim_token"]
    )["error"] == "invalid_line_range"

    indexed = service.submit_task(
        bibliography_id,
        '@@ [L6] @@\n<pc-bib id="bad id">[1] Smith. 2020. A Book.</pc-bib>',
        bibliography_task["claim_token"],
    )
    assert indexed["outcome"] == "continue"
    assert indexed["artifact"] == "normalized.bibliography.indexed.txt"

    enrichment_task = service.get_task(bibliography_id)
    assert enrichment_task["phase"] == "enrich"
    marked_entry = (
        '<pc-bib id="bib_1">[<pc-label>1</pc-label>] '
        "<pc-author>Smith</pc-author>. <pc-year>2020</pc-year>. "
        "<pc-title>A Book</pc-title>.</pc-bib>"
    )
    enriched = service.submit_task(
        bibliography_id,
        f"@@ [L6] @@\n{marked_entry}",
        enrichment_task["claim_token"],
    )
    assert enriched["outcome"] == "accepted"
    assert enriched["metrics"] == {
        "bibliography_entries": 1,
        "enriched_entries": 1,
    }

    citation_id = service.ready_tasks()[0]["task_id"]
    citation_task = service.get_task(citation_id)
    assert citation_task["source"]["allowed_ranges"] == [
        {"start_line": 1, "end_line": 4}
    ]
    assert citation_task["bibliography"] == {
        "type": "numeric",
        "references": [
            {
                "id": "bib_1",
                "printed_text": "[1] Smith. 2020. A Book.",
            }
        ],
    }
    out_of_scope = service.submit_task(
        citation_id,
        '@@ [L6] @@\n<pc-cite ref="bib_1">[1]</pc-cite>',
        citation_task["claim_token"],
    )
    assert out_of_scope["outcome"] == "retry_required"
    assert out_of_scope["accepted_fragment_count"] == 0
    citation_task = service.get_task(citation_id)
    citations = "\n".join(
        [
            "@@ [L4] @@",
            '<pc-cite ref="bib_1">Smith (2020)</pc-cite>',
            '<pc-cite ref="bib_1">[1]</pc-cite>',
        ]
    )
    accepted = service.submit_task(
        citation_id,
        citations,
        citation_task["claim_token"],
    )
    assert accepted["outcome"] == "accepted"
    assert accepted["artifact"] == "normalized.citations.txt"

    ready = service.ready_tasks()
    context_id = next(item["task_id"] for item in ready if item["stage"] == "citation_contexts")
    context_task = service.get_task(context_id)
    occurrences = context_task["assignment"]["occurrences"]
    assert [item["context"]["current"]["text"] for item in occurrences] == [
        "See Smith (2020) and [1]."
    ] * 2
    assert occurrences[0]["context"]["before"] is None
    assert context_task["assignment"]["references"][0]["handle"] == "bib_1"
    context_payload = judgments(context_task["assignment"])
    assert service.submit_task(
        context_id,
        json.dumps(context_payload),
        context_task["claim_token"],
    )["outcome"] == "accepted"

    summary_id = next(
        item["task_id"]
        for item in service.ready_tasks()
        if item["stage"] == "summaries"
    )
    summary_task = service.get_task(summary_id)
    assert summary_task["assignment"]["kind"] == "paper"
    summary_payload = {
        "paper": {
            "summary": "The paper cites Smith (2020).",
            "evidence": [
                {
                    "source_units": ["L4"],
                    "quote": "See Smith (2020) and [1].",
                }
            ],
            "limitations": [],
        }
    }
    assert service.submit_task(
        summary_id,
        json.dumps(summary_payload),
        summary_task["claim_token"],
    )["outcome"] == "accepted"
    for info in service.ready_tasks():
        if info["stage"] == "front_matter":
            answer_front_matter(service, info["task_id"])
    assert service.ingest_status(run["run_id"])["state"] == "completed"

    revision_id = run["imported"][0]["revision_id"]
    normalized = addressed_units(service.store.read_text(revision_id, "normalized.txt"))
    final = addressed_units(
        service.store.read_text(revision_id, "normalized.citations.txt")
    )
    assert [strip_markers(line) for line in final] == normalized
    records = json.loads(service.store.read_text(revision_id, "citations.json"))
    assert [item["handles"] for item in records["occurrences"]] == [
        ["bib_1"],
        ["bib_1"],
    ]
    assert records["references"][0]["fields"] == {
        "authors": ["Smith"],
        "printed_label": "1",
        "title": "A Book",
        "year": 2020,
    }
    contexts = json.loads(
        service.store.read_text(revision_id, "citation_contexts.json")
    )
    assert [item["occurrence_id"] for item in contexts["contexts"]] == [
        item["occurrence_id"] for item in records["occurrences"]
    ]
    assert all(item["handles"] == ["bib_1"] for item in contexts["contexts"])

    finalized = service.finalize_revision(revision_id)
    assert finalized["publication_state"] == "finalized"
    publication_id = finalized["publication_id"]
    assert service._corpus().publication(publication_id)["revision_id"] == revision_id
    assert len(service._corpus().citations_for(publication_id)) == 2
    assert service._corpus().summaries_for(publication_id)["paper"]["summary"] == (
        "The paper cites Smith (2020)."
    )


def test_bibliography_entry_after_same_line_heading_is_indexed(
    tmp_path: Path,
) -> None:
    service = _service(
        tmp_path,
        "Title\nReferences [1] Smith. 2020. A Book.\n",
    )
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    task = service.get_task(structure_id)
    structure = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L2] @@",
            '<pc-bibliography type="numeric"><pc-heading>References</pc-heading> '
            "[1] Smith. 2020. A Book.</pc-bibliography>",
        ]
    )
    assert service.submit_task(
        structure_id,
        structure,
        task["claim_token"],
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    assert task["source"]["allowed_ranges"] == [
        {"start_line": 2, "end_line": 2}
    ]
    split = service.submit_task(
        bibliography_id,
        '@@ [L2] @@\n<pc-bib id="one">[1] Smith.</pc-bib>'
        '<pc-bib id="two"> 2020. A Book.</pc-bib>',
        task["claim_token"],
    )
    assert split["outcome"] == "retry_required"
    task = service.get_task(bibliography_id)
    result = service.submit_task(
        bibliography_id,
        '@@ [L2] @@\n<pc-bib id="wrong">[1] Smith. 2020. A Book.</pc-bib>',
        task["claim_token"],
    )
    assert result["outcome"] == "continue"
    assert result["metrics"]["bibliography_entries"] == 1


def test_author_year_ids_are_normalized_and_deduplicated(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        "Title\nReferences\nSmith, J. (2020). First.\nSmith, J. (2020). Second.\n",
    )
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert _structure(
        service,
        structure_id,
        references_line=2,
        final_line=4,
        bibliography_type="author_year",
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    response = "\n".join(
        [
            "@@ [L3] @@",
            '<pc-bib id="bib_smith_2020">Smith, J. (2020). First.</pc-bib>',
            "@@ [L4] @@",
            '<pc-bib id="bib_smith_2020">Smith, J. (2020). Second.</pc-bib>',
        ]
    )
    assert service.submit_task(
        bibliography_id,
        response,
        task["claim_token"],
    )["outcome"] == "continue"

    revision_id = run["imported"][0]["revision_id"]
    indexed = service.store.read_text(
        revision_id,
        "normalized.bibliography.indexed.txt",
    )
    assert 'id="bib_smith_2020"' in indexed
    assert 'id="bib_smith_2020_2"' in indexed


def test_valid_bibliography_fragments_persist_across_retry(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        "Title\nReferences\n[1] First.\n[2] Second.\n",
    )
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert _structure(
        service,
        structure_id,
        references_line=2,
        final_line=4,
        bibliography_type="numeric",
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    mixed = "\n".join(
        [
            "@@ [L3] @@",
            '<pc-bib id="bib_1">[1] First.</pc-bib>',
            "@@ [L4] @@",
            '<pc-bib id="bib_2">rewritten second entry</pc-bib>',
        ]
    )
    rejected = service.submit_task(
        bibliography_id,
        mixed,
        task["claim_token"],
    )
    assert rejected["outcome"] == "retry_required"
    assert rejected["accepted_fragment_count"] == 1



    retry = service.get_task(bibliography_id)
    assert retry["accepted_fragment_count"] == 1
    corrected = '@@ [L4] @@\n<pc-bib id="bib_2">[2] Second.</pc-bib>'
    assert service.submit_task(
        bibliography_id,
        corrected,
        retry["claim_token"],
    )["outcome"] == "continue"


def test_multi_reference_citation_retains_unknown_catalog_ids() -> None:
    marked, records, metrics = accept_citations(
        "[L1] See [1, 2].\n",
        {"sections": []},
        {
            "bibliography_type": "mixed",
            "references": [
                {
                    "handle": "bib_1",
                    "reference_id": "ref_revision_1",
                    "printed_text": "[1] Known.",
                    "source_units": ["L2"],
                    "fields": {},
                    "status": "enriched",
                }
            ],
        },
        '@@ [L1] @@\n<pc-cite refs="bib_1 bib_missing">[1, 2]</pc-cite>',
        "revision",
    )

    assert "<pc-cite refs=" in marked
    assert records["occurrences"][0]["handles"] == ["bib_1", "bib_missing"]
    assert records["occurrences"][0]["reference_ids"] == ["ref_revision_1"]
    assert records["occurrences"][0]["status"] == "unresolved"
    assert metrics == {
        "bibliography_entries": 1,
        "citation_occurrences": 1,
        "resolved": 0,
        "unresolved": 1,
    }


def _reach_citation_stage(
    tmp_path: Path,
    text: str,
    *,
    references_line: int,
    final_line: int,
    entry_line: int,
    entry_text: str,
) -> tuple[IngestService, dict]:
    service = _service(tmp_path, text)
    service.task_format = 1  # callers assert the legacy (v1) assignment objects
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert _structure(
        service,
        structure_id,
        references_line=references_line,
        final_line=final_line,
        bibliography_type="author_year",
    )["outcome"] == "accepted"
    bibliography_id = service.ready_tasks()[0]["task_id"]
    assert _index_one(
        service, bibliography_id, entry_line, entry_text, "bib_smith_2020"
    )["outcome"] == "continue"
    task = service.get_task(bibliography_id)
    assert service.submit_task(bibliography_id, "", task["claim_token"])[
        "outcome"
    ] == "accepted"
    return service, run


def test_bibliography_index_tolerates_echoed_region_wrapper(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path, "Title\nReferences\nSmith. 2020. A Book.\n")
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert _structure(
        service,
        structure_id,
        references_line=2,
        final_line=3,
        bibliography_type="author_year",
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    # The worker copied the closing tag that read_task_lines already shows.
    repeated = (
        '@@ [L3] @@\n<pc-bib id="bib_smith_2020">Smith. 2020. A Book.</pc-bib>'
        "</pc-bibliography>"
    )
    accepted = service.submit_task(bibliography_id, repeated, task["claim_token"])

    # The echoed region wrapper is tolerated, not a marker_not_allowed error.
    assert accepted["outcome"] == "continue"


def test_marker_not_allowed_reports_a_new_marker_that_is_not_in_the_source(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path, "Title\nReferences\nSmith. 2020. A Book.\n")
    run = service.ingest()
    assert _structure(
        service,
        run["ready_tasks"][0]["task_id"],
        references_line=2,
        final_line=3,
        bibliography_type="author_year",
    )["outcome"] == "accepted"
    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    rejected = service.submit_task(
        bibliography_id,
        '@@ [L3] @@\n<pc-bib id="bib_smith_2020">Smith. <pc-year>2020</pc-year>. '
        "A Book.</pc-bib>",
        task["claim_token"],
    )
    assert rejected["outcome"] == "retry_required"
    item = next(
        entry for entry in rejected["diagnostics"] if entry.get("offending_markers")
    )
    assert item["line"] == "L3"
    assert item["offending_markers"] == ["<pc-year>", "</pc-year>"]
    assert "`<pc-year>` at L3 is not allowed in this stage." in item["instruction"]


def test_citation_context_diagnostic_reports_every_failing_line_with_visible_text(
    tmp_path: Path,
) -> None:
    service, _ = _reach_citation_stage(
        tmp_path,
        "Title\nFirst claim (Smith, 2020) holds.\n"
        "Second claim (Smith, 2020) also holds.\nReferences\nSmith. 2020. A Book.\n",
        references_line=4,
        final_line=5,
        entry_line=5,
        entry_text="Smith. 2020. A Book.",
    )
    citation_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(citation_id)
    citations = "\n".join(
        [
            "@@ [L2] @@",
            'First claim <pc-cite ref="bib_smith_2020">(Smith, 2020)</pc-cite> holds.',
            "@@ [L3] @@",
            'Second claim <pc-cite ref="bib_smith_2020">(Smith, 2020)</pc-cite> also holds.',
        ]
    )
    assert service.submit_task(citation_id, citations, task["claim_token"])[
        "outcome"
    ] == "accepted"

    context_id = next(
        item["task_id"]
        for item in service.ready_tasks()
        if item["stage"] == "citation_contexts"
    )
    context_task = service.get_task(context_id)
    first, second = context_task["assignment"]["occurrences"]
    assert first["context"]["current"]["text"] == "First claim (Smith, 2020) holds."
    assert first["context"]["before"] is None
    assert first["context"]["after"]["text"] == "Second claim (Smith, 2020) also holds."
    assert first["context"]["after"]["source_units"] == ["L3"]
    assert second["context"]["before"]["source_units"] == ["L2"]

    base = judgments(context_task["assignment"])["contexts"]
    bad = [
        {**base[0], "purpose": "cites_it"},
        {**base[1], "claim": "x" * 301},
    ]
    rejected = service.submit_task(
        context_id, json.dumps({"contexts": bad}), context_task["claim_token"]
    )
    assert rejected["outcome"] == "retry_required"
    by_line = {item["line"]: item for item in rejected["diagnostics"]}
    assert by_line["L2"]["blocks"] == [f"{first['occurrence_id']} purpose"]
    assert by_line["L3"]["blocks"] == [f"{second['occurrence_id']} claim"]
    assert "one allowed value" in by_line["L2"]["instruction"]
    assert "at most 300" in by_line["L3"]["instruction"]

    retry = service.get_task(context_id)
    assert service.submit_task(
        context_id, json.dumps({"contexts": base}), retry["claim_token"]
    )["outcome"] == "accepted"


def test_summary_evidence_mismatches_are_collected_across_sections() -> None:
    addressed = (
        '[L1] Alpha <pc-cite ref="bib_x">(Vale, 2021)</pc-cite> beta.\n'
        "[L2] Plain middle line.\n"
        '[L3] Gamma <pc-cite ref="bib_x">(Vale, 2021)</pc-cite> delta.\n'
    )
    tagged_quote = 'Alpha <pc-cite ref="bib_x">(Vale, 2021)</pc-cite> beta.'
    content = json.dumps(
        {
            "sections": [
                {
                    "section_id": "sec_1",
                    "summary": "First.",
                    "evidence": [
                        {"source_units": ["L1"], "quote": tagged_quote},
                        {"source_units": ["L2"], "quote": "Plain middle line."},
                    ],
                    "limitations": [],
                },
                {
                    "section_id": "sec_2",
                    "summary": "Second.",
                    "evidence": [
                        {
                            "source_units": ["L3"],
                            "quote": '[L3] Gamma (Vale, 2021) delta.',
                        }
                    ],
                    "limitations": [],
                },
            ]
        }
    )

    with pytest.raises(ProposalValidationError) as raised:
        accept_summaries(
            addressed,
            "sections",
            [{"section_id": "sec_1"}, {"section_id": "sec_2"}],
            [{"start": 1, "end": 3}],
            content,
            "revision",
        )

    diagnostics = raised.value.diagnostics
    assert [item.code for item in diagnostics] == ["source_evidence_mismatch"] * 2
    assert [item.units for item in diagnostics] == [("L1",), ("L3",)]
    assert [item.field for item in diagnostics] == [
        "sec_1 evidence #1",
        "sec_2 evidence #1",
    ]
    assert all("pc-* tags" in (item.hint or "") for item in diagnostics)


def test_invalid_line_range_explains_the_one_range_rule(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        "Title\n## Intro\nIntro text.\n## Methods\nMethods text.\nReferences\n"
        "Smith. 2020. A Book.\n",
    )
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    structure = service.get_task(structure_id)
    fragments = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L2] @@",
            "<pc-heading>## Intro</pc-heading>",
            "@@ [L4] @@",
            "<pc-heading>## Methods</pc-heading>",
            "@@ [L6] @@",
            '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
            "@@ [L7] @@",
            "Smith. 2020. A Book.</pc-bibliography>",
        ]
    )
    assert service.submit_task(structure_id, fragments, structure["claim_token"])[
        "outcome"
    ] == "accepted"
    bibliography_id = service.ready_tasks()[0]["task_id"]
    assert _index_one(
        service, bibliography_id, 7, "Smith. 2020. A Book.", "bib_smith_2020"
    )["outcome"] == "continue"
    task = service.get_task(bibliography_id)
    assert service.submit_task(bibliography_id, "", task["claim_token"])[
        "outcome"
    ] == "accepted"
    citation_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(citation_id)
    assert service.submit_task(citation_id, "", task["claim_token"])[
        "outcome"
    ] == "accepted"

    def _task_for(stage: str) -> str:
        with service._database() as database:
            return database.execute(
                "SELECT task_id FROM tasks WHERE stage = ?", [stage]
            ).fetchone()[0]

    sections_id = _task_for("summaries:sections:0001")
    sections_task = service.get_task(sections_id)
    # The two contiguous section ranges are served as ONE merged range ...
    assert sections_task["source"]["allowed_ranges"] == [{"start_line": 2, "end_line": 5}]
    assert "ONE range in source.allowed_ranges" not in sections_task["instructions"]
    # ... so one read covers both sections; get_task already carried it.
    assert sections_task["first_read"].startswith(f"#task {sections_id} lines 2-5")
    whole = service.read_task_lines(sections_id, 2, 5, sections_task["claim_token"])
    assert re.sub(r" lease_left=\d+", "", whole) == sections_task["first_read"]
    assert [row.split("\t")[0] for row in whole.split("\n")[1:]] == ["L2", "L3", "L4", "L5"]
    # Lines outside the allowed range are readable but flagged context-only.
    context = service.read_task_lines(sections_id, 1, 5, sections_task["claim_token"])
    assert context.split("\n")[0].endswith("context-only")
    error = service.read_task_lines(sections_id, 1, 99, sections_task["claim_token"])
    assert error["error"] == "invalid_line_range"
    assert error["allowed_ranges"] == [{"start_line": 2, "end_line": 5}]
    # A read spanning a gap between two allowed ranges returns every line.
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET scope_ranges = ? WHERE task_id = ?",
            [json.dumps([{"start": 2, "end": 2}, {"start": 5, "end": 5}]), sections_id],
        )
    gap = service.read_task_lines(sections_id, 2, 5, sections_task["claim_token"])
    assert [row.split("\t")[0] for row in gap.split("\n")[1:]] == ["L2", "L3", "L4", "L5"]


def test_dropped_citation_is_reported_only_by_the_shard_that_holds_its_line(
    tmp_path: Path,
) -> None:
    body = ["Title"] + [f"Body line {index}" for index in range(1, 404)]
    body[199] = "Evidence [2] printed without a marker."  # line 200
    text = "\n".join([*body, "References", "Smith. 2020. A Book."]) + "\n"
    service = _service(tmp_path, text)
    # ~19 chars per line at 2800 chars per worker gives three citation shards.
    service._shard_budget_chars = lambda kind, fixed: 2800  # type: ignore[method-assign]
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert _structure(
        service,
        structure_id,
        references_line=405,
        final_line=406,
        bibliography_type="author_year",
    )["outcome"] == "accepted"
    bibliography_id = service.ready_tasks()[0]["task_id"]
    assert _index_one(
        service, bibliography_id, 406, "Smith. 2020. A Book.", "bib_smith_2020"
    )["outcome"] == "continue"
    task = service.get_task(bibliography_id)
    assert service.submit_task(bibliography_id, "", task["claim_token"])[
        "outcome"
    ] == "accepted"

    shards = sorted(
        (
            (item["task_id"], service.get_task(item["task_id"]))
            for item in service.ready_tasks()
            if item["stage"] == "citations"
        ),
        key=lambda pair: pair[1]["source"]["allowed_ranges"][0]["start_line"],
    )
    assert len(shards) == 3
    (first_id, first), (second_id, second), (third_id, third) = shards
    assert second["source"]["allowed_ranges"][0]["start_line"] <= 200 <= (
        second["source"]["allowed_ranges"][0]["end_line"]
    )
    # No shard marks anything, so only the shard that prints [2] may complain.
    assert service.submit_task(first_id, "", first["claim_token"])[
        "outcome"
    ] != "retry_required"
    rejected = service.submit_task(second_id, "", second["claim_token"])
    assert rejected["outcome"] == "retry_required"
    assert [(item["line"], item["check"]) for item in rejected["diagnostics"]] == [
        ("L200", ["citation_dropped"])
    ]
    assert service.submit_task(third_id, "", third["claim_token"])[
        "outcome"
    ] != "retry_required"


def test_disallowed_marker_helper_reports_each_line_and_marker() -> None:
    from paperclaw_mcp.markup import reject_disallowed_markers

    before = ["<pc-heading>Intro</pc-heading> text", "plain"]
    after = [
        "<pc-heading>Intro</pc-heading><pc-heading>Intro</pc-heading> text",
        '<pc-cite ref="bib_x">plain</pc-cite>',
    ]
    with pytest.raises(ProposalValidationError) as raised:
        reject_disallowed_markers(
            before,
            after,
            allowed={"cite"},
            code="marker_not_allowed_in_citations",
            message="The citations stage may add only <pc-cite> markers.",
        )

    assert [(item.code, item.units, item.received) for item in raised.value.diagnostics] == [
        ("marker_not_allowed_in_citations", ("L1",), "<pc-heading>"),
        ("marker_not_allowed_in_citations", ("L1",), "</pc-heading>"),
    ]

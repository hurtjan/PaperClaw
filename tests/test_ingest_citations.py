from __future__ import annotations

import json
from pathlib import Path

from paperclaw_mcp.citations import accept_citations
from paperclaw_mcp.config import Settings
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.patch import addressed_units
from paperclaw_mcp.service import ExtractedPdf, IngestService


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
            )["paper_text"].removeprefix(f"[L{final_line}] ").rstrip("\n")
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
    assert (
        service.read_task_lines(
            bibliography_id,
            1,
            5,
            bibliography_task["claim_token"],
        )["error"]
        == "invalid_line_range"
    )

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
    context_payload = {
        "contexts": [
            {
                "occurrence_id": occurrence["occurrence_id"],
                "context": {
                    "before": None,
                    "current": {
                        "source_units": ["L4"],
                        "text": "See Smith (2020) and [1].",
                    },
                    "after": None,
                },
                "summary": "The sentence cites the reference for its statement.",
                "uncertainty": None,
            }
            for occurrence in occurrences
        ]
    }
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
    assert service.corpus_publication(publication_id)["revision_id"] == revision_id
    assert len(service.corpus_citations(publication_id)) == 2
    assert service.corpus_summaries(publication_id)["paper"][0] == (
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

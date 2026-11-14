from __future__ import annotations

import json
from pathlib import Path

from ctx_helpers import judgments, section_rows
from fm_helpers import answer_front_matter
from paperclaw_mcp.config import Settings
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.patch import addressed_units
from paperclaw_mcp.service import ExtractedPdf, IngestService


_STRUCTURE = "\n".join(
    [
        "@@ [L1] @@",
        "<pc-title>Title</pc-title>",
        "@@ [L5] @@",
        '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
        "@@ [L6] @@",
        "Smith. 2020. A Book.</pc-bibliography>",
    ]
)


def _expire(service: IngestService, task_id: str) -> None:
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL '1 second' WHERE task_id = ?",
            [task_id],
        )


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


def _finish_structured_enrichment(service: IngestService) -> None:
    while service.ready_tasks():
        task_info = service.ready_tasks()[0]
        task_id = task_info["task_id"]
        if task_info["stage"] == "front_matter":
            answer_front_matter(service, task_id)
            continue
        task = service.get_task(task_id)
        revision_id = task_info["revision_id"]
        visible = [
            strip_markers(line)
            for line in addressed_units(
                service.store.read_text(revision_id, "normalized.citations.txt")
            )
        ]
        assignment = task["assignment"]
        if assignment["kind"] == "citation_contexts":
            payload = judgments(assignment)
        elif assignment["kind"] == "paper":
            line = task["source"]["allowed_ranges"][0]["start_line"]
            payload = {
                "paper": {
                    "summary": "Source-grounded fixture summary.",
                    "evidence": [
                        {"source_units": [f"L{line}"], "quote": visible[line - 1]}
                    ],
                    "limitations": [],
                }
            }
        else:
            payload = {
                "sections": [
                    {
                        "section_id": section["section_id"],
                        "summary": "Source-grounded fixture section summary.",
                        "evidence": [
                            {
                                "source_units": [f"L{section['first_line']}"],
                                "quote": visible[section["first_line"] - 1],
                            }
                        ],
                        "limitations": [],
                    }
                    for section in section_rows(assignment)
                ]
            }
        assert service.submit_task(
            task_id,
            json.dumps(payload),
            task["claim_token"],
        )["outcome"] == "accepted"


def test_empty_ready_queue_with_live_claim_is_waiting(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    ingest_service.get_task(task_id)

    restarted = IngestService(ingest_service.settings)
    status = restarted.ingest_status(run["run_id"])
    assert status["ready_tasks"] == []
    assert status["state"] == "waiting"
    assert restarted.ingest_resume(run["run_id"])["state"] == "waiting"


def test_expired_claim_recovery_rejects_old_worker_and_counts_the_attempt(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    original = ingest_service.get_task(task_id)
    _expire(ingest_service, task_id)

    restarted = IngestService(ingest_service.settings)
    resumed = restarted.ingest_resume(run["run_id"])
    assert resumed["state"] == "runnable"
    replacement = restarted.get_task(task_id)
    assert replacement["claim_token"] != original["claim_token"]
    # Lease expiry costs the silent worker an attempt.
    assert original["attempt"] == 1
    assert replacement["attempt"] == 2
    assert restarted.submit_task(
        task_id,
        _STRUCTURE,
        original["claim_token"],
    )["error"] == "stale_claim"
    assert restarted.submit_task(
        task_id,
        _STRUCTURE,
        replacement["claim_token"],
    )["outcome"] == "accepted"


def test_hard_structure_failure_degrades_after_eight_attempts(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    for attempt in range(1, 8):
        task = ingest_service.get_task(task_id)
        assert task["max_attempts"] == 8
        result = ingest_service.submit_task(task_id, "", task["claim_token"])
        assert result["outcome"] == "retry_required"
        assert result["attempt"] == attempt

    task = ingest_service.get_task(task_id)
    result = ingest_service.submit_task(task_id, "", task["claim_token"])

    # The paper keeps going with an empty structure instead of blocking the run.
    assert result["outcome"] == "accepted_with_warnings"
    status = ingest_service.ingest_status(run["run_id"], full_review=True)
    assert status["state"] == "runnable"
    assert status["blockers"] == []
    codes = {
        (issue["code"], resolution)
        for issue in status["review"][0]["issues"]
        for resolution in issue["resolutions"]
    }
    assert ("empty_fragment_response", "retries_exhausted") in codes
    assert ("invalid_title_count", "accepted_by_server") in codes
    assert ("no_bibliography", "stage_skipped") in codes


def test_repeated_missing_bibliography_boundary_is_derived(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    content = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L5] @@",
            "<pc-heading>References</pc-heading>",
        ]
    )

    first = ingest_service.get_task(task_id)
    assert ingest_service.submit_task(
        task_id,
        content,
        first["claim_token"],
    )["outcome"] == "retry_required"
    second = ingest_service.get_task(task_id)
    retry_instruction = " ".join(
        item["instruction"] for item in second["previous_attempt"]["diagnostics"]
    )
    assert "complete corrected structure markup" in retry_instruction
    assert "no structure fragments are retained" in retry_instruction
    assert "exact contiguous source text" in retry_instruction
    assert "complete title and bibliography markers" in retry_instruction
    result = ingest_service.submit_task(
        task_id,
        content,
        second["claim_token"],
    )

    assert result["outcome"] == "accepted_with_warnings"
    bibliography = ingest_service.get_task(
        ingest_service.ready_tasks()[0]["task_id"]
    )
    assert bibliography["source"]["allowed_ranges"] == [
        {"start_line": 6, "end_line": 6}
    ]


def test_repeated_bibliography_failure_degrades_with_warning(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    structure = ingest_service.get_task(structure_id)
    assert ingest_service.submit_task(
        structure_id,
        _STRUCTURE,
        structure["claim_token"],
    )["outcome"] == "accepted"

    bibliography_id = ingest_service.ready_tasks()[0]["task_id"]
    bad = '@@ [L6] @@\n<pc-bib id="bib_smith_2020">not source text</pc-bib>'
    first = ingest_service.get_task(bibliography_id)
    assert ingest_service.submit_task(
        bibliography_id,
        bad,
        first["claim_token"],
    )["outcome"] == "retry_required"
    second = ingest_service.get_task(bibliography_id)
    retry_instruction = " ".join(
        item["instruction"] for item in second["previous_attempt"]["diagnostics"]
    )
    assert "Correct only unresolved fragments" in retry_instruction
    assert "accepted fragments are retained" in retry_instruction
    fallback = ingest_service.submit_task(
        bibliography_id,
        bad,
        second["claim_token"],
    )
    assert fallback["outcome"] == "continue"
    assert fallback["warnings"]

    enrichment = ingest_service.get_task(bibliography_id)
    accepted = ingest_service.submit_task(
        bibliography_id,
        "",
        enrichment["claim_token"],
    )
    assert accepted["outcome"] == "accepted_with_warnings"
    assert ingest_service.ready_tasks()[0]["stage"] == "citations"


def test_bibliography_only_document_accepts_empty_citation_fragment(
    tmp_path: Path,
) -> None:
    service = _service(
        tmp_path,
        "Title\nReferences\nSmith. 2020. A Book.\n",
    )
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    task = service.get_task(structure_id)
    structure = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L2] @@",
            '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
            "@@ [L3] @@",
            "Smith. 2020. A Book.</pc-bibliography>",
        ]
    )
    assert service.submit_task(
        structure_id,
        structure,
        task["claim_token"],
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    assert service.submit_task(
        bibliography_id,
        '@@ [L3] @@\n<pc-bib id="wrong">Smith. 2020. A Book.</pc-bib>',
        task["claim_token"],
    )["outcome"] == "continue"
    task = service.get_task(bibliography_id)
    assert service.submit_task(
        bibliography_id,
        "",
        task["claim_token"],
    )["outcome"] == "accepted"

    citation_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(citation_id)
    assert service.submit_task(
        citation_id,
        "",
        task["claim_token"],
    )["outcome"] == "accepted"

    _finish_structured_enrichment(service)

    status = service.ingest_status(run["run_id"])
    assert status["state"] == "completed"
    assert status["ready_tasks"] == []
    revision_id = run["imported"][0]["revision_id"]
    manifest = json.loads(
        service.store.read_text(revision_id, "manifest.json")
    )
    assert manifest["citation_occurrence_count"] == 0


def test_citation_ranges_are_sharded_and_aggregated(tmp_path: Path) -> None:
    body = ["Title"] + [f"Body line {index}" for index in range(1, 404)]
    body[249] = "Evidence Smith (2020)."
    text = "\n".join([*body, "References", "Smith. 2020. A Book."]) + "\n"
    service = _service(tmp_path, text)
    # Budget math: ~19 chars per line, so 2800 chars per worker gives 3 shards.
    service._shard_budget_chars = lambda kind, fixed: 2800  # type: ignore[method-assign]
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    structure = service.get_task(structure_id)
    structure_markup = "\n".join(
        [
            "@@ [L1] @@",
            "<pc-title>Title</pc-title>",
            "@@ [L405] @@",
            '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
            "@@ [L406] @@",
            "Smith. 2020. A Book.</pc-bibliography>",
        ]
    )
    assert service.submit_task(
        structure_id,
        structure_markup,
        structure["claim_token"],
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    assert service.submit_task(
        bibliography_id,
        '@@ [L406] @@\n<pc-bib id="bib_smith_2020">Smith. 2020. A Book.</pc-bib>',
        task["claim_token"],
    )["outcome"] == "continue"
    task = service.get_task(bibliography_id)
    assert service.submit_task(
        bibliography_id,
        "",
        task["claim_token"],
    )["outcome"] == "accepted"

    citation_tasks = [t for t in service.ready_tasks() if t["stage"] == "citations"]
    assert [task["phase"] for task in citation_tasks] == ["main", "main", "main"]
    assert len(citation_tasks) == 3
    artifacts = []
    for task_info in citation_tasks:
        task = service.get_task(task_info["task_id"])
        allowed = task["source"]["allowed_ranges"][0]
        content = (
            '@@ [L250] @@\n<pc-cite ref="bib_smith_2020">Smith (2020)</pc-cite>'
            if allowed["start_line"] <= 250 <= allowed["end_line"]
            else ""
        )
        result = service.submit_task(
            task_info["task_id"],
            content,
            task["claim_token"],
        )
        artifacts.append(result["artifact"])

    assert artifacts.count("normalized.citations.txt") == 1
    _finish_structured_enrichment(service)
    assert service.ingest_status(run["run_id"])["state"] == "completed"


def test_worker_report_does_not_override_database_acceptance(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    ingest_service.get_task(structure_id)
    reported = ingest_service.ingest_continue(
        run["run_id"],
        [{"task_id": structure_id, "outcome": "completed"}],
    )
    # A `completed` report for a task still running means the worker ended
    # without submitting: the claim is freed (never accepted) and re-offered.
    assert reported["released_task_ids"] == [structure_id]
    assert reported["state"] == "runnable"
    assert reported["task_counts"]["retry_required"] == 1
    assert reported["task_counts"]["accepted"] == 0


def test_many_bibliography_errors_reply_is_grouped_and_claim_stays_usable(
    tmp_path: Path,
) -> None:
    refs = [f"Author{i}, A. {2000 + i % 20}. Title number {i} of a long book." for i in range(400)]
    text = "\n\n".join(["Title", "Body text.", "References", *refs])
    service = _service(tmp_path, text)
    service.offer_seconds = 0
    service.ingest()
    ready = service.ready_tasks()[0]
    structure = service.get_task(ready["task_id"])
    units = addressed_units(service.store.read_text(ready["revision_id"], "normalized.txt"))
    heading = next(i for i, u in enumerate(units, 1) if u.strip() == "References")
    body = "\n".join(
        ["@@ [L1] @@", "<pc-title>Title</pc-title>",
         f"@@ [L{heading}] @@",
         '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
         f"@@ [L{len(units)}] @@", units[-1] + "</pc-bibliography>"]
    )
    outcome = service.submit_task(ready["task_id"], body, structure["claim_token"])
    assert outcome["outcome"] == "accepted", outcome
    bibliography_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(bibliography_id)
    reply = service.submit_task(bibliography_id, "", task["claim_token"])
    cap = service.settings.max_task_payload_chars
    assert any(d.get("count", 0) > 100 for d in reply["diagnostics"])
    assert reply.get("error") != "payload_too_large"
    assert service._wire_size(reply) <= cap
    again = service.get_task(bibliography_id)
    assert "claim_token" in again
    assert service._wire_size(again) <= cap

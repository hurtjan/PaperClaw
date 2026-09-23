from __future__ import annotations

import json
from pathlib import Path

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
            payload = {
                "contexts": [
                    {
                        "occurrence_id": item["occurrence_id"],
                        "context": {
                            "before": None,
                            "current": {
                                "source_units": item["source_units"],
                                "text": "\n".join(
                                    visible[int(unit[1:]) - 1]
                                    for unit in item["source_units"]
                                ),
                            },
                            "after": None,
                        },
                        "summary": "The source uses this citation in the marked statement.",
                        "uncertainty": None,
                    }
                    for item in assignment["occurrences"]
                ]
            }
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
                                "source_units": [section["source_units"][0]],
                                "quote": visible[
                                    int(section["source_units"][0][1:]) - 1
                                ],
                            }
                        ],
                        "limitations": [],
                    }
                    for section in assignment["sections"]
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


def test_expired_claim_recovery_rejects_old_worker_without_spending_attempt(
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
    assert replacement["attempt"] == original["attempt"] == 1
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


def test_hard_structure_failure_has_eight_attempts(
    ingest_service: IngestService,
) -> None:
    run = ingest_service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    result = None
    for attempt in range(1, 9):
        task = ingest_service.get_task(task_id)
        assert task["max_attempts"] == 8
        result = ingest_service.submit_task(task_id, "", task["claim_token"])
        assert result["attempt"] == attempt
    assert result is not None
    assert result["outcome"] == "aborted"
    assert ingest_service.ingest_status(run["run_id"])["state"] == "blocked"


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

    citation_tasks = service.ready_tasks()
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
    assert reported["state"] == "waiting"

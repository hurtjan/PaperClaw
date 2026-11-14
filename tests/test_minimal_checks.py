from __future__ import annotations

import json
from pathlib import Path

from ctx_helpers import judgments, section_rows
from fm_helpers import answer_front_matter
from paperclaw_mcp.config import Settings
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.patch import addressed_units
from paperclaw_mcp.service import ExtractedPdf, IngestService

_TEXT = "Title\nIntro\nBody text cites Smith (2020).\n"
_NO_BIBLIOGRAPHY = "\n".join(
    [
        "@@ [L1] @@",
        "<pc-title>Title</pc-title>",
        "@@ [L2] @@",
        "<pc-heading>Intro</pc-heading>",
    ]
)


def _service(tmp_path: Path, text: str = _TEXT) -> IngestService:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=text,
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )
    return service


def _submit(
    service: IngestService,
    task_id: str,
    content: str,
    *,
    confirm: bool = False,
) -> dict:
    task = service.get_task(task_id)
    return service.submit_task(task_id, content, task["claim_token"], confirm)


def _payload(service: IngestService, task: dict, revision_id: str) -> dict:
    visible = [
        strip_markers(line)
        for line in addressed_units(
            service.store.read_text(revision_id, "normalized.citations.txt")
        )
    ]
    assignment = task["assignment"]
    if assignment["kind"] == "citation_contexts":
        return judgments(assignment)
    if assignment["kind"] == "paper":
        line = task["source"]["allowed_ranges"][0]["start_line"]
        return {
            "paper": {
                "summary": "Source-grounded fixture summary.",
                "evidence": [
                    {"source_units": [f"L{line}"], "quote": visible[line - 1]}
                ],
                "limitations": [],
            }
        }
    return {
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


def _ready_stage(service: IngestService, prefix: str) -> dict:
    with service._database() as database:
        stages = dict(
            database.execute("SELECT task_id, stage FROM tasks").fetchall()
        )
    return next(
        info
        for info in service.ready_tasks()
        if stages[info["task_id"]].startswith(prefix)
    )


def _structure_without_bibliography(service: IngestService) -> dict:
    run = service.ingest()
    task_id = run["ready_tasks"][0]["task_id"]
    first = _submit(service, task_id, _NO_BIBLIOGRAPHY)
    assert first["outcome"] == "retry_required"
    assert first["confirmable"] is True
    assert any(
        "confirm=true" in item["instruction"] for item in first["diagnostics"]
    )
    confirmed = _submit(service, task_id, _NO_BIBLIOGRAPHY, confirm=True)
    assert confirmed["outcome"] == "accepted_with_warnings"
    return run


def _mark_citation(service: IngestService) -> None:
    citation_id = service.ready_tasks()[0]["task_id"]
    task = service.get_task(citation_id)
    assert task["bibliography"]["references"] == []
    assert (
        service.submit_task(
            citation_id,
            "@@ [L3] @@\nBody text cites "
            '<pc-cite resolution="missing_reference">Smith (2020)</pc-cite>.',
            task["claim_token"],
        )["outcome"]
        == "accepted"
    )


def test_confirmed_missing_bibliography_skips_stage_and_completes(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path)
    run = _structure_without_bibliography(service)
    _mark_citation(service)
    while service.ready_tasks():
        info = service.ready_tasks()[0]
        if info["stage"] == "front_matter":
            answer_front_matter(service, info["task_id"])
            continue
        task = service.get_task(info["task_id"])
        payload = _payload(service, task, info["revision_id"])
        res = service.submit_task(
            info["task_id"], json.dumps(payload), task["claim_token"]
        )
        assert res["outcome"] == "accepted", res

    status = service.ingest_status(run["run_id"], full_review=True)
    assert status["state"] == "completed"
    review = status["review"][0]
    assert review["status"] == "ready_to_finalize_with_warnings"
    assert {
        (issue["stage"], issue["code"], resolution)
        for issue in review["issues"]
        for resolution in issue["resolutions"]
    } == {
        ("structure", "missing_bibliography_boundary", "confirmed_by_worker"),
        ("bibliography", "no_bibliography", "stage_skipped"),
    }
    manifest = json.loads(
        service.store.read_text(review["revision_id"], "manifest.json")
    )
    assert [issue["code"] for issue in manifest["issues"]] == [
        "missing_bibliography_boundary",
        "no_bibliography",
    ]
    assert manifest["unresolved_occurrence_count"] == 1


def test_confirm_needs_a_concern_the_server_raised(tmp_path: Path) -> None:
    service = _service(tmp_path)
    task_id = service.ingest()["ready_tasks"][0]["task_id"]

    result = _submit(service, task_id, _NO_BIBLIOGRAPHY, confirm=True)

    assert result["outcome"] == "retry_required"
    assert result["confirmable"] is True


def test_confirm_does_not_waive_hard_errors(tmp_path: Path) -> None:
    service = _service(tmp_path)
    task_id = service.ingest()["ready_tasks"][0]["task_id"]
    assert _submit(service, task_id, _NO_BIBLIOGRAPHY)["outcome"] == (
        "retry_required"
    )

    rewritten = _NO_BIBLIOGRAPHY.replace("Intro", "Introduction")
    result = _submit(service, task_id, rewritten, confirm=True)

    assert result["outcome"] == "retry_required"
    assert result["confirmable"] is False


def test_section_coverage_gap_can_be_confirmed(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = _structure_without_bibliography(service)
    _mark_citation(service)
    sections = _ready_stage(service, "summaries:sections")
    empty = json.dumps({"sections": []})

    first = _submit(service, sections["task_id"], empty)
    assert first["outcome"] == "retry_required"
    assert first["confirmable"] is True
    assert _submit(service, sections["task_id"], empty, confirm=True)[
        "outcome"
    ] == "accepted_with_warnings"

    issues = service.ingest_status(run["run_id"], full_review=True)["review"][0]["issues"]
    assert ("summaries", "summary_section_coverage_mismatch") in {
        (issue["stage"], issue["code"]) for issue in issues
    }


def test_structured_task_degrades_instead_of_aborting(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = _structure_without_bibliography(service)
    _mark_citation(service)
    paper = _ready_stage(service, "summaries:paper")
    for _ in range(7):
        assert _submit(service, paper["task_id"], "not json")["outcome"] == (
            "retry_required"
        )

    result = _submit(service, paper["task_id"], "not json")

    assert result["outcome"] == "accepted_with_warnings"
    assert result["warnings"]
    while service.ready_tasks():
        info = service.ready_tasks()[0]
        if info["stage"] == "front_matter":
            answer_front_matter(service, info["task_id"])
            continue
        task = service.get_task(info["task_id"])
        payload = _payload(service, task, info["revision_id"])
        service.submit_task(info["task_id"], json.dumps(payload), task["claim_token"])
    status = service.ingest_status(run["run_id"], full_review=True)
    assert status["state"] == "completed"
    assert ("summaries", "invalid_json_response", "retries_exhausted") in {
        (issue["stage"], issue["code"], resolution)
        for issue in status["review"][0]["issues"]
        for resolution in issue["resolutions"]
    }
    summaries = json.loads(
        service.store.read_text(paper["revision_id"], "summaries.json")
    )
    assert summaries["paper"] is None
    assert summaries["document"]["status"] == "incomplete"


def test_summary_retry_accepts_patch_and_diagnoses_closest_text(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path)
    run = _structure_without_bibliography(service)
    _mark_citation(service)
    paper = _ready_stage(service, "summaries:paper")
    task = service.get_task(paper["task_id"])
    good = _payload(service, task, paper["revision_id"])
    quote = good["paper"]["evidence"][0]["quote"]
    bad = json.loads(json.dumps(good))
    bad["paper"]["evidence"][0]["quote"] = quote[:-1] + "Z"

    first = service.submit_task(paper["task_id"], json.dumps(bad), task["claim_token"])
    assert first["outcome"] == "retry_required"
    flat = json.dumps(first["diagnostics"])
    assert '"expected_text":""' not in flat.replace(" ", "")
    assert quote[:-1] in flat
    assert "closest_source_text" in flat
    assert "patch" in first["next"]["instruction"]

    patch = {"patch": {"evidence": good["paper"]["evidence"]}}
    second = service.submit_task(
        paper["task_id"], json.dumps(patch), task["claim_token"]
    )
    assert second["outcome"] == "accepted"

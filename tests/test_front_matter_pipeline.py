"""front_matter through the service: footnote ranges offered and accepted; abandoned tasks settle."""
from __future__ import annotations

import json
from pathlib import Path

from test_front_matter import _service, _to_bibliography
from test_ingest_recovery import _finish_structured_enrichment
from paperclaw_mcp.service import IngestService

_BODY_LAST = 90


def _long_text() -> str:
    """A 100-line paper: front block, body, a footnote affiliation at L90-91, references from L95."""
    lines = {1: "Title", 2: "Jan Hurt 1 , Ada Lovelace 2", 3: "1 Complexity Science Hub, Vienna"}
    for number in range(4, _BODY_LAST):
        lines[number] = f"Body sentence number {number} without cues."
    lines[90] = "2 University of Example"
    lines[91] = "Corresponding author: ada@example.org"
    for number in range(92, 95):
        lines[number] = f"Body sentence number {number} without cues."
    lines[95] = "References"
    for number in range(96, 101):
        lines[number] = f"Smith. 2020. Book {number} at the Nowhere Press."
    return "\n".join(lines[number] for number in range(1, 101)) + "\n"


_LONG_STRUCTURE = "\n".join(
    [
        "@@ [L1] @@",
        "<pc-title>Title</pc-title>",
        "@@ [L95] @@",
        '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
        "@@ [L96] @@",
        "Smith. 2020. Book 96 at the Nowhere Press.",
        "@@ [L97] @@",
        "Smith. 2020. Book 97 at the Nowhere Press.",
        "@@ [L98] @@",
        "Smith. 2020. Book 98 at the Nowhere Press.",
        "@@ [L99] @@",
        "Smith. 2020. Book 99 at the Nowhere Press.",
        "@@ [L100] @@",
        "Smith. 2020. Book 100 at the Nowhere Press.</pc-bibliography>",
    ]
)

_FOOTNOTE_FRONT = "\n".join(
    [
        "@@ [L2] @@",
        '<pc-author affils="1">Jan Hurt</pc-author> 1 , <pc-author affils="2">Ada Lovelace</pc-author> 2',
        "@@ [L3] @@",
        '1 <pc-affil key="1">Complexity Science Hub, Vienna</pc-affil>',
        "@@ [L90] @@",
        '2 <pc-affil key="2">University of Example</pc-affil>',
    ]
)


def test_footnote_affiliation_at_line_ninety_is_offered_and_accepted_end_to_end(tmp_path: Path) -> None:
    service = _service(tmp_path, _long_text())
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    task = service.get_task(structure_id)
    assert service.submit_task(structure_id, _LONG_STRUCTURE, task["claim_token"])["outcome"] == "accepted"
    revision_id = run["imported"][0]["revision_id"]

    front_id = next(t["task_id"] for t in service.ready_tasks() if t["stage"] == "front_matter")
    claimed = service.get_task(front_id)
    # the paper start, then the footnote run printed far below the author block
    assert claimed["source"]["allowed_ranges"] == [
        {"start_line": 1, "end_line": 60},
        {"start_line": 90, "end_line": 91},
    ]
    footnote = service.read_task_lines(front_id, 90, 91, claimed["claim_token"])
    assert footnote.split("\n")[1] == "L90\t2 University of Example"
    # a line between the two ranges is readable as context only
    assert "context-only" in service.read_task_lines(front_id, 61, 62, claimed["claim_token"]).split("\n")[0]

    result = service.submit_task(front_id, _FOOTNOTE_FRONT, claimed["claim_token"])
    assert result["outcome"] == "accepted" and result["artifact"] == "front_matter.records.json"
    records = json.loads(service.store.read_text(revision_id, "front_matter.records.json"))
    assert {item["key"]: item["source_units"] for item in records["affiliations"]} == {
        "1": ["L3"],
        "2": ["L90"],
    }
    assert [item["affil_keys"] for item in records["authors"]] == [["1"], ["2"]]


def _finish_other_stages(service: IngestService, run: dict) -> None:
    for info in [t for t in service.ready_tasks() if t["stage"] == "citations"]:
        task = service.get_task(info["task_id"])
        assert service.submit_task(info["task_id"], "", task["claim_token"])["outcome"] == "accepted"
    _finish_structured_enrichment(service)


def test_declined_front_matter_settles_and_revision_completes_with_warning(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = _to_bibliography(service)
    revision_id = run["imported"][0]["revision_id"]
    front_id = next(t["task_id"] for t in service.ready_tasks() if t["stage"] == "front_matter")
    held = service.get_task(front_id)

    declined = service.submit_task(
        front_id,
        "",
        held["claim_token"],
        decline={"code": "cannot_complete", "reason": "the affiliation block is illegible"},
    )
    assert declined["outcome"] == "accepted_with_warnings" and declined["declined"] == "cannot_complete"
    # the other stages still hold the revision: no completion yet
    assert service.ingest_status(run["run_id"])["state"] != "completed"

    _finish_other_stages(service, run)
    assert service.ingest_status(run["run_id"])["state"] == "completed"
    manifest = json.loads(service.store.read_text(revision_id, "manifest.json"))
    assert manifest["status"] == "ready_to_finalize_with_warnings"
    assert manifest["stages"]["front_matter"] == "accepted_with_warnings"
    assert "front_matter" not in manifest["artifacts"]
    assert [i["code"] for i in manifest["issues"] if i["stage"] == "front_matter"] == [
        "front_matter_not_completed"
    ]
    assert not service.store.revision_path(revision_id, "front_matter.records.json").is_file()

    service.finalize_revision(revision_id)
    with service._corpus()._read_connection() as con:
        authors = con.execute("SELECT COUNT(*) FROM publication_authors").fetchone()[0]
        affiliations = con.execute("SELECT COUNT(*) FROM publication_affiliations").fetchone()[0]
    assert authors == 0 and affiliations == 0


def test_front_matter_with_exhausted_lease_attempts_settles_and_completes(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = _to_bibliography(service)
    revision_id = run["imported"][0]["revision_id"]
    front_id = next(t["task_id"] for t in service.ready_tasks() if t["stage"] == "front_matter")
    # seven attempts already used; the next lost lease is the eighth and last
    with service._database() as database:
        database.execute("UPDATE tasks SET attempts = 7 WHERE task_id = ?", [front_id])
    service.get_task(front_id)
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET lease_expires_at = current_timestamp - INTERVAL '1 second' WHERE task_id = ?",
            [front_id],
        )
    _finish_other_stages(service, run)
    service.ingest_resume(run["run_id"])

    with service._database() as database:
        state, attempts, issues = database.execute(
            "SELECT state, attempts, issues FROM tasks WHERE task_id = ?", [front_id]
        ).fetchone()
    assert (state, attempts) == ("accepted_with_warnings", 8)
    assert [i["code"] for i in json.loads(issues)] == ["front_matter_not_completed"]
    assert service.ingest_status(run["run_id"])["state"] == "completed"
    manifest = json.loads(service.store.read_text(revision_id, "manifest.json"))
    assert manifest["status"] == "ready_to_finalize_with_warnings"
    assert not service.store.revision_path(revision_id, "front_matter.records.json").is_file()

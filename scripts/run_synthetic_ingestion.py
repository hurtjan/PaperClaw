#!/usr/bin/env python3
"""Run fixture answers through the local service-level ingestion simulation.

This fixture-answer/service-level runner submits trusted, source-preserving
answers through service claim/read/renew/submit methods and uses a synthetic
PDF extraction stub. It is not a real-PDF or live-worker E2E run, and does not
prove restricted worker dispatch. See docs/LIVE_INGESTION_E2E.md for that path.
"""
from __future__ import annotations

import hashlib
import json
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from paperclaw_mcp.config import Settings
from paperclaw_mcp.markup import strip_markers
from paperclaw_mcp.service import ExtractedPdf, IngestService


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures" / "ingestion_examples"


@dataclass(frozen=True)
class Fixture:
    stem: str
    text: str
    expected: dict[str, Any]


def _address(line: int, content: str) -> str:
    return f"@@ [L{line}] @@\n{content}"


def _plain_lines(service: IngestService, revision_id: str, artifact: str) -> list[str]:
    return [strip_markers(line) for line in service.store.read_text(revision_id, artifact).splitlines()]


def _load_fixtures() -> list[Fixture]:
    result: list[Fixture] = []
    for path in sorted(FIXTURES.glob("*.txt")):
        expected_path = FIXTURES / "expected" / f"{path.stem}.json"
        result.append(
            Fixture(
                stem=path.stem,
                text=path.read_text(encoding="utf-8"),
                expected=json.loads(expected_path.read_text(encoding="utf-8")),
            )
        )
    # A small generated edge: bibliography processing is present, while the
    # citation stage is empty and therefore creates no context task.
    result.append(
        Fixture(
            stem="generated_bibliography_only",
            text="Bibliography-Only Note\nAri Example\n2026\n\nReferences\nExample, Ari. 2020. An Uncited Work. Fixture Journal 1 (1): 1-2.\n",
            expected={
                "document": {
                    "title": "Bibliography-Only Note",
                    "authors": ["Ari Example"],
                    "year": 2026,
                    "sections": [{"name": "References", "line": 5}],
                },
                "bibliography": {
                    "style": "author_year",
                    "entries": [{"reference_key": "example_2020", "source_line": 6, "cited": False}],
                },
                "citations": {"occurrence_count": 0, "resolved_count": 0, "unresolved_count": 0, "occurrences": []},
                "summaries": {
                    "whole_paper": {"summary": "A bibliography-only fixture with no in-text citations.", "evidence": [{"line": 1, "text": "Bibliography-Only Note"}]},
                    "sections": [],
                },
            },
        )
    )
    return result


def _structure_payload(fixture: Fixture) -> str:
    document = fixture.expected["document"]
    bibliography = fixture.expected["bibliography"]
    lines = fixture.text.splitlines()
    headings = {item["line"]: item["name"] for item in document["sections"]}
    reference_lines = {item["source_line"] for item in bibliography["entries"]}
    last_reference = max(reference_lines)
    fragments: list[str] = []
    for number, raw in enumerate(lines, 1):
        marked: str | None = None
        if raw == document["title"]:
            marked = f"<pc-title>{raw}</pc-title>"
        elif raw == str(document.get("year")):
            marked = f"<pc-year>{raw}</pc-year>"
        elif number in headings:
            name = headings[number]
            if name.lower() in {"references", "bibliography"}:
                marked = (
                    f'<pc-bibliography type="{bibliography["style"]}">'
                    f"<pc-heading>{raw}</pc-heading>"
                )
            else:
                marked = f"<pc-heading>{raw}</pc-heading>"
        elif document.get("authors") and raw and all(author in raw for author in document["authors"]):
            marked = raw
            for author in document["authors"]:
                marked = marked.replace(author, f"<pc-author>{author}</pc-author>", 1)
        if number == last_reference:
            marked = (marked if marked is not None else raw) + "</pc-bibliography>"
        if marked is not None:
            fragments.append(_address(number, marked))
    return "\n".join(fragments)


def _front_matter_payload(fixture: Fixture) -> str:
    """Mark the printed author names (never any affiliation) on their source line."""
    authors = fixture.expected["document"].get("authors") or []
    fragments = []
    for number, raw in enumerate(fixture.text.splitlines()[:60], 1):
        if authors and raw and all(author in raw for author in authors):
            marked = raw
            for author in authors:
                marked = marked.replace(author, f"<pc-author>{author}</pc-author>", 1)
            fragments.append(_address(number, marked))
    return "\n".join(fragments)


def check_wire(service: IngestService, task: dict[str, Any]) -> None:
    """Worker-visible invariants of every get_task reply: the stage prompt is
    intact (never shortened) and the wire string fits the cap."""
    prompt = service._prompt(task["stage"], task["phase"])
    if prompt not in task["instructions"]:
        raise RuntimeError(f"{task['task_id']} instructions differ from the stage prompt")
    cap = service.settings.max_task_payload_chars
    if len(service.wire(task)) > cap:
        raise RuntimeError(f"{task['task_id']} reply exceeds the cap {cap}")


def _read_and_renew(service: IngestService, task: dict[str, Any]) -> None:
    """Read every allowed range as text (`#task <id> lines a-b [next=N]` header, then `L<n>\\t<text>`)."""
    for item in task["source"]["allowed_ranges"]:
        start, end = item["start_line"], item["end_line"]
        while start <= end:
            reply = service.read_task_lines(task["task_id"], start, end, task["claim_token"])
            if not (isinstance(reply, str) and reply.startswith("#task")):
                raise RuntimeError(f"{task['task_id']} read failed: {reply}")
            if len(reply) > service.settings.max_task_payload_chars:
                raise RuntimeError(f"{task['task_id']} read exceeds the cap")
            header = reply.split("\n", 1)[0]
            start = int(header.split("next=")[1].split()[0]) if "next=" in header else end + 1
    renewed = service.renew_task_lease(task["task_id"], task["claim_token"])
    if "error" in renewed:
        raise RuntimeError(f"{task['task_id']} renewal failed: {renewed}")


def _bibliography_index_payload(fixture: Fixture) -> str:
    lines = fixture.text.splitlines()
    return "\n".join(
        _address(item["source_line"], f'<pc-bib id="fixture_{ordinal}">{lines[item["source_line"] - 1]}</pc-bib>')
        for ordinal, item in enumerate(fixture.expected["bibliography"]["entries"], 1)
    )


def _citation_payload(fixture: Fixture, task: dict[str, Any]) -> str:
    expected_entries = fixture.expected["bibliography"]["entries"]
    handles = {
        item["reference_key"]: actual["id"]
        for item, actual in zip(expected_entries, task["bibliography"]["references"], strict=True)
    }
    fragments: list[str] = []
    for item in fixture.expected["citations"]["occurrences"]:
        references = [handles[key] for key in item["reference_keys"]]
        attribute = ""
        if len(references) == 1:
            attribute = f' ref="{references[0]}"'
        elif references:
            attribute = f' refs="{" ".join(references)}"'
        elif item["resolution"] == "unresolved_ambiguous":
            attribute = ' resolution="ambiguous"'
        elif item["resolution"] == "unresolved_missing_reference":
            attribute = ' resolution="missing_reference"'
        elif item["resolution"] == "unresolved":
            attribute = ' resolution="unresolved"'
        fragments.append(
            _address(
                item["source_line"],
                f"<pc-cite{attribute}>{item['visible_text']}</pc-cite>",
            )
        )
    return "\n".join(fragments)


def _context_payload(fixture: Fixture, task: dict[str, Any]) -> str:
    """Judge each assigned occurrence; the server cuts the context text itself.

    The worker contract is judgments only (occurrence_id, purpose, stance, claim,
    confidence, optional uncertainty). The fixture's expected context is checked
    against the server-cut text in _drive_fixture, not supplied here.
    """
    records: list[dict[str, Any]] = []
    occ = task["assignment"]["occ"]  # v2 table: cols + rows; ids are short (prefix in occ_prefix)
    cols = occ["cols"]
    for values in occ["rows"]:
        row = dict(zip(cols, values, strict=True))
        unresolved = bool(row.get("unres") or row.get("why") or not row["refs"])
        records.append(
            {
                "occurrence_id": row["id"],
                "purpose": "background",
                "stance": "neutral",
                "claim": f"The paper cites {row['cited']} as background.",
                "confidence": "medium",
                "uncertainty": "No bibliography mapping is available." if unresolved else None,
            }
        )
    return json.dumps({"contexts": records})


def _evidence(value: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"source_units": [f"L{item['line']}"], "quote": item["text"]} for item in value]


def _summary_payload(fixture: Fixture, task: dict[str, Any]) -> str:
    expected = fixture.expected["summaries"]
    if task["assignment"]["kind"] == "paper":
        paper = expected["whole_paper"]
        return json.dumps({"paper": {"summary": paper["summary"], "evidence": _evidence(paper["evidence"]), "limitations": []}})
    expected_sections = {item["section"].lower(): item for item in expected["sections"]}
    records: list[dict[str, Any]] = []
    secs = task["assignment"]["secs"]
    for values in secs["rows"]:
        section = dict(zip(secs["cols"], values, strict=True))
        heading = section.get("heading", "")
        match = next((item for name, item in expected_sections.items() if name in heading.lower()), None)
        if match is None:
            first = int(re.match(r"L?(\d+)", section["lines"]).group(1))
            match = {
                "summary": f"Fixture adapter summary for {heading}.",
                "evidence": [{"line": first, "text": _plain_source_line(fixture, first)}],
            }
        records.append({"section_id": section["section_id"], "summary": match["summary"], "evidence": _evidence(match["evidence"]), "limitations": []})
    return json.dumps({"sections": records})


def _plain_source_line(fixture: Fixture, line: int) -> str:
    return fixture.text.splitlines()[line - 1]


def _submit(service: IngestService, task: dict[str, Any], payload: str) -> dict[str, Any]:
    # A paper that prints no authors confirms the front-matter concern. The
    # server confirms only a concern it has already raised, so the first
    # submission is plain; on retry_required, reacquire and resubmit unchanged.
    confirmable = task["stage"] == "front_matter" and not payload
    result = service.submit_task(task["task_id"], payload, task["claim_token"])
    if confirmable and result["outcome"] == "retry_required":
        task = service.get_task(task["task_id"])
        if "error" in task:
            raise RuntimeError(f"{task['task_id']} reacquire failed: {task}")
        _read_and_renew(service, task)
        result = service.submit_task(task["task_id"], payload, task["claim_token"], confirm=True)
    if result["outcome"] not in {"accepted", "accepted_with_warnings", "continue"}:
        raise RuntimeError(f"{task['stage']}/{task['phase']} rejected: {result}")
    return result


def _drive_fixture(fixture: Fixture, root: Path) -> dict[str, Any]:
    settings = Settings(root)
    service = IngestService(settings)
    # This driver polls ready_tasks itself and runs outside pytest, so offer
    # suppression (default 600 s) must not hide tasks from it.
    service.offer_seconds = 0
    (settings.inbox / "fixture.pdf").write_bytes(b"synthetic-fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=fixture.text, page_count=1, extractor="synthetic_fixture", extractor_version="1"
    )
    run = service.ingest()
    revision_id = run["imported"][0]["revision_id"]
    malformed_checked = False
    accepted_stages: list[str] = []
    while True:
        status = service.ingest_status(run["run_id"])
        if status["state"] == "completed":
            break
        ready = service.ready_tasks()
        if not ready:
            raise RuntimeError(f"{fixture.stem} stalled: {status}")
        for ready_task in ready:
            task = service.get_task(ready_task["task_id"])
            if "error" in task:
                raise RuntimeError(f"{fixture.stem} acquire failed: {task}")
            check_wire(service, task)
            _read_and_renew(service, task)
            if task["stage"] in {"citation_contexts", "summaries"} and not malformed_checked:
                rejected = service.submit_task(task["task_id"], "{}", task["claim_token"])
                if rejected["outcome"] != "retry_required":
                    raise RuntimeError(f"malformed structured response was not retried: {rejected}")
                malformed_checked = True
                task = service.get_task(task["task_id"])
                check_wire(service, task)
                _read_and_renew(service, task)
            if task["stage"] == "structure":
                payload = _structure_payload(fixture)
            elif task["stage"] == "bibliography":
                payload = _bibliography_index_payload(fixture) if task["phase"] == "index" else ""
            elif task["stage"] == "front_matter":
                payload = _front_matter_payload(fixture)
            elif task["stage"] == "citations":
                payload = _citation_payload(fixture, task)
            elif task["stage"] == "citation_contexts":
                payload = _context_payload(fixture, task)
            elif task["stage"] == "summaries":
                payload = _summary_payload(fixture, task)
            else:
                raise RuntimeError(f"unknown fixture stage: {task['stage']}")
            result = _submit(service, task, payload)
            accepted_stages.append(f"{task['stage']}/{task['phase']}:{result['outcome']}")

    expected_counts = fixture.expected["citations"]
    citations = json.loads(service.store.read_text(revision_id, "citations.json"))
    contexts = json.loads(service.store.read_text(revision_id, "citation_contexts.json"))
    summaries = json.loads(service.store.read_text(revision_id, "summaries.json"))
    actual = {
        "occurrence_count": len(citations["occurrences"]),
        "resolved_count": sum(item["status"] == "resolved" for item in citations["occurrences"]),
        "unresolved_count": sum(item["status"].startswith("unresolved") for item in citations["occurrences"]),
    }
    if actual != {key: expected_counts[key] for key in actual}:
        raise RuntimeError(f"{fixture.stem} citation mismatch: expected {expected_counts}, got {actual}")
    for expected, observed in zip(expected_counts["occurrences"], citations["occurrences"], strict=True):
        if observed["visible_text"] != expected["visible_text"]:
            raise RuntimeError(f"{fixture.stem} citation text mismatch: {observed}")
        expected_status = expected["resolution"]
        if observed["status"] != expected_status or len(observed["reference_ids"]) != len(expected["reference_keys"]):
            raise RuntimeError(f"{fixture.stem} citation mapping mismatch: {observed}")
    if len(contexts["contexts"]) != actual["occurrence_count"]:
        raise RuntimeError(f"{fixture.stem} context coverage mismatch")
    for expected, observed in zip(expected_counts["occurrences"], citations["occurrences"], strict=True):
        # Only fixtures that still define an expected context are compared.
        if "context" not in expected:
            continue
        observed_current = (observed.get("context") or {}).get("current") or {}
        if observed_current.get("text") != expected["context"]["current"]["text"]:
            raise RuntimeError(f"{fixture.stem} context semantic mismatch: {observed}")
    if summaries["paper"]["summary"] != fixture.expected["summaries"]["whole_paper"]["summary"]:
        raise RuntimeError(f"{fixture.stem} whole-paper summary changed")
    summary_by_heading = {item["section_id"]: item for item in summaries["sections"]}
    for expected in fixture.expected["summaries"]["sections"]:
        if not any(item["summary"] == expected["summary"] for item in summary_by_heading.values()):
            raise RuntimeError(f"{fixture.stem} expected section summary is absent: {expected['section']}")

    finalized = service.finalize_revision(revision_id)
    publication_id = finalized["publication_id"]
    if service._corpus().publication(publication_id) is None or len(service._corpus().citations_for(publication_id)) != actual["occurrence_count"]:
        raise RuntimeError(f"{fixture.stem} corpus citation readback mismatch")
    summary_readback = service._corpus().summaries_for(publication_id)
    with duckdb.connect(str(settings.corpus_database), read_only=True) as con:
        context_count = con.execute("SELECT COUNT(*) FROM citation_contexts WHERE occurrence_id IN (SELECT occurrence_id FROM citation_occurrences WHERE publication_id = ?)", [publication_id]).fetchone()[0]
    if context_count != actual["occurrence_count"] or summary_readback["paper"] is None:
        raise RuntimeError(f"{fixture.stem} corpus context or summary readback mismatch")
    # The corpus alone must say where the paper came from, and import must recognise the file from it.
    with duckdb.connect(str(settings.corpus_database), read_only=True) as con:
        provenance = json.loads(con.execute("SELECT CAST(provenance AS VARCHAR) FROM publication_revisions WHERE revision_id = ?", [revision_id]).fetchone()[0])
    source = provenance.get("source") or {}
    if (source.get("sha256") != hashlib.sha256(b"synthetic-fixture").hexdigest() or source.get("name") != "fixture.pdf"
            or provenance.get("run_id") != run["run_id"] or not (provenance.get("software") or {}).get("version")
            or not {"structure", "summaries"} <= set(provenance.get("stages") or {})
            or not all(stage["workers"] for stage in provenance["stages"].values())
            or not all(item.get("model") for item in (provenance.get("models") or {}).values()) or not provenance.get("models")):
        raise RuntimeError(f"{fixture.stem} corpus provenance incomplete: {provenance}")
    with duckdb.connect(str(settings.database), read_only=True) as con:
        left = con.execute("""SELECT (SELECT count(*) FROM match_candidates WHERE revision_id = $r)
                                   + (SELECT count(*) FROM match_decisions WHERE revision_id = $r AND direction <> 'self' AND coalesce(target_id, '') NOT LIKE 'rev:%')
                                   + (SELECT count(*) FROM tasks WHERE revision_id = $r AND accepted_content <> '')
                                   + (SELECT count(*) FROM task_submissions s JOIN tasks t USING (task_id) WHERE t.revision_id = $r AND s.content <> '')""", {"r": revision_id}).fetchone()[0]
    if left:
        raise RuntimeError(f"{fixture.stem} finalize left {left} bulky working rows in the ingestion database")
    if service.ingest_status(run["run_id"])["state"] != "completed":
        raise RuntimeError(f"{fixture.stem} run is no longer completed after finalize cleanup")
    settings.database.unlink()
    (settings.inbox / "again.pdf").write_bytes(b"synthetic-fixture")
    again = IngestService(settings).ingest()
    if again["imported"]:
        raise RuntimeError(f"{fixture.stem} a file already in the corpus was imported again: {again}")
    return {"fixture": fixture.stem, "revision_id": revision_id, "accepted_stages": accepted_stages, "references": len(citations["references"]), "citations": actual, "contexts": len(contexts["contexts"]), "section_summaries": len(summaries["sections"]), "malformed_structured_retry": malformed_checked, "finalization": finalized["state"]}


def main() -> None:
    results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="paperclaw-synthetic-") as temporary:
        base = Path(temporary)
        for fixture in _load_fixtures():
            results.append(_drive_fixture(fixture, base / fixture.stem))
    print(json.dumps({"scope": "fixture-answer/service-level simulation; extraction is stubbed; no live restricted-worker dispatch", "fixtures": results}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

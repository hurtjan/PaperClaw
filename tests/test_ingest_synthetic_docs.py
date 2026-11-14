from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sys
from pathlib import Path
from typing import Any, Iterator

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService, ValidationError

FIXTURES = Path(__file__).parent / "fixtures" / "synthetic_docs"
DOC_IDS = sorted(path.stem for path in FIXTURES.glob("*.txt"))


def _expected_normalized(text: str) -> str:
    """Mirror the documented normalization rules: LF endings, per-line trailing
    whitespace stripped, exactly one trailing newline, sequential [L#] address."""
    unified = text.replace("\r\n", "\n").replace("\r", "\n")
    stripped = "\n".join(line.rstrip() for line in unified.split("\n"))
    body = stripped.rstrip("\n")
    if not body:
        return ""
    return "".join(
        f"[L{index}] {line}\n" for index, line in enumerate(body.split("\n"), 1)
    )


@pytest.mark.parametrize("doc_id", DOC_IDS)
def test_ingest_synthetic_doc_intake(tmp_path: Path, doc_id: str) -> None:
    body = (FIXTURES / f"{doc_id}.txt").read_text(encoding="utf-8")

    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=body,
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )

    run = service.ingest()

    assert run["state"] == "runnable"
    assert run["scan_complete"] is True
    assert len(run["imported"]) == 1
    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id

    assert (artifacts / "source.pdf").read_bytes() == b"fixture"
    raw = artifacts / "raw.txt"
    normalized = artifacts / "normalized.txt"
    assert raw.is_file()
    assert normalized.is_file()

    # raw.txt is the extracted text verbatim.
    assert raw.read_text(encoding="utf-8") == body

    # normalized.txt carries sequential [L#] addressing and follows the
    # normalization rules (LF only, stripped trailing whitespace, one newline).
    normalized_text = normalized.read_text(encoding="utf-8")
    assert normalized_text == _expected_normalized(body)
    assert "\r" not in normalized_text
    assert normalized_text.endswith("\n")
    assert not normalized_text.endswith("\n\n")
    addressed = normalized_text.splitlines()
    assert addressed
    for index, line in enumerate(addressed, 1):
        prefix = f"[L{index}] "
        assert line.startswith(prefix)
        # Content carries no trailing whitespace (blank source lines address to
        # just the "[L#] " separator).
        assert line[len(prefix) :] == line[len(prefix) :].rstrip()

    run = service.ingest_status(run["run_id"], verbose=True)  # compact replies carry no open_tasks
    structure_tasks = [task for task in run["open_tasks"] if task["stage"] == "structure"]
    assert len(structure_tasks) == 1
    assert structure_tasks[0]["state"] == "pending"
    assert structure_tasks[0]["phase"] == "main"
    assert [task for task in run["ready_tasks"] if task["stage"] == "structure"]


@pytest.mark.parametrize(
    ("filename", "body", "expected_raw", "expected_addressed"),
    [
        (
            "notes.md",
            b"# A heading\r\n\r\nA paragraph.  \r\n",
            "# A heading\n\nA paragraph.  \n",
            "[L1] # A heading\n[L2] \n[L3] A paragraph.\n",
        ),
        (
            "notes.txt",
            "First line\rSecond line\r\n".encode("utf-8"),
            "First line\nSecond line\n",
            "[L1] First line\n[L2] Second line\n",
        ),
    ],
)
def test_ingest_utf8_text_inbox_source(
    tmp_path: Path,
    filename: str,
    body: bytes,
    expected_raw: str,
    expected_addressed: str,
) -> None:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / filename).write_bytes(body)

    run = service.ingest()

    assert run["state"] == "runnable"
    assert len(run["imported"]) == 1
    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id
    suffix = Path(filename).suffix
    assert (artifacts / f"source{suffix}").read_bytes() == body
    assert (artifacts / "raw.txt").read_text(encoding="utf-8") == expected_raw
    assert (artifacts / "normalized.txt").read_text(encoding="utf-8") == expected_addressed

    run = service.ingest_status(run["run_id"], verbose=True)  # compact replies carry no open_tasks
    structure_tasks = [task for task in run["open_tasks"] if task["stage"] == "structure"]
    assert len(structure_tasks) == 1
    assert structure_tasks[0]["state"] == "pending"
    with service._database() as database:
        source = database.execute(
            """SELECT s.source_name, r.extractor, r.extractor_version, r.page_count
               FROM sources s JOIN revisions r USING (source_id)
               WHERE r.revision_id = ?""",
            [revision_id],
        ).fetchone()
    assert source == (filename, "UTF-8 text", "1", 0)


_BOM = b"\xef\xbb\xbf"


@pytest.mark.parametrize(
    ("filename", "body", "reason"),
    [
        pytest.param("bad.md", b"# Title\n\xff\xfe not utf-8\n", "not valid UTF-8", id="invalid-utf8-md"),
        pytest.param("bad.txt", b"caf\xe9 latin-1\n", "not valid UTF-8", id="invalid-utf8-txt"),
        pytest.param("cut.md", b"euro \xe2\x82", "not valid UTF-8", id="truncated-multibyte-md"),
        pytest.param("empty.md", b"", "text source is empty", id="empty-md"),
        pytest.param("empty.txt", b"", "text source is empty", id="empty-txt"),
        pytest.param("blank.md", b" \n\t\r\n\r\n  ", "text source is empty", id="whitespace-only-md"),
        pytest.param("blank.txt", b"\n\n\n", "text source is empty", id="whitespace-only-txt"),
        pytest.param("bom.md", _BOM, "text source is empty", id="bom-only-md"),
        pytest.param("bom_blank.txt", _BOM + b" \r\n", "text source is empty", id="bom-and-whitespace-txt"),
    ],
)
def test_ingest_rejects_invalid_or_empty_text_source(
    tmp_path: Path, filename: str, body: bytes, reason: str
) -> None:
    service = IngestService(Settings(tmp_path))
    source = service.settings.inbox / filename
    source.write_bytes(body)

    # The scan aborts with a validation error (as an unreadable PDF does)
    # instead of importing anything from the bad source.
    with pytest.raises(ValidationError, match=reason):
        service.ingest()

    with service._database() as database:
        for table in ("sources", "revisions", "tasks", "run_tasks"):
            assert database.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
        runs = database.execute(
            "SELECT state, scan_complete, last_error FROM ingest_runs"
        ).fetchall()
    assert runs == [("blocked", False, "ValidationError")]
    assert list(service.settings.artifacts.iterdir()) == []
    assert source.read_bytes() == body
    unfinished = service.ingest_status()["unfinished_runs"]
    assert [item["state"] for item in unfinished] == ["blocked"]

    # A rejected source leaves no residue: once its content is fixed, a new run
    # imports it normally.
    source.write_bytes(b"# Fixed\n\nBody.\n")
    rerun = service.ingest()
    assert rerun["state"] == "runnable"
    assert len(rerun["imported"]) == 1


@pytest.mark.parametrize(
    ("filename", "text", "expected_raw", "expected_addressed"),
    [
        (
            "notes.md",
            "# Title\r\n\r\nBody text.\r\n",
            "# Title\n\nBody text.\n",
            "[L1] # Title\n[L2] \n[L3] Body text.\n",
        ),
        (
            "notes.txt",
            "First line\nSecond line\n",
            "First line\nSecond line\n",
            "[L1] First line\n[L2] Second line\n",
        ),
    ],
)
def test_ingest_strips_leading_utf8_bom_but_keeps_source_bytes(
    tmp_path: Path,
    filename: str,
    text: str,
    expected_raw: str,
    expected_addressed: str,
) -> None:
    body = _BOM + text.encode("utf-8")
    service = IngestService(Settings(tmp_path))
    inbox_file = service.settings.inbox / filename
    inbox_file.write_bytes(body)

    run = service.ingest()

    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id
    raw = (artifacts / "raw.txt").read_text(encoding="utf-8")
    normalized = (artifacts / "normalized.txt").read_text(encoding="utf-8")
    assert raw == expected_raw
    assert normalized == expected_addressed
    assert "\ufeff" not in raw + normalized

    # The immutable source artifact is the original bytes (BOM included) and its
    # recorded hash is the hash of the file that was in the inbox.
    stored = artifacts / f"source{Path(filename).suffix}"
    assert stored.read_bytes() == body == inbox_file.read_bytes()
    with service._database() as database:
        recorded = database.execute(
            "SELECT sha256, byte_count FROM sources"
        ).fetchall()
    assert recorded == [(hashlib.sha256(body).hexdigest(), len(body))]

    # Nothing a worker can see carries the BOM either: line 1 addresses cleanly.
    task = service.get_task(run["ready_tasks"][0]["task_id"])
    assert "\ufeff" not in json.dumps(task, ensure_ascii=False)
    first_line = service.read_task_lines(
        task["task_id"], 1, 1, task["claim_token"]
    ).split("\n")[1]
    expected_first = expected_addressed.splitlines()[0]
    assert first_line == "L1\t" + expected_first.removeprefix("[L1] ")


@pytest.fixture(scope="module")
def fixture_runner() -> Iterator[Any]:
    """Load scripts/run_synthetic_ingestion.py to reuse its fixture-answer builders."""
    path = Path(__file__).resolve().parents[1] / "scripts" / "run_synthetic_ingestion.py"
    name = "_paperclaw_run_synthetic_ingestion"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses resolves string annotations via sys.modules
    spec.loader.exec_module(module)
    try:
        yield module
    finally:
        sys.modules.pop(name, None)


def _drive_to_completion(runner: Any, service: IngestService, run_id: str, fixture: Any) -> None:
    """Answer every task with the fixture's trusted answers, as the synthetic runner does."""
    while service.ingest_status(run_id)["state"] != "completed":
        ready = service.ready_tasks()
        assert ready, service.ingest_status(run_id)
        for ready_task in ready:
            task = service.get_task(ready_task["task_id"])
            assert "error" not in task, task
            runner._read_and_renew(service, task)
            stage = task["stage"]
            if stage == "structure":
                payload = runner._structure_payload(fixture)
            elif stage == "bibliography":
                payload = runner._bibliography_index_payload(fixture) if task["phase"] == "index" else ""
            elif stage == "citations":
                payload = runner._citation_payload(fixture, task)
            elif stage == "citation_contexts":
                payload = runner._context_payload(fixture, task)
            elif stage == "front_matter":
                payload = runner._front_matter_payload(fixture)
            else:
                assert stage == "summaries", stage
                payload = runner._summary_payload(fixture, task)
            runner._submit(service, task, payload)


@pytest.mark.parametrize(
    ("filename", "newline"),
    [
        pytest.param("paper.md", "\n", id="md-lf"),
        pytest.param("paper.txt", "\r\n", id="txt-crlf"),
    ],
)
def test_text_source_is_finalized_into_the_corpus(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fixture_runner: Any,
    filename: str,
    newline: str,
) -> None:
    monkeypatch.delenv("PAPERCLAW_CORPUS_DATABASE", raising=False)
    fixture = next(
        item for item in fixture_runner._load_fixtures() if item.stem == "01_author_year_trial"
    )
    body = fixture.text.replace("\n", newline).encode("utf-8")
    service = IngestService(Settings(tmp_path))
    assert service.settings.corpus_database.is_relative_to(tmp_path)
    (service.settings.inbox / filename).write_bytes(body)

    run = service.ingest()
    revision_id = run["imported"][0]["revision_id"]
    _drive_to_completion(fixture_runner, service, run["run_id"], fixture)

    # Ingestion completion is not publication. The corpus file is written only by finalize, so it is absent here
    # (checked for both params); the guard then makes this a check that no corpus file exists. publication()
    # raises FileNotFoundError on a missing file, so the lookup is only reached once a corpus file exists.
    assert (not service.settings.corpus_database.is_file() or service._corpus().publication("pub_" + revision_id) is None)
    with service._database() as database:
        status, extractor, version, pages = database.execute(
            "SELECT status, extractor, extractor_version, page_count FROM revisions WHERE revision_id = ?",
            [revision_id],
        ).fetchone()
    assert status in {"ready_to_finalize", "ready_to_finalize_with_warnings"}
    assert (extractor, version, pages) == ("UTF-8 text", "1", 0)

    finalized = service.finalize_revision(revision_id)

    publication_id = "pub_" + revision_id
    assert finalized["publication_id"] == publication_id
    assert finalized["publication_state"] == "finalized"
    assert finalized["revision_id"] == revision_id

    # The inbox file moves to processed/<source_id>_<name> and is recorded.
    with service._database() as database:
        source_id, archived_path = database.execute(
            """SELECT s.source_id, s.archived_path FROM sources s
               JOIN revisions r ON r.source_id = s.source_id WHERE r.revision_id = ?""",
            [revision_id],
        ).fetchone()
    expected_path = f"processed/{source_id}_{filename}"
    assert finalized["source_archive"] == {"state": "archived", "path": expected_path}
    assert archived_path == expected_path
    assert not (service.settings.inbox / filename).exists()
    assert (tmp_path / expected_path).read_bytes() == body

    document = fixture.expected["document"]
    publication = service._corpus().publication(publication_id)
    assert publication is not None
    assert publication["revision_id"] == revision_id
    assert publication["title"] == document["title"]
    assert publication["authors"] == document["authors"]
    assert publication["year"] == document["year"]
    assert publication["state"] == "finalized"
    assert [row[0] for row in service._corpus().search_columnar(document["title"], limit=20, exclude_states=["retired"])["rows"]] == [publication_id]

    expected_citations = fixture.expected["citations"]["occurrences"]
    citations = service._corpus().citations_for(publication_id)
    assert sorted(item["visible_text"] for item in citations) == sorted(
        item["visible_text"] for item in expected_citations
    )
    assert len(citations) == fixture.expected["citations"]["occurrence_count"]
    summaries = service._corpus().summaries_for(publication_id)
    assert summaries["paper"]["summary"] == fixture.expected["summaries"]["whole_paper"]["summary"]
    assert summaries["sections"]

    # Finalization neither needs nor disturbs the text source artifact: the
    # workflow record and the immutable original bytes are unchanged.
    artifacts = service.settings.artifacts / revision_id
    assert (artifacts / f"source{Path(filename).suffix}").read_bytes() == body
    assert not (artifacts / "source.pdf").exists()
    with service._database() as database:
        assert database.execute(
            "SELECT extractor, page_count FROM revisions WHERE revision_id = ?",
            [revision_id],
        ).fetchone() == ("UTF-8 text", 0)

    # Re-finalizing the same accepted artifacts is idempotent.
    again = service.finalize_revision(revision_id)
    assert again["publication_id"] == publication_id
    assert again["publication_state"] == "already_finalized"
    assert again["source_archive"] == {"state": "already_archived", "path": expected_path}
    assert len(service._corpus().citations_for(publication_id)) == len(citations)


def test_archive_leaves_missing_or_changed_inbox_files_alone(tmp_path: Path) -> None:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "a.md").write_bytes(b"# A\n\nBody.\n")
    (service.settings.inbox / "b.md").write_bytes(b"# B\n\nBody.\n")
    service.ingest()
    with service._database() as database:
        by_name = dict(
            database.execute(
                "SELECT s.source_name, r.revision_id FROM sources s JOIN revisions r ON r.source_id = s.source_id"
            ).fetchall()
        )

    (service.settings.inbox / "a.md").unlink()
    assert service._archive_source(by_name["a.md"]) == {"state": "not_in_inbox", "source_name": "a.md"}

    (service.settings.inbox / "b.md").write_bytes(b"# B\n\nEdited.\n")
    assert service._archive_source(by_name["b.md"]) == {"state": "inbox_file_changed", "source_name": "b.md"}
    assert (service.settings.inbox / "b.md").read_bytes() == b"# B\n\nEdited.\n"
    assert not service.settings.processed.exists()
    with service._database() as database:
        assert database.execute("SELECT count(*) FROM sources WHERE archived_path IS NOT NULL").fetchone() == (0,)


def test_offers_on_full_paper_lists_every_task_exactly_once(
    tmp_path: Path, fixture_runner: Any
) -> None:
    """Drive a whole paper through ingest_continue results with offers enabled."""
    fixture = next(
        item for item in fixture_runner._load_fixtures() if item.stem == "01_author_year_trial"
    )
    service = IngestService(Settings(tmp_path))
    service.offer_seconds = 600
    (service.settings.inbox / "paper.txt").write_bytes(fixture.text.encode("utf-8"))

    result = service.ingest()
    run_id = result["run_id"]
    listed: dict[tuple[str, str], int] = {}
    for _ in range(60):
        outcomes = []
        for entry in result["ready_tasks"]:
            task_id = entry["task_id"]
            task = service.get_task(task_id)
            assert "error" not in task, task
            # The bibliography task returns once per phase (index, enrich).
            key = (task_id, task["phase"])
            listed[key] = listed.get(key, 0) + 1
            runner = fixture_runner
            runner._read_and_renew(service, task)
            stage = task["stage"]
            if stage == "structure":
                payload = runner._structure_payload(fixture)
            elif stage == "bibliography":
                payload = runner._bibliography_index_payload(fixture) if task["phase"] == "index" else ""
            elif stage == "citations":
                payload = runner._citation_payload(fixture, task)
            elif stage == "citation_contexts":
                payload = runner._context_payload(fixture, task)
            elif stage == "front_matter":
                payload = runner._front_matter_payload(fixture)
            else:
                assert stage == "summaries", stage
                payload = runner._summary_payload(fixture, task)
            runner._submit(service, task, payload)
            outcomes.append({"task_id": task_id, "outcome": "completed"})
        result = service.ingest_continue(run_id, outcomes)
        if result["state"] == "completed":
            break
    assert result["state"] == "completed", result
    assert listed and set(listed.values()) == {1}
    with service._database() as database:
        total = database.execute(
            "SELECT count(*) FROM run_tasks WHERE run_id = ?", [run_id]
        ).fetchone()[0]
    assert total == len({task_id for task_id, _ in listed})


def test_run_completes_with_a_not_a_paper_revision_excluded(
    tmp_path: Path, fixture_runner: Any
) -> None:
    fixture = next(
        item for item in fixture_runner._load_fixtures() if item.stem == "01_author_year_trial"
    )
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.txt").write_bytes(fixture.text.encode("utf-8"))
    (service.settings.inbox / "ids.txt").write_bytes(b"1001\n1002\n1003\n")
    run = service.ingest()
    run_id = run["run_id"]
    with service._database() as database:
        bad_revision = database.execute(
            "SELECT revision_id FROM revisions WHERE status = 'processing' AND revision_id IN "
            "(SELECT revision_id FROM tasks) ORDER BY revision_id"
        ).fetchall()
    bad = next(
        revision_id
        for (revision_id,) in bad_revision
        if "1001" in service.store.read_text(revision_id, "normalized.txt")
    )
    result = run
    for _ in range(80):
        outcomes = []
        for entry in result["ready_tasks"]:
            task = service.get_task(entry["task_id"])
            assert "error" not in task, task
            with service._database() as database:
                revision = database.execute(
                    "SELECT revision_id FROM tasks WHERE task_id = ?", [task["task_id"]]
                ).fetchone()[0]
            if revision == bad:
                declined = service.submit_task(
                    task["task_id"], "", task["claim_token"],
                    decline={"code": "not_a_paper", "reason": "a list of numeric IDs"},
                )
                assert declined["declined"] == "not_a_paper"
            else:
                stage = task["stage"]
                runner = fixture_runner
                runner._read_and_renew(service, task)
                if stage == "structure":
                    payload = runner._structure_payload(fixture)
                elif stage == "bibliography":
                    payload = runner._bibliography_index_payload(fixture) if task["phase"] == "index" else ""
                elif stage == "citations":
                    payload = runner._citation_payload(fixture, task)
                elif stage == "citation_contexts":
                    payload = runner._context_payload(fixture, task)
                elif stage == "front_matter":
                    payload = runner._front_matter_payload(fixture)
                else:
                    payload = runner._summary_payload(fixture, task)
                runner._submit(service, task, payload)
            outcomes.append({"task_id": task["task_id"], "outcome": "completed"})
        result = service.ingest_continue(run_id, outcomes, full_review=True)
        if result["state"] == "completed":
            break
    assert result["state"] == "completed", result
    assert result["next"]["terminal"] is True
    (item,) = result["review"]
    assert item["revision_id"] == bad and item["status"] == "not_a_paper"
    assert item["reason"] == "a list of numeric IDs"
    assert {"revision_id": bad, "state": "not_a_paper", "reason": "a list of numeric IDs"} in result["attention"]
    assert result["blockers"] == []

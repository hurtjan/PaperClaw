"""rerun_stage: clone a revision up to a step, supersede the old one."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService, ValidationError

ROOT = Path(__file__).resolve().parents[1]


def _runner():
    spec = importlib.util.spec_from_file_location(
        "synthetic_runner_rerun", ROOT / "scripts" / "run_synthetic_ingestion.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["synthetic_runner_rerun"] = module
    spec.loader.exec_module(module)
    return module


def _drive(service, runner, fixture, stop_when=None) -> list[str]:
    """Work ready tasks with fake workers until none are left; returns worked stages."""
    worked: list[str] = []
    while True:
        ready = service.ready_tasks()
        if not ready:
            return worked
        for item in ready:
            task = service.get_task(item["task_id"])
            payload = {
                "structure": lambda: runner._structure_payload(fixture),
                "bibliography": lambda: runner._bibliography_index_payload(fixture) if task["phase"] == "index" else "",
                "front_matter": lambda: runner._front_matter_payload(fixture),
                "citations": lambda: runner._citation_payload(fixture, task),
                "citation_contexts": lambda: runner._context_payload(fixture, task),
                "summaries": lambda: runner._summary_payload(fixture, task),
            }[task["stage"]]()
            runner._submit(service, task, payload)
            worked.append(item["stage"] if "stage" in item else task["stage"])


@pytest.fixture
def started(tmp_path):
    runner = _runner()
    fixture = next(f for f in runner._load_fixtures() if f.stem == "01_author_year_trial")
    service = IngestService(Settings(tmp_path))
    service.offer_seconds = 0
    (service.settings.inbox / "fixture.pdf").write_bytes(b"synthetic-fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=fixture.text, page_count=1, extractor="synthetic_fixture", extractor_version="1"
    )
    run = service.ingest()
    revision = run["imported"][0]["revision_id"]
    _drive(service, runner, fixture)
    return service, runner, fixture, run["run_id"], revision


def _status(service, revision):
    with service._database() as db:
        return db.execute("SELECT status FROM revisions WHERE revision_id = ?", [revision]).fetchone()[0]


def _tasks(service, revision):
    with service._database() as db:
        return db.execute("SELECT stage, state, task_id FROM tasks WHERE revision_id = ? ORDER BY stage", [revision]).fetchall()


def test_rerun_bibliography_clones_and_supersedes(started):
    service, runner, fixture, run_id, r1 = started
    assert _status(service, r1) == "ready_to_finalize"
    before = _tasks(service, r1)
    r1_files = sorted(p.name for p in (service.settings.artifacts / r1).iterdir())
    result = service.rerun_stage(run_id, r1, "bibliography", note="retry")
    r2 = result["new_revision_id"]
    assert "structure" in result["seeded_stages"] and "bibliography" in result["rerun_stages"]
    assert not any(s in result["rerun_stages"] for s in ("structure", "front_matter"))
    worked = _drive(service, runner, fixture)
    assert "structure" not in worked and "front_matter" not in worked and worked
    assert _status(service, r2) == "ready_to_finalize"
    assert _status(service, r1) == "superseded"
    assert _tasks(service, r1) == before
    assert sorted(p.name for p in (service.settings.artifacts / r1).iterdir()) == r1_files
    with pytest.raises(ValidationError, match=f"superseded by {r2}"):
        service.finalize_revision(r1)
    status = service.ingest_status(run_id, verbose=True)
    assert status["state"] == "completed"
    assert any(item["revision_id"] == r1 and r2 in item["state"] for item in status["superseded"])
    assert service.finalize_revision(r2)["publication_id"]


def test_rerun_one_summary_creates_one_task(started):
    service, runner, fixture, run_id, r1 = started
    stage = next(s for s, _, _ in _tasks(service, r1) if s.startswith("summaries:"))
    result = service.rerun_stage(run_id, r1, stage)
    r2 = result["new_revision_id"]
    assert result["rerun_stages"] == [stage]
    assert len(_drive(service, runner, fixture)) == 1
    assert _status(service, r2) == "ready_to_finalize"
    with pytest.raises(ValidationError):
        service.rerun_stage(run_id, r1, "bibliography")  # superseded


def test_rerun_finalized_is_refused(started):
    service, runner, fixture, run_id, r1 = started
    service.finalize_revision(r1)
    with pytest.raises(ValidationError, match="finalized"):
        service.rerun_stage(run_id, r1, "matching")


def test_rerun_kills_running_worker(started):
    service, runner, fixture, run_id, r1 = started
    # open a task in R1 by re-running summaries (R2 task pending), then claim it in R2 and re-run again
    stage = next(s for s, _, _ in _tasks(service, r1) if s.startswith("summaries:"))
    r2 = service.rerun_stage(run_id, r1, stage)["new_revision_id"]
    task = service.get_task(service.ready_tasks()[0]["task_id"])
    assert task["revision_id"] == r2 if "revision_id" in task else True
    killed: list[tuple[str, str]] = []

    class FakeDispatcher:
        def kill_task(self, task_id, reason):
            killed.append((task_id, reason))
            return True

    service.dispatcher = FakeDispatcher()
    with service._database() as db:
        db.execute("UPDATE tasks SET state = 'running' WHERE task_id = ?", [task["task_id"]])
    r3 = service.rerun_stage(run_id, r2, "front_matter")["new_revision_id"]
    assert killed == [(task["task_id"], "killed_by_session")]
    states = {t[0]: t[1] for t in _tasks(service, r2)}
    assert states[stage] == "excluded" and _status(service, r2) == "superseded"
    assert _status(service, r3) == "processing"


@pytest.mark.parametrize("family", ["structure", "front_matter", "citations", "enrichment", "matching"])
def test_rerun_each_family_reaches_ready(started, family):
    service, runner, fixture, run_id, r1 = started
    result = service.rerun_stage(run_id, r1, family)
    r2 = result["new_revision_id"]
    _drive(service, runner, fixture)
    assert _status(service, r2) == "ready_to_finalize", result
    assert service.finalize_revision(r2)["publication_id"]

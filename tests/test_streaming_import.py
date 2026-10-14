import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService, ValidationError

TEXT = "Title\nAda Author\n2024\nSee Smith (2020).\nReferences\nSmith. 2020. A Book.\n"


def _extracted(_content: bytes) -> ExtractedPdf:
    return ExtractedPdf(text=TEXT, page_count=1, extractor="fixture", extractor_version="1")


def _service(tmp_path: Path, names: list[str]) -> IngestService:
    service = IngestService(Settings(tmp_path), background_imports=True)
    for name in names:
        (service.settings.inbox / name).write_bytes(b"content of " + name.encode())
    return service


def _dead_pid() -> int:
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    return process.pid


def _until(predicate, timeout: float = 10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("condition not reached")


def test_ingest_returns_before_conversion_and_streams_tasks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf", "b.pdf"])
    gates = {b"content of a.pdf": threading.Event(), b"content of b.pdf": threading.Event()}
    started: list[bytes] = []

    def slow(content: bytes) -> ExtractedPdf:
        started.append(content)
        assert gates[content].wait(10)
        return _extracted(content)

    monkeypatch.setattr(service, "_extract_pdf", slow)
    run = service.ingest()
    assert run["scan_complete"] is False
    assert run["imports"]["queued"] + run["imports"]["converting"] == 2
    assert run["ready_tasks"] == []
    assert run["next"]["action"] == "wait_for_import"
    assert run["next"]["next_call"]["arguments"]["wait_seconds"] == 90

    gates[b"content of a.pdf"].set()
    first = service.ingest_continue(run["run_id"], [], wait_seconds=10)
    assert len(first["ready_tasks"]) == 1
    assert first["imports"]["converting"] + first["imports"]["queued"] == 1
    assert first["next"]["action"] == "delegate_ready_tasks"
    assert started

    gates[b"content of b.pdf"].set()
    done = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["scan_complete"] and s
    )
    assert done["imports"]["imported"] == 2
    assert len(done["ready_tasks"]) == 2


def test_wait_seconds_times_out_when_nothing_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf"])
    gate = threading.Event()
    monkeypatch.setattr(
        service, "_extract_pdf", lambda c: (gate.wait(10), _extracted(c))[1]
    )
    run = service.ingest()
    started = time.monotonic()
    snapshot = service.ingest_status(run["run_id"], wait_seconds=1.5)
    assert 1.2 <= time.monotonic() - started < 5
    assert snapshot["ready_tasks"] == []
    gate.set()
    _until(lambda: service.ingest_status(run["run_id"])["scan_complete"])


def test_failing_file_does_not_stop_the_others(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf", "b.pdf", "c.pdf"])

    def extract(content: bytes) -> ExtractedPdf:
        if content.endswith(b"b.pdf"):
            raise ValidationError("source is not a readable PDF")
        return _extracted(content)

    monkeypatch.setattr(service, "_extract_pdf", extract)
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["failed"]
        + s["imports"]["imported"]
        == 3
        and s
    )
    assert final["imports"]["imported"] == 2 and final["imports"]["failed"] == 1
    assert final["scan_complete"] is False
    assert len(final["ready_tasks"]) == 2
    assert final["next"]["action"] == "collect_ready_tasks"  # status only peeks
    [blocker] = [b for b in final["blockers"] if b["code"] == "import_failed"]
    assert blocker["files"][0]["source_name"] == "b.pdf"
    assert "not a readable PDF" in blocker["files"][0]["error"]

    # Fixing the file and resuming retries it.
    monkeypatch.setattr(service, "_extract_pdf", _extracted)
    resumed = service.ingest_resume(run["run_id"])
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["scan_complete"] and s
    )
    assert final["imports"]["imported"] == 3 and final["imports"]["failed"] == 0


def test_database_lock_is_free_during_extraction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf", "b.pdf"])
    in_extractor = threading.Event()
    release = threading.Event()

    def extract(content: bytes) -> ExtractedPdf:
        if content.endswith(b"b.pdf"):
            in_extractor.set()
            assert release.wait(10)
        return _extracted(content)

    monkeypatch.setattr(service, "_extract_pdf", extract)
    run = service.ingest()
    assert in_extractor.wait(10)
    other = IngestService(service.settings)
    ready = _until(lambda: other.ingest_status(run["run_id"])["ready_tasks"])
    task = other.get_task(ready[0]["task_id"])  # needs the lock mid-conversion
    assert task["claim_token"]
    release.set()
    _until(lambda: service.ingest_status(run["run_id"])["scan_complete"])


def test_wait_returns_early_when_a_task_appears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf"])
    gate = threading.Event()
    monkeypatch.setattr(
        service, "_extract_pdf", lambda c: (gate.wait(10), _extracted(c))[1]
    )
    run = service.ingest()
    threading.Timer(0.5, gate.set).start()
    started = time.monotonic()
    snapshot = service.ingest_continue(run["run_id"], [], wait_seconds=30)
    assert time.monotonic() - started < 10
    assert len(snapshot["ready_tasks"]) == 1


def test_converting_rows_are_recovered_after_a_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync = IngestService(Settings(tmp_path))
    (sync.settings.inbox / "a.pdf").write_bytes(b"content of a.pdf")
    monkeypatch.setattr(sync, "_extract_pdf", _extracted)
    run_id = sync._identifier("run")
    with sync._database() as database:
        database.execute("INSERT INTO ingest_runs(run_id) VALUES (?)", [run_id])
    sync._enqueue_imports(run_id)
    assert sync._claim_import(run_id) is not None  # row is now 'converting'; process "dies"
    # The claiming process is gone: its pid no longer exists.
    with sync._database() as database:
        database.execute(
            "UPDATE run_imports SET claimed_by = ? WHERE run_id = ?",
            [f"{_dead_pid()}:0", run_id],
        )
    assert sync.ingest_status(run_id)["imports"]["converting"] == 1

    monkeypatch.setattr(IngestService, "_extract_pdf", lambda self, c: _extracted(c))
    restarted = IngestService(Settings(tmp_path), background_imports=True)
    final = _until(lambda: (s := restarted.ingest_status(run_id))["scan_complete"] and s)
    assert final["imports"]["imported"] == 1
    assert len(final["ready_tasks"]) == 1


def _converting_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner: str | None):
    service = IngestService(Settings(tmp_path), background_imports=True)
    (service.settings.inbox / "a.pdf").write_bytes(b"content of a.pdf")
    monkeypatch.setattr(service, "_extract_pdf", _extracted)
    run_id = service._identifier("run")
    with service._database() as database:
        database.execute("INSERT INTO ingest_runs(run_id) VALUES (?)", [run_id])
    service._enqueue_imports(run_id)
    row = service._claim_import(run_id)
    assert row is not None
    with service._database() as database:
        database.execute(
            "UPDATE run_imports SET claimed_by = ? WHERE run_id = ?", [owner, run_id]
        )
    return service, run_id


def _states(service: IngestService, run_id: str) -> list[str]:
    with service._database() as database:
        return [
            row[0]
            for row in database.execute(
                "SELECT state FROM run_imports WHERE run_id = ?", [run_id]
            ).fetchall()
        ]


def test_live_owner_claim_is_not_reset(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Another live process (this one, as a different instance) owns the claim.
    service, run_id = _converting_run(tmp_path, monkeypatch, f"{os.getpid()}:other")
    service._recover_imports(run_id)
    assert _states(service, run_id) == ["converting"]
    other = IngestService(Settings(tmp_path), background_imports=True)
    assert _states(other, run_id) == ["converting"]  # startup recovery leaves it too
    other.ingest_resume(run_id)
    assert _states(other, run_id) == ["converting"]


def test_dead_owner_and_expired_claims_are_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, run_id = _converting_run(tmp_path, monkeypatch, f"{_dead_pid()}:x")
    service._recover_imports(run_id)
    assert _states(service, run_id) == ["queued"]

    service, run_id = _converting_run(tmp_path / "b", monkeypatch, f"{os.getpid()}:other")
    with service._database() as database:
        database.execute(
            "UPDATE run_imports SET claimed_at = current_timestamp - INTERVAL 2 HOUR"
        )
    service._recover_imports(run_id)
    assert _states(service, run_id) == ["queued"]


def test_skip_path_never_overwrites_an_imported_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, run_id = _converting_run(tmp_path, monkeypatch, f"{os.getpid()}:x")
    with service._database() as database:
        row = database.execute(
            "SELECT import_id, run_id, source_name, sha256 FROM run_imports"
        ).fetchone()
    claimed = (*row, False)
    # The winner imports the file; the loser then runs the same row.
    assert service._process_import(claimed) is None
    assert _states(service, run_id) == ["imported"]
    # A second conversion of the same bytes (reset race) sees the source and skips
    # without turning the imported row into skipped.
    assert service._process_import(claimed) is None
    assert _states(service, run_id) == ["imported"]


def test_converter_retries_when_claiming_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf"])
    monkeypatch.setattr(service, "_extract_pdf", _extracted)
    service._converter_backoff = 0.01
    real = service._claim_import
    calls = {"n": 0}

    def flaky(run_id):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise RuntimeError("database busy")
        return real(run_id)

    monkeypatch.setattr(service, "_claim_import", flaky)
    run = service.ingest()
    final = _until(lambda: (s := service.ingest_status(run["run_id"]))["scan_complete"] and s)
    assert final["imports"]["imported"] == 1
    assert calls["n"] >= 3


def test_status_and_continue_restart_a_dead_converter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path, ["a.pdf"])
    monkeypatch.setattr(service, "_extract_pdf", _extracted)
    run_id = service._identifier("run")
    with service._database() as database:
        database.execute("INSERT INTO ingest_runs(run_id) VALUES (?)", [run_id])
    service._enqueue_imports(run_id)  # queued, but no converter thread exists
    assert service._converter_thread is None
    service.ingest_status(run_id)
    final = _until(lambda: (s := service.ingest_status(run_id))["scan_complete"] and s)
    assert final["imports"]["imported"] == 1

    # A row left converting by this instance's dead converter is requeued too.
    (service.settings.inbox / "b.pdf").write_bytes(b"content of b.pdf")
    service._enqueue_imports(run_id)
    assert service._claim_import(run_id) is not None  # claimed, thread not running
    service.ingest_continue(run_id, [])
    final = _until(
        lambda: (s := service.ingest_status(run_id))["imports"]["imported"] == 2 and s
    )
    assert final["imports"]["converting"] == 0

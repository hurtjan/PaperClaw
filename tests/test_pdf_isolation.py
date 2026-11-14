"""PDF conversion runs in a child process under a hard timeout (service._extract_pdf)."""

import os
import shlex
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from paperclaw_mcp import service as service_module
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService, ValidationError

FAKE_PDF = b"%PDF-1.4\nfake source for the isolation tests\n"
TEXT = "Title\nAda Author\n2024\nSee Smith (2020).\nReferences\nSmith. 2020. A Book.\n"
_TIMEOUT_VARS = (
    "PAPERCLAW_PDF_TIMEOUT_BASE",
    "PAPERCLAW_PDF_TIMEOUT_PER_PAGE",
    "PAPERCLAW_PDF_TIMEOUT_MAX",
    "PAPERCLAW_PDF_CONVERT_CMD",
    "PAPERCLAW_PDF_PAGES_CMD",
)


def _fast_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    # Unreadable PDF page count -> BASE * 5, capped at MAX: a 2 s limit in these tests.
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_BASE", "1")
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_PER_PAGE", "0")
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_MAX", "2")


def _child(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str) -> None:
    """Make the converter child a fake script (argv: IN_PDF OUT_JSON)."""
    script = tmp_path / "fake_child.py"
    script.write_text(textwrap.dedent(body), encoding="utf-8")
    monkeypatch.setenv(
        "PAPERCLAW_PDF_CONVERT_CMD", shlex.join([sys.executable, str(script)])
    )


def _service(tmp_path: Path, files: dict[str, bytes]) -> IngestService:
    service = IngestService(Settings(tmp_path), background_imports=True)
    for name, content in files.items():
        (service.settings.inbox / name).write_bytes(content)
    return service


def _until(predicate, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("condition not reached")


def _import_failure(snapshot: dict) -> str:
    [blocker] = [b for b in snapshot["blockers"] if b["code"] == "import_failed"]
    return blocker["files"][0]["error"]


def test_hung_conversion_is_killed_and_the_queue_moves_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fast_timeouts(monkeypatch)
    pid_file = tmp_path / "child.pid"
    _child(
        monkeypatch,
        tmp_path,
        f"""
        import os, time
        with open({str(pid_file)!r}, "w") as handle:
            handle.write(str(os.getpid()))
        time.sleep(600)
        """,
    )
    # Sorted inbox order: the hung PDF is converted first, then the text file.
    service = _service(tmp_path, {"a.pdf": FAKE_PDF, "b.md": TEXT.encode()})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["failed"]
        + s["imports"]["imported"]
        == 2
        and s
    )
    assert final["imports"]["failed"] == 1 and final["imports"]["imported"] == 1
    assert "timed out" in _import_failure(final)
    [blocker] = [b for b in final["blockers"] if b["code"] == "import_failed"]
    assert blocker["files"][0]["source_name"] == "a.pdf"
    assert len(final["ready_tasks"]) == 1  # the text file still produced a revision

    child_pid = int(pid_file.read_text(encoding="utf-8"))
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)  # the child was killed and reaped


def _gone_or_zombie(pid: int) -> bool:
    # The grandchild is not our child, so it is reaped by init/launchd, not by us.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    stat = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
    ).stdout.strip()
    return not stat or stat.startswith("Z")


def _wait_gone(pid: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _gone_or_zombie(pid):
            return
        time.sleep(0.05)
    raise AssertionError(f"grandchild {pid} is still running")


def test_timed_out_conversion_takes_its_grandchildren_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fast_timeouts(monkeypatch)
    pid_file = tmp_path / "grandchild.pid"
    _child(
        monkeypatch,
        tmp_path,
        f"""
        import subprocess, sys, time
        grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
        with open({str(pid_file)!r}, "w", encoding="utf-8") as handle:
            handle.write(str(grandchild.pid))
        time.sleep(600)
        """,
    )
    service = _service(tmp_path, {"a.pdf": FAKE_PDF})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["failed"] == 1 and s
    )
    assert "timed out" in _import_failure(final)

    _wait_gone(int(pid_file.read_text(encoding="utf-8")))


def test_grandchild_outliving_a_successful_conversion_is_killed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fast_timeouts(monkeypatch)
    pid_file = tmp_path / "grandchild.pid"
    _child(
        monkeypatch,
        tmp_path,
        f"""
        import json, subprocess, sys
        grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
        with open({str(pid_file)!r}, "w", encoding="utf-8") as handle:
            handle.write(str(grandchild.pid))
        with open(sys.argv[2], "w", encoding="utf-8") as handle:
            json.dump({{"text": {TEXT!r}, "page_count": 1, "status": "SUCCESS"}}, handle)
        """,
    )
    service = _service(tmp_path, {"a.pdf": FAKE_PDF})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["imported"] == 1 and s
    )
    assert final["imports"]["failed"] == 0

    _wait_gone(int(pid_file.read_text(encoding="utf-8")))


def test_partial_success_is_a_failed_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fast_timeouts(monkeypatch)
    _child(
        monkeypatch,
        tmp_path,
        """
        import json, sys
        with open(sys.argv[2], "w", encoding="utf-8") as handle:
            json.dump({"text": "partial text", "page_count": 1,
                       "status": "PARTIAL_SUCCESS"}, handle)
        """,
    )
    service = _service(tmp_path, {"a.pdf": FAKE_PDF})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["failed"] == 1 and s
    )
    assert final["imports"]["imported"] == 0
    assert "incomplete (status PARTIAL_SUCCESS)" in _import_failure(final)


def test_successful_child_output_is_imported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fast_timeouts(monkeypatch)
    _child(
        monkeypatch,
        tmp_path,
        f"""
        import json, sys
        print("chatter on stdout must not reach the server")
        with open(sys.argv[2], "w", encoding="utf-8") as handle:
            json.dump({{"text": {TEXT!r}, "page_count": 1, "status": "SUCCESS"}}, handle)
        """,
    )
    service = _service(tmp_path, {"a.pdf": FAKE_PDF})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["imported"] == 1 and s
    )
    assert final["imports"]["failed"] == 0
    assert len(final["ready_tasks"]) == 1


def test_sleeping_page_count_falls_back_to_the_unknown_page_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The page-count child hangs and is killed: pages is None, so the limit is
    # BASE * 5 = 5 s. The convert child takes 2 s, which only the fallback allows
    # (with a known page count the limit would be BASE = 1 s).
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_BASE", "1")
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_PER_PAGE", "0")
    monkeypatch.setenv("PAPERCLAW_PDF_TIMEOUT_MAX", "1000")
    monkeypatch.setattr(service_module, "_PDF_PAGES_TIMEOUT", 1.0)
    pages_script = tmp_path / "fake_pages.py"
    pages_script.write_text("import time\ntime.sleep(600)\n", encoding="utf-8")
    monkeypatch.setenv(
        "PAPERCLAW_PDF_PAGES_CMD", shlex.join([sys.executable, str(pages_script)])
    )
    _child(
        monkeypatch,
        tmp_path,
        f"""
        import json, sys, time
        time.sleep(2)
        with open(sys.argv[2], "w", encoding="utf-8") as handle:
            json.dump({{"text": {TEXT!r}, "page_count": 1, "status": "SUCCESS"}}, handle)
        """,
    )
    service = _service(tmp_path, {"a.pdf": FAKE_PDF})
    run = service.ingest()
    final = _until(
        lambda: (s := service.ingest_status(run["run_id"]))["imports"]["imported"] == 1 and s
    )
    assert final["imports"]["failed"] == 0


def _pdf_fixtures() -> list[Path]:
    return sorted(Path(__file__).parent.rglob("*.pdf"))


def test_real_child_converts_a_checked_in_pdf(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fixtures = _pdf_fixtures()
    if not fixtures:
        pytest.skip("no .pdf fixture under tests/; the real-child check needs one")
    for name in _TIMEOUT_VARS:
        monkeypatch.delenv(name, raising=False)  # default limits: real docling is slow
    service = IngestService(Settings(tmp_path))
    extracted = service._extract_pdf(fixtures[0].read_bytes())
    assert extracted.text.strip()
    assert extracted.page_count >= 1


def test_real_child_rejects_a_damaged_pdf(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # No fixture needed: damaged bytes through the real child, with default limits.
    for name in _TIMEOUT_VARS:
        monkeypatch.delenv(name, raising=False)
    service = IngestService(Settings(tmp_path))
    with pytest.raises(ValidationError) as caught:
        service._extract_pdf(b"%PDF-1.4\ntruncated garbage without any objects")
    message = str(caught.value)
    assert "source is not a readable PDF" in message or "incomplete (status" in message

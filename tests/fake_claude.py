"""Fake `claude -p` worker for the server-dispatch test.

Reads the task id from the instruction, works the task through the service the
way a real worker would (get_task, read, submit) and prints stream-json-like
lines as a heartbeat. FAKE_HANG_FLAG: the first worker to delete that file hangs
silently after acquiring its task (watchdog target). FAKE_DECLINE_FRONT=1
declines front_matter tasks (a skipped stage)."""
from __future__ import annotations

import importlib.util
import os
import re
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
quiet = threading.Event()


def _heartbeat() -> None:
    while not quiet.is_set():
        print('{"type":"system","subtype":"heartbeat"}', flush=True)
        time.sleep(0.3)


def main() -> None:
    threading.Thread(target=_heartbeat, daemon=True).start()
    args = sys.argv[1:]
    instruction = args[args.index("-p") + 1]
    task_id = re.search(r"task ID (\S+) with", instruction).group(1)
    spec = importlib.util.spec_from_file_location(
        "synthetic_runner", ROOT / "scripts" / "run_synthetic_ingestion.py"
    )
    runner = importlib.util.module_from_spec(spec)
    sys.modules["synthetic_runner"] = runner
    spec.loader.exec_module(runner)
    from paperclaw_mcp.config import Settings
    from paperclaw_mcp.service import IngestService

    service = IngestService(Settings(Path(os.environ["PAPERCLAW_PROJECT_ROOT"])))
    fixture = next(f for f in runner._load_fixtures() if f.stem == os.environ["FAKE_FIXTURE"])
    task = service.get_task(task_id)
    if "error" in task:
        raise SystemExit(f"get_task failed: {task}")
    flag = os.environ.get("FAKE_HANG_FLAG")
    if flag:
        try:
            os.remove(flag)
        except OSError:
            pass
        else:
            quiet.set()
            time.sleep(600)
    if os.environ.get("FAKE_BAD_SUBMIT") == "1":
        # rejected submission keeps the claim; then hang silently (watchdog target)
        service.submit_task(task_id, "<<invalid>>", task["claim_token"])
        quiet.set()
        time.sleep(600)
    stage = task["stage"]
    if stage == "front_matter" and os.environ.get("FAKE_DECLINE_FRONT") == "1":
        service.submit_task(task_id, "", task["claim_token"], decline={"code": "cannot_complete", "reason": "fake"})
        return
    runner._read_and_renew(service, task)
    payload = {
        "structure": lambda: runner._structure_payload(fixture),
        "bibliography": lambda: runner._bibliography_index_payload(fixture) if task["phase"] == "index" else "",
        "front_matter": lambda: runner._front_matter_payload(fixture),
        "citations": lambda: runner._citation_payload(fixture, task),
        "citation_contexts": lambda: runner._context_payload(fixture, task),
        "summaries": lambda: runner._summary_payload(fixture, task),
    }[stage]()
    runner._submit(service, task, payload)


if __name__ == "__main__":
    main()

"""Live test (run with `-m live`): real headless `claude -p` workers on the
real-paper fixture. Skipped by default. Needs the `claude` CLI, network and the
`paperclaw-task` console script of this checkout."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService

pytestmark = pytest.mark.live
HERE = Path(__file__).parent
FIXTURE = HERE / "fixtures" / "real_papers" / "glitter-or-gold-epjds.md"
WORKER_PROMPT = HERE / "fixtures" / "worker-mini-prompt.txt"
CONTEXT_LIMIT = 100_000


def _peak_context(stream: str) -> int:
    peak = 0
    for line in stream.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        usage = (event.get("message") or {}).get("usage")
        if event.get("type") == "assistant" and usage:
            peak = max(
                peak,
                usage.get("input_tokens", 0)
                + usage.get("cache_read_input_tokens", 0)
                + usage.get("cache_creation_input_tokens", 0),
            )
    return peak


def _cost(stream: str) -> float:
    for line in reversed(stream.splitlines()):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("type") == "result":
            return float(event.get("total_cost_usd") or 0)
    return 0.0


def _turns(stream: str) -> int:
    return sum(1 for line in stream.splitlines() if '"type":"assistant"' in line.replace(" ", ""))


READY = ("ready_to_finalize", "ready_to_finalize_with_warnings")
PARALLEL = 3
DEADLINE_SECONDS = 25 * 60


def test_headless_workers_stay_under_the_context_budget(tmp_path: Path) -> None:
    if shutil.which("claude") is None:
        pytest.skip("claude CLI not installed")
    root = tmp_path / "root"
    service = IngestService(Settings(root))
    service.offer_seconds = 0
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    text = FIXTURE.read_text(encoding="utf-8")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=text, page_count=1, extractor="fixture", extractor_version="1"
    )
    run = service.ingest()
    task_server = Path(sys.executable).with_name("paperclaw-task")
    config = tmp_path / "task-mcp.json"
    config.write_text(
        json.dumps(
            {
                "mcpServers": {
                    "paperclaw-task": {
                        "type": "stdio",
                        "command": str(task_server),
                        "args": [],
                        "env": {
                            "PAPERCLAW_PROJECT_ROOT": str(root),
                            "PAPERCLAW_CORPUS_DATABASE": str(root / "data" / "corpus.duckdb"),
                            "PAPERCLAW_OFFER_SECONDS": "0",
                        },
                    }
                }
            }
        )
    )
    workers = tmp_path / "workers"
    workers.mkdir()
    stages: dict[str, str] = {}
    rows: dict[str, dict] = {}
    running: dict[str, tuple[subprocess.Popen, object]] = {}
    pending_outcomes: list[dict] = []
    run_id = run["run_id"]
    deadline = time.monotonic() + DEADLINE_SECONDS

    def revision_statuses() -> list[str]:
        with service._database() as database:
            return [
                r[0]
                for r in database.execute(
                    "SELECT status FROM revisions"
                ).fetchall()
            ]

    def launch(item: dict) -> None:
        task_id = item["task_id"]
        stages[task_id] = item["stage"]
        out = (workers / f"{task_id}.jsonl").open("w", encoding="utf-8")
        proc = subprocess.Popen(
            [
                "claude", "-p", item["worker_instruction"],
                "--model", "haiku", "--max-turns", "30",
                "--mcp-config", str(config), "--strict-mcp-config",
                "--allowedTools", "mcp__paperclaw-task__*",
                "--permission-mode", "dontAsk",
                "--output-format", "stream-json", "--verbose",
                "--no-session-persistence", "--setting-sources", "project",
                "--system-prompt", WORKER_PROMPT.read_text(encoding="utf-8"),
            ],
            stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            env={**os.environ},
        )
        running[task_id] = (proc, out)

    try:
        while time.monotonic() < deadline:
            # Collect finished workers and report them like a coordinator.
            for task_id, (proc, out) in list(running.items()):
                if proc.poll() is None:
                    continue
                out.close()
                del running[task_id]
                stream = (workers / f"{task_id}.jsonl").read_text(encoding="utf-8")
                rows[task_id] = {
                    "stage": stages[task_id],
                    "turns": _turns(stream),
                    "peak": _peak_context(stream),
                    "cost": _cost(stream),
                    "outcome": "completed" if proc.returncode == 0 else "failed",
                }
                pending_outcomes.append(
                    {"task_id": task_id, "outcome": rows[task_id]["outcome"]}
                )
            snapshot = service.ingest_continue(run_id, pending_outcomes)
            pending_outcomes = []
            if snapshot.get("state") == "completed" or (
                not running
                and revision_statuses()
                and all(s in READY for s in revision_statuses())
            ):
                break
            slots = PARALLEL - len(running)
            for item in service.ready_tasks():
                if slots <= 0:
                    break
                if item["task_id"] in running:
                    continue
                launch(item)
                slots -= 1
            time.sleep(3)
    finally:
        for proc, out in running.values():
            proc.kill()
            out.close()

    print(f"{'task':<10}{'stage':<18}{'turns':>6}{'peak ctx':>10}{'cost $':>9}  outcome")
    for task_id, row in rows.items():
        print(
            f"{task_id:<10}{row['stage']:<18}{row['turns']:>6}{row['peak']:>10}"
            f"{row['cost']:>9.3f}  {row['outcome']}"
        )
    print(f"total cost ${sum(r['cost'] for r in rows.values()):.3f}")
    statuses = revision_statuses()
    assert statuses and all(s in READY for s in statuses), statuses
    assert rows and max(r["peak"] for r in rows.values()) < CONTEXT_LIMIT, rows

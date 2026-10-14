#!/usr/bin/env python3
"""Run a fresh, isolated PaperClaw coordinator MCP process for local debugging."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


REPOSITORY = Path(__file__).resolve().parents[1]
PERSISTENT_ROOTS = REPOSITORY / ".paperclaw" / "live_ingestion_e2e"
FIXTURE_SOURCE = REPOSITORY / "fixtures" / "live_ingestion_e2e" / "source.md"
INBOX_NAME = "lantern-network-synthetic.md"
EXPECTED_TOOLS = {
    "ingest",
    "ingest_status",
    "ingest_resume",
    "ingest_continue",
    "record_run_event",
    "inbox_scan",
    "task_list_ready",
    "finalize_revision",
    "corpus_publication",
    "corpus_citations",
    "corpus_summaries",
    "corpus_analysis",
    "corpus_search",
}


def validate_root(root_arg: Path) -> tuple[Path, Path]:
    root = root_arg.expanduser().resolve(strict=True)
    repo = REPOSITORY.resolve()
    inbox = root / "inbox"
    source = inbox / INBOX_NAME
    corpus = root / "data" / "corpus.duckdb"
    allowed_temp_roots = {
        Path(tempfile.gettempdir()).resolve(),
        Path("/tmp").resolve(),
    }
    persistent_roots = PERSISTENT_ROOTS.resolve()
    resolved_corpus = corpus.resolve()

    in_allowed_temp = any(temp_root in root.parents for temp_root in allowed_temp_roots)
    in_persistent_roots = root.parent == persistent_roots
    if not in_allowed_temp and not in_persistent_roots:
        raise ValueError(
            "project root must be under system temporary storage or the "
            "dedicated persistent synthetic-root directory"
        )
    if root == repo:
        raise ValueError("refusing the repository root")
    if not root.name.startswith("paperclaw-live-ingestion-e2e-"):
        raise ValueError("project root must come from prepare_live_ingestion_e2e.py")
    if not inbox.is_dir() or not (root / "data").is_dir():
        raise ValueError("root is not a prepared live-ingestion project")
    inbox_entries = sorted(path.name for path in inbox.iterdir())
    if inbox_entries != [INBOX_NAME] or not source.is_file():
        raise ValueError(f"inbox must contain exactly {INBOX_NAME}")
    if source.read_bytes() != FIXTURE_SOURCE.read_bytes():
        raise ValueError("inbox Markdown does not match the canonical synthetic fixture")
    if resolved_corpus == (repo / "data" / "corpus.duckdb").resolve():
        raise ValueError("refusing the repository's default corpus database")
    if root not in resolved_corpus.parents:
        raise ValueError("corpus database must remain inside the prepared project root")
    return root, corpus


def unpack_result(result: Any) -> Any:
    values = []
    for item in getattr(result, "content", []):
        value = getattr(item, "text", None)
        if value is not None:
            try:
                values.append(json.loads(value))
            except json.JSONDecodeError:
                values.append(value)
    return values[0] if len(values) == 1 else values


async def run(args: argparse.Namespace) -> dict[str, Any]:
    root, corpus = validate_root(args.root)
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv is required to start the editable coordinator project")
    env = os.environ.copy()
    env["PAPERCLAW_PROJECT_ROOT"] = str(root)
    env["PAPERCLAW_CORPUS_DATABASE"] = str(corpus)

    params = StdioServerParameters(
        command=uv,
        args=["run", "--project", str(REPOSITORY), "paperclaw-coordinator"],
        cwd=str(REPOSITORY),
        env=env,
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tool_list = await session.list_tools()
            names = sorted(tool.name for tool in tool_list.tools)
            missing = sorted(EXPECTED_TOOLS - set(names))
            if missing:
                raise RuntimeError(f"coordinator tool list is incomplete: {missing}")

            output: dict[str, Any] = {
                "project_root": str(root),
                "corpus_database": str(corpus),
                "server_process": "fresh stdio paperclaw-coordinator",
                "loaded_tools": names,
            }
            if not args.ingest:
                status_result = await session.call_tool("ingest_status", {})
                output["status"] = unpack_result(status_result)
                return output

            ingest_result = await session.call_tool("ingest", {"debug": True})
            snapshot = unpack_result(ingest_result)
            if not isinstance(snapshot, dict) or not snapshot.get("run_id"):
                raise RuntimeError(f"unexpected ingest response: {snapshot!r}")
            run_id = snapshot["run_id"]
            output["run_id"] = run_id
            output["initial_state"] = snapshot.get("state")
            ready = snapshot.get("ready_tasks", [])
            output["ready_tasks"] = [
                {
                    "task_id": task.get("task_id"),
                    "worker_agent": task.get("worker_agent"),
                    "worker_instruction": task.get("worker_instruction"),
                }
                for task in ready
            ]
            if ready:
                event_result = await session.call_tool(
                    "record_run_event",
                    {
                        "run_id": run_id,
                        "event": "worker_isolation_unavailable",
                        "payload": {
                            "capability": "per_worker_task_tool_allowlist",
                            "available": False,
                            "reason": "debug sidecar does not dispatch workers or enforce per-worker tool grants",
                        },
                    },
                )
                event = unpack_result(event_result)
                if (
                    not isinstance(event, dict)
                    or event.get("run_id") != run_id
                    or event.get("recorded") is not True
                    or event.get("debug_enabled") is not True
                ):
                    raise RuntimeError("coordinator did not record the worker isolation blocker")
                output["host_capability_event"] = event
                outcomes = [
                    {"task_id": task["task_id"], "outcome": "capability_unavailable"}
                    for task in ready
                ]
                continued = await session.call_tool(
                    "ingest_continue",
                    {"run_id": run_id, "worker_outcomes": outcomes},
                )
                blocked = unpack_result(continued)
                output["capability_unavailable_outcomes"] = outcomes
                output["after_continue"] = blocked
                if not isinstance(blocked, dict) or blocked.get("state") != "blocked":
                    raise RuntimeError(
                        "expected ingest_continue to persist a blocked capability outcome"
                    )
                blocker_codes = {
                    item.get("code") for item in blocked.get("blockers", [])
                    if isinstance(item, dict)
                }
                if "worker_capability_unavailable" not in blocker_codes:
                    raise RuntimeError(
                        "server did not report worker_capability_unavailable as a blocker"
                    )
                output["stopped_at"] = "concrete worker capability blocker"
            else:
                if snapshot.get("state") != "blocked" or not snapshot.get("blockers"):
                    raise RuntimeError(
                        "synthetic ingest returned no ready tasks and no concrete blocker"
                    )
                output["stopped_at"] = "no ready tasks returned; no worker dispatch attempted"
            return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        required=True,
        help="fresh root emitted by scripts/prepare_live_ingestion_e2e.py",
    )
    parser.add_argument(
        "--ingest",
        action="store_true",
        help="run one synthetic debug ingest and persist capability_unavailable outcomes",
    )
    args = parser.parse_args()
    try:
        result = asyncio.run(run(args))
    except Exception as exc:
        print(f"sidecar error: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    print(json.dumps(result, indent=2, sort_keys=True, default=str))


if __name__ == "__main__":
    main()

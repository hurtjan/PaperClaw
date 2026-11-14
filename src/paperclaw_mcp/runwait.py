"""Zero-token background waiter for autopilot runs.

Reads only <root>/data/runs/<run>/events.jsonl and status.json (the "File
formats" section of .memory/autopilot_design.md). Stdlib only, no relative
imports, no database: it works when run as a module or by file path.

Cost note: `python -m paperclaw_mcp.runwait` executes the package
`__init__.py`, which imports the service (duckdb, docling). That is a one-time
startup cost of a few seconds for this long-lived background process; this
module itself never opens a database.

Usage:
    python -m paperclaw_mcp.runwait --root ROOT --run RUN [--since N]
        [--timeout 3600] [--stale-seconds 300] [--coalesce-seconds 30]
        [--poll-seconds 2]

Exit code is 0 in every case; argument errors exit 2.
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BLOCK_BUDGET = 1500
REPORT_BUDGET = 2500
SUMMARY_LIMIT = 300

DEFAULT_ROOT_ENV = "PAPERCLAW_PROJECT_ROOT"
DEFAULT_TIMEOUT = 3600.0
DEFAULT_STALE = 300.0
DEFAULT_COALESCE = 30.0
DEFAULT_POLL = 2.0


def _run_id(value: str) -> str:
    if value in (".", "..") or not value or not all(c.isalnum() or c in "_.-" for c in value):
        raise argparse.ArgumentTypeError(f"invalid run id: {value!r}")
    return value


def _positive(value: str) -> float:
    number = float(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return number


def _non_negative(value: str) -> float:
    number = float(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return number


def _non_negative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m paperclaw_mcp.runwait",
        description="Wait for autopilot run events (zero tokens, no database).",
    )
    parser.add_argument("--root", default=os.environ.get(DEFAULT_ROOT_ENV, "."))
    parser.add_argument("--run", required=True, type=_run_id)
    parser.add_argument("--since", type=_non_negative_int, default=0)
    parser.add_argument("--timeout", type=_positive, default=DEFAULT_TIMEOUT)
    parser.add_argument("--stale-seconds", type=_positive, default=DEFAULT_STALE)
    parser.add_argument("--coalesce-seconds", type=_non_negative, default=DEFAULT_COALESCE)
    parser.add_argument("--poll-seconds", type=_positive, default=DEFAULT_POLL)
    return parser


def _read_events(path: Path) -> list[dict[str, Any]]:
    """Every parsable event, sorted by seq. Partial or bad lines are skipped and retried next poll."""
    try:
        raw = path.read_bytes()
    except OSError:
        return []
    events: list[dict[str, Any]] = []
    for line in raw.split(b"\n"):
        if not line.strip():
            continue
        try:
            obj = json.loads(line.decode("utf-8"))
        except ValueError:
            continue
        if isinstance(obj, dict) and isinstance(obj.get("seq"), int):
            events.append(obj)
    events.sort(key=lambda event: event["seq"])
    return events


def _read_status(path: Path) -> dict[str, Any] | None:
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return obj if isinstance(obj, dict) else None


def _epoch(text: Any) -> float | None:
    if not isinstance(text, str):
        return None
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


def _size(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    if isinstance(value, (list, dict)):
        return len(value)
    return 0


def _revision_counts(status: dict[str, Any]) -> dict[str, int] | None:
    """counts is {"revisions": {state: n}, "tasks": {...}}; None when the shape differs."""
    counts = status.get("counts")
    revisions = counts.get("revisions") if isinstance(counts, dict) else None
    if not isinstance(revisions, dict):
        return None
    return {k: v for k, v in revisions.items() if isinstance(v, int) and not isinstance(v, bool)}


def _wake_seq(status: dict[str, Any] | None) -> int:
    """Highest event seq whose coalesced wake fired; 0 when none or unreadable."""
    value = status.get("wake_seq") if status is not None else None
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _clip(text: Any, limit: int = SUMMARY_LIMIT) -> str:
    flat = " ".join(str(text or "-").split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _summary(status: dict[str, Any]) -> str:
    """state · finalized/total · held · running · cost · last progress (one line)."""
    revisions = _revision_counts(status)
    if revisions is None:
        finalized = "counts n/a"
    else:
        finalized = f"{revisions.get('finalized', 0)}/{sum(revisions.values())} finalized"
    parts = [
        str(status.get("state", "?")),
        finalized,
        f"{_size(status.get('held'))} held",
        f"{_size(status.get('running'))} running",
    ]
    cost = status.get("cost_usd")
    if isinstance(cost, (int, float)) and not isinstance(cost, bool):
        parts.append(f"${cost:.2f} so far")
    parts.append(f"last progress {status.get('last_progress_at') or '-'}")
    return " · ".join(parts)


def _is_run_level(event: dict[str, Any]) -> bool:
    return event.get("scope") == "run" or event.get("kind") in ("pause", "done")


def _wake_now(event: dict[str, Any]) -> bool:
    return event.get("wake") == "now"


def _render_event(event: dict[str, Any], run_id: str, status: dict[str, Any] | None) -> str:
    kind = str(event.get("kind") or "event").upper()
    scope = str(event.get("scope") or "run")
    revision = event.get("revision_id")
    subject = revision if scope != "run" and revision else run_id
    head = f"{kind} {scope} {subject}"
    if scope != "run" and event.get("publication_id"):
        head += f" ({event['publication_id']})"
    if event.get("stage"):
        head += f" · stage {event['stage']}"
    if event.get("task_id"):
        head += f" · task {event['task_id']}"

    run_line = "run: status unavailable" if status is None else "run: " + _summary(status)

    looks: list[str] = []
    if kind == "DONE":
        looks.append(f"data/runs/{run_id}/report.md")
    if event.get("task_id"):
        looks.append(f"data/debug/{run_id}/{event['task_id']}.jsonl")
    if revision:
        looks.append(f"review_detail({revision})")
    if not looks:
        looks.append(f"run_status({run_id})")

    actions = event.get("options") if isinstance(event.get("options"), list) else []
    options = " | ".join(str(a) for a in actions) or "-"
    if event.get("escalation_id"):
        options += f" · run_resolve({event['escalation_id']}, <action>)"

    return "\n".join([
        head,
        f"what: {_clip(event.get('summary'))}",
        run_line,
        "look: " + " · ".join(looks),
        f"options: {options}",
    ])


def _render_stale(run_id: str, reason: str) -> str:
    return "\n".join([
        f"STALE run {run_id} · {reason}",
        "what: the dispatcher stopped ticking; run state is in the DB and is restored on the next call",
        f"look: data/runs/{run_id}/status.json",
        "fallback: check run_status / ingest_status; fallback ingest_continue or host dispatch",
    ])


def _next_command(args: argparse.Namespace, root: Path, cursor: int) -> str:
    parts = [sys.executable, "-m", "paperclaw_mcp.runwait", "--root", str(root), "--run", args.run, "--since", str(cursor)]
    for flag, value, default in (
        ("--timeout", args.timeout, DEFAULT_TIMEOUT),
        ("--stale-seconds", args.stale_seconds, DEFAULT_STALE),
        ("--coalesce-seconds", args.coalesce_seconds, DEFAULT_COALESCE),
        ("--poll-seconds", args.poll_seconds, DEFAULT_POLL),
    ):
        if value != default:
            parts += [flag, f"{value:g}"]
    return " ".join(shlex.quote(part) for part in parts)


def _stale_reason(
    status: dict[str, Any] | None,
    unreadable_since: float | None,
    now: float,
    started: float,
    stale_seconds: float,
) -> tuple[str | None, float | None]:
    """Return (reason or None, updated unreadable_since). The grace period counts from start."""
    tick = _epoch(status.get("tick_at")) if status is not None else None
    if tick is None:
        if unreadable_since is None:
            unreadable_since = now
        down = now - unreadable_since
        if down > stale_seconds and now - started > stale_seconds:
            return f"status.json missing or unreadable for {int(down)}s", unreadable_since
        return None, unreadable_since
    age = now - tick
    if age > stale_seconds and now - started > stale_seconds:
        return f"status tick_at {int(age)}s old (limit {int(stale_seconds)}s)", None
    return None, None


def _wait(args: argparse.Namespace, events_path: Path, status_path: Path) -> tuple[str, list[dict[str, Any]], dict[str, Any] | None, str | None]:
    """Poll until an exit condition. Returns (exit reason, fresh events, status, stale reason)."""
    started = time.time()
    unreadable_since: float | None = None
    coalesce_deadline: float | None = None
    cursor = args.since
    while True:
        now = time.time()
        fresh = [event for event in _read_events(events_path) if event["seq"] > cursor]
        status = _read_status(status_path)
        stale, unreadable_since = _stale_reason(status, unreadable_since, now, started, args.stale_seconds)

        if any(_wake_now(e) and _is_run_level(e) for e in fresh):
            return "event", fresh, status, None
        if any(_wake_now(e) and not _is_run_level(e) for e in fresh) and coalesce_deadline is None:
            coalesce_deadline = now + args.coalesce_seconds
        if _wake_seq(status) > cursor:
            return "pending", fresh, status, None
        if any(e.get("kind") == "done" for e in fresh):
            return "done", fresh, status, None
        if status is not None and status.get("state") == "done":
            # done was already reported (cursor is past it): nothing to wait for, report once
            return ("event" if fresh else "already_done"), fresh, status, None
        if stale is not None:
            return "stale", fresh, status, stale
        if coalesce_deadline is not None and now >= coalesce_deadline:
            return "event", fresh, status, None
        if now - started >= args.timeout:
            return "timeout", fresh, status, None
        time.sleep(args.poll_seconds)


def main(argv: list[str] | None = None) -> int:
    """Wait for new events of a run (until an event, completion, staleness or timeout) and print them
    within a size budget, with the status line, the final report if done, and the cursor and command for the next wait. Returns 0."""
    args = _parser().parse_args(argv)
    root = Path(args.root).resolve()
    run_dir = root / "data" / "runs" / args.run
    reason, fresh, status, stale = _wait(args, run_dir / "events.jsonl", run_dir / "status.json")

    if reason == "already_done":
        sys.stdout.write(f"run already done, nothing new\nstatus: {_summary(status or {})}\ncursor: {args.since}\n")
        sys.stdout.flush()
        return 0

    lines: list[str] = []
    used = 0
    cursor = args.since
    omitted = 0
    report: str | None = None
    for index, event in enumerate(fresh):
        block = _render_event(event, args.run, status)
        if lines and used + len(block) > BLOCK_BUDGET:
            omitted = len(fresh) - index
            break
        lines.append(block)
        used += len(block) + 1
        cursor = event["seq"]
        if event.get("kind") == "done" and isinstance(event.get("report"), str):
            report = event["report"][:REPORT_BUDGET]

    if report is not None:
        lines.append("report:\n" + report)
    if stale is not None:
        lines.append(_render_stale(args.run, stale))
    if status is None:
        if reason in ("timeout", "stale") or not fresh:
            lines.append(f"status: unavailable ({run_dir / 'status.json'})")
    elif reason in ("timeout", "stale", "done") or not fresh:
        lines.append("status: " + _summary(status))
    if omitted:
        lines.append(f"… +{omitted} more events after seq {cursor}; the next waiter reports them")
    lines.append(f"cursor: {cursor}")
    lines.append(f"next: {_next_command(args, root, cursor)}")
    sys.stdout.write("\n".join(lines) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())

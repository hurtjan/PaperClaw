"""Append-only JSON-lines debug trace.

`append_trace` writes one record per line (at, event, run_id, request_id, payload) under an
exclusive `flock`, so several processes can share one trace file.  Any dict key containing
"token" (case-insensitive) is replaced by "[redacted]" before writing, so lease credentials
never reach the trace.  Choosing which file to write and when is the caller's job (see
`Settings.debug_trace` and `Settings.run_debug_trace`).
"""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
from typing import Any


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: "[redacted]" if "token" in str(key).lower() else _redact(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_redact(item) for item in value]
    return value


def append_trace(
    path: Path, event: str, payload: Any, *, run_id: str | None = None,
    request_id: str | None = None,
) -> None:
    """Append one complete, process-serialized event without lease credentials."""
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "at": datetime.now(timezone.utc).isoformat(),
        "event": event,
        "run_id": run_id,
        "request_id": request_id,
        "payload": _redact(payload),
    }
    with path.open("a", encoding="utf-8") as trace:
        fcntl.flock(trace.fileno(), fcntl.LOCK_EX)
        try:
            trace.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
            trace.flush()
        finally:
            fcntl.flock(trace.fileno(), fcntl.LOCK_UN)

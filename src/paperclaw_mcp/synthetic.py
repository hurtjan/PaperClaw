"""Proof that a project root holds only the canonical synthetic live-ingestion fixture.

The server accepts a per-run ``isolation_waiver`` only when two independent
facts hold, both bound to the fixture's content rather than to a caller-written
label:

* the root carries the marker ``scripts/prepare_live_ingestion_e2e.py`` writes,
  and that marker names ``SYNTHETIC_FIXTURE_SHA256``; and
* the inbox is non-empty and every entry in it, hidden files and
  subdirectories included, is a regular file whose bytes hash to
  ``SYNTHETIC_FIXTURE_SHA256``.

The marker is a plain file anyone can write, so it authorizes nothing on its
own: an inbox with a real paper (or anything else) never qualifies.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

SYNTHETIC_ROOT_MARKER = ".paperclaw-synthetic-root.json"
SYNTHETIC_ROOT_KIND = "paperclaw_live_ingestion_e2e"
# sha256 of fixtures/live_ingestion_e2e/source.md; tests guard against drift.
SYNTHETIC_FIXTURE_SHA256 = (
    "857d995c401ab7c09dce148d35b1172a14192275e640bd200c02b0dd1f90bd01"
)
# The fixture is a few kilobytes; anything larger cannot hash to it, so it is
# rejected without being read.
_MAX_FIXTURE_BYTES = 1 << 20


def load_synthetic_root_marker(root: Path) -> dict[str, Any] | None:
    """Return the parsed marker for ``root``, or None if it is absent or invalid.

    Valid means the marker is a JSON object of the synthetic kind whose
    ``fixture_sha256`` equals ``SYNTHETIC_FIXTURE_SHA256``.
    """
    try:
        marker = json.loads(
            (Path(root) / SYNTHETIC_ROOT_MARKER).read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return None
    if (
        not isinstance(marker, dict)
        or marker.get("kind") != SYNTHETIC_ROOT_KIND
        or marker.get("fixture_sha256") != SYNTHETIC_FIXTURE_SHA256
    ):
        return None
    return marker


def synthetic_inbox_violation(root: Path) -> str | None:
    """Return why ``root``'s inbox is not exactly the synthetic fixture, else None.

    Every entry counts, hidden files, subdirectories and symlinks included.
    """
    inbox = Path(root) / "inbox"
    try:
        entries = sorted(inbox.iterdir())
    except OSError:
        return "no synthetic fixture in inbox (inbox is missing or unreadable)"
    if not entries:
        return "no synthetic fixture in inbox (inbox is empty)"
    for entry in entries:
        try:
            if entry.is_symlink() or not entry.is_file():
                return f"inbox entry is not a regular file: {entry.name}"
            if entry.stat().st_size > _MAX_FIXTURE_BYTES:
                return f"inbox file is not the synthetic fixture: {entry.name}"
            digest = hashlib.sha256(entry.read_bytes()).hexdigest()
        except OSError:
            return f"inbox entry is unreadable: {entry.name}"
        if digest != SYNTHETIC_FIXTURE_SHA256:
            return f"inbox file is not the synthetic fixture: {entry.name}"
    return None

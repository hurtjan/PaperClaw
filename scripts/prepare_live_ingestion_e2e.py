#!/usr/bin/env python3
"""Stage a synthetic Markdown source in a fresh isolated live-ingest root."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import sys
import uuid
from pathlib import Path

from paperclaw_mcp.synthetic import (
    SYNTHETIC_FIXTURE_SHA256,
    SYNTHETIC_ROOT_KIND,
    SYNTHETIC_ROOT_MARKER,
    synthetic_inbox_violation,
)


REPOSITORY = Path(__file__).resolve().parents[1]
FIXTURE_DIR = REPOSITORY / "fixtures" / "live_ingestion_e2e"
SOURCE = FIXTURE_DIR / "source.md"
MANIFEST = FIXTURE_DIR / "expected_semantics.json"
INBOX_NAME = "lantern-network-synthetic.md"
PAGE_BREAK_CONTROL = "<!-- PAGE BREAK -->"
PERSISTENT_ROOTS = REPOSITORY / ".paperclaw" / "live_ingestion_e2e"


def prepare(project_root: Path | None = None) -> Path:
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    source_text = SOURCE.read_text(encoding="utf-8")
    if PAGE_BREAK_CONTROL in source_text:
        raise RuntimeError("live Markdown source must not contain PDF page-break controls")
    if manifest.get("staged_inbox_file") != INBOX_NAME:
        raise RuntimeError("semantic manifest staged inbox filename does not match setup")
    for occurrence in manifest["citations"]:
        anchor = occurrence["source_anchor"]
        if occurrence["text"] not in anchor or anchor not in source_text:
            raise RuntimeError(f"citation anchor is absent or inconsistent: {occurrence}")
    for heading in manifest["document"]["heading_hierarchy"]:
        if heading[-1] not in source_text:
            raise RuntimeError(f"expected heading is absent from source: {heading[-1]}")
    if not any(item[-1] == "Abstract" for item in manifest["document"]["heading_hierarchy"]):
        raise RuntimeError("expected semantics must account for the Abstract heading")
    if manifest.get("references_entry_count") != len(manifest["bibliography"]["entries"]):
        raise RuntimeError("expected References entry count disagrees with bibliography manifest")

    if project_root is None:
        PERSISTENT_ROOTS.mkdir(parents=True, exist_ok=True)
        root = PERSISTENT_ROOTS / f"paperclaw-live-ingestion-e2e-{uuid.uuid4().hex}"
        root.mkdir()
    else:
        root = project_root.expanduser().resolve()
        if root.exists():
            raise FileExistsError(f"refusing to reuse an existing project root: {root}")
        root.mkdir(parents=True)

    inbox = root / "inbox"
    data = root / "data"
    inbox.mkdir()
    data.mkdir()
    inbox_source = inbox / INBOX_NAME
    inbox_source.write_bytes(SOURCE.read_bytes())
    if sorted(path.name for path in inbox.iterdir()) != [INBOX_NAME]:
        raise RuntimeError("isolated inbox must contain exactly the synthetic Markdown source")
    if inbox_source.read_text(encoding="utf-8") != source_text:
        raise RuntimeError("staged Markdown source differs from canonical fixture source")
    violation = synthetic_inbox_violation(root)
    if violation is not None:
        raise RuntimeError(
            f"staged inbox does not match SYNTHETIC_FIXTURE_SHA256 ({violation}); "
            "update paperclaw_mcp/synthetic.py if the fixture changed intentionally"
        )

    # Server-side proof that this is a prepared synthetic root; together with
    # the fixture-only inbox verified above it makes
    # ingest(isolation_waiver=True) acceptable.
    (root / SYNTHETIC_ROOT_MARKER).write_text(
        json.dumps(
            {
                "kind": SYNTHETIC_ROOT_KIND,
                "fixture_sha256": SYNTHETIC_FIXTURE_SHA256,
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    return root


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        help=(
            "optional new path to create; must not already exist "
            "(default: unique persistent project-local path)"
        ),
    )
    args = parser.parse_args()
    root = prepare(args.root)
    corpus = root / "data" / "corpus.duckdb"
    print(json.dumps({
        "project_root": str(root),
        "inbox_source": str(root / "inbox" / INBOX_NAME),
        "inbox_files": [INBOX_NAME],
        "corpus_database": str(corpus),
        "expected_semantics": str(MANIFEST),
        "synthetic_root_marker": str(root / SYNTHETIC_ROOT_MARKER),
        "environment": {
            "PAPERCLAW_PROJECT_ROOT": str(root),
            "PAPERCLAW_CORPUS_DATABASE": str(corpus),
        },
    }, indent=2))
    print(
        "Hosts that cannot enforce per-worker tool isolation (e.g. Codex) must "
        "start this root's run with ingest(debug=True, isolation_waiver=True).",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()

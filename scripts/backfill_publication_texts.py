#!/usr/bin/env python3
"""Backfill ``publication_texts`` / ``publication_lines`` (schema v9) from pipeline artifacts.

ONE-OFF repair script: listed in the P7 cleanup inventory, archived and removed once the
live corpus is backfilled (the data stays).  Insert-if-absent, idempotent; writes through
``CorpusStore``'s locked writer connection and ``corpus.store_publication_text`` only.

Rows: every ``publication_revisions`` row of a non-legacy, non-stub publication whose
``<artifacts>/<revision_id>/normalized.txt`` exists.  Legacy texts are not copied
(``read_publication_lines`` serves them from the legacy_papers replica).

Usage: backfill_publication_texts.py --corpus <path> [--artifacts data/artifacts] [--dry-run] [--i-know-live]
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from collections import Counter
from pathlib import Path

import duckdb

from paperclaw_mcp.corpus import CorpusStore, schema_version, store_publication_text


def backfill(corpus: Path, artifacts: Path, dry_run: bool = False) -> dict:
    """Store missing texts; ``dry_run`` runs the same writes and rolls back, so counts are exact."""
    with duckdb.connect(str(corpus), read_only=True) as con:
        if schema_version(con) < 9:
            raise SystemExit(f"refusing: {corpus} is schema v{schema_version(con)}, below v9 (run upgrade_corpus.py first)")
    written, skipped, size = Counter(), Counter(), 0
    with CorpusStore(corpus)._connection() as con:
        pipeline = con.execute(
            """SELECT r.publication_id, r.revision_id FROM publication_revisions r
               JOIN publications p USING(publication_id)
               WHERE p.publication_id NOT LIKE 'legacy_pub_%' AND p.state <> 's2_stub' ORDER BY 1, 2"""
        ).fetchall()
        for publication_id, revision_id in pipeline:
            path = artifacts / revision_id / "normalized.txt"
            if not path.is_file():
                skipped["pipeline: no normalized.txt"] += 1
                continue
            text = path.read_text(encoding="utf-8")
            if store_publication_text(con, publication_id, revision_id, "primary", "pipeline", None, text,
                                      {"kind": "workflow_artifact", "revision_id": revision_id,
                                       "artifact": "normalized.txt", "via": "backfill_publication_texts"},
                                      replace=False):
                written["pipeline"] += 1
                size += len(text.encode())
            else:
                skipped["pipeline: already stored"] += 1
        if dry_run:
            con.execute("ROLLBACK")
            con.execute("BEGIN TRANSACTION")
    return {"dry_run": dry_run, "written": dict(written), "skipped": dict(skipped), "mb": round(size / 1e6, 2)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--artifacts", type=Path, default=Path("data/artifacts"))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--i-know-live", action="store_true", help="allow the live data/corpus.duckdb")
    args = parser.parse_args()
    real = os.path.realpath(args.corpus)
    if real.endswith(os.path.join("PaperClaw-mcp", "data", "corpus.duckdb")) and not args.i_know_live:
        print("refusing the live corpus without --i-know-live", file=sys.stderr)
        return 2
    started = time.monotonic()
    result = backfill(args.corpus, args.artifacts, dry_run=args.dry_run)
    result["seconds"] = round(time.monotonic() - started, 2)
    for key in ("dry_run", "written", "skipped", "mb", "seconds"):
        print(f"{key}: {result[key]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

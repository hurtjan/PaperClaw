#!/usr/bin/env python3
"""Identity-independent legacy carry-over (plan P2 "11a"): purpose, authors, section text, flags, abstract/venue.

ONE-OFF repair script: listed in the P7 cleanup inventory (with migration.py's legacy parts), archived and
removed once the live corpus is carried over (the data stays).  Dry run by default; ``--apply`` writes in one
transaction under the corpus writer lock.  Every write is fill-only, so a re-run is a no-op.  Canonicals with a
WRONG or JUNK alias in the merge labels are skipped for authors and abstract/venue (identity review first).
11b parts (archive-dependent, from accepted step-10 identity decisions only; unsure/conflicting archive ids are
skipped and listed): archive_text, archive_sections, archive_analysis, archive_abstract_venue, rerun_skipped.
They are opt-in via --parts; the default stays the 11a parts. Run 11a first, then 11b (dry first). Provenance
import_id is legacy_carryover_11b.

Usage:
  backfill_legacy_carryover.py --corpus <path> [--apply] [--parts purpose authors section_text flags abstract_venue archive_text archive_sections
                                       archive_analysis archive_abstract_venue rerun_skipped]
                               [--labels <merge_labels.json>] [--i-know-live]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from paperclaw_mcp.migration import LEGACY_CARRYOVER_11B_PARTS, LEGACY_CARRYOVER_PARTS, MERGE_LABELS_PATH, backfill_legacy_carryover


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--corpus", required=True, type=Path, help="v9 corpus database (never opened for the live path without --i-know-live)")
    parser.add_argument("--apply", action="store_true", help="write; default is a dry run that reports the same counts")
    parser.add_argument("--parts", nargs="+", choices=(*LEGACY_CARRYOVER_PARTS, *LEGACY_CARRYOVER_11B_PARTS), default=list(LEGACY_CARRYOVER_PARTS))
    parser.add_argument("--labels", type=Path, default=MERGE_LABELS_PATH, help="merge_labels.json (WRONG/JUNK canonicals are skipped)")
    parser.add_argument("--i-know-live", action="store_true", help="allow the live data/corpus.duckdb")
    args = parser.parse_args()
    real = os.path.realpath(args.corpus)
    if real.endswith(os.path.join("PaperClaw-mcp", "data", "corpus.duckdb")) and not args.i_know_live:
        print("refusing the live corpus without --i-know-live", file=sys.stderr)
        return 2
    labels = json.loads(args.labels.read_text(encoding="utf-8"))
    started = time.monotonic()
    result = backfill_legacy_carryover(args.corpus, apply=args.apply, parts=args.parts, labels=labels)
    result["wall_seconds"] = round(time.monotonic() - started, 2)
    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

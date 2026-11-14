"""Read-only identity_review dry run over a corpus copy; writes a markdown report.

Usage: identity_review_dry_run.py --corpus <path> [--labels merge_labels.json]
       [--scope all|legacy_aliases|legacy_duplicates] [--p0c <dir>] --out report.md [--i-know-live]
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

import duckdb

from paperclaw_mcp import identity_review_legacy

LIVE_SUFFIX = os.path.join("PaperClaw-mcp", "data", "corpus.duckdb")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--labels", type=Path)
    parser.add_argument("--scope", default="all", choices=identity_review_legacy.SCOPES)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--p0c", type=Path, help="P0c evidence directory (default .memory/legacy-carryover/p0c; a missing dir = none)")
    parser.add_argument("--json", type=Path, help="optional full report as JSON")
    parser.add_argument("--i-know-live", action="store_true", help="allow the live data/corpus.duckdb")
    args = parser.parse_args(argv)
    real = os.path.realpath(args.corpus)
    if real.endswith(LIVE_SUFFIX) and not args.i_know_live:
        print(f"refusing the live corpus {real}; use a copy or pass --i-know-live", file=sys.stderr)
        return 2
    con = duckdb.connect(real, read_only=True)
    try:
        report = identity_review_legacy.dry_run(con, args.scope, labels=args.labels, p0c=args.p0c)
    finally:
        con.close()
    args.out.write_text(report["markdown"])
    if args.json:
        args.json.write_text(json.dumps({k: v for k, v in report.items() if k != "markdown"}, indent=1, default=str))
    print(json.dumps({"pairs": report["pairs"], "bands": report["bands"], "queues": report["queues"], "out": str(args.out)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

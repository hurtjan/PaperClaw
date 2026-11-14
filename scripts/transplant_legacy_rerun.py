#!/usr/bin/env python3
"""Transplant legacy re-run revisions from a copy corpus into the live corpus.

Dry run by default; --apply writes. Back up the live corpus first (no backup here).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from paperclaw_mcp.transplant import apply_transplant, plan_transplant  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--copy", required=True, type=Path)
    ap.add_argument("--live", required=True, type=Path)
    ap.add_argument("--pub", action="append", help="publication id (repeatable); default all candidates")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", type=Path, dest="out")
    args = ap.parse_args()
    if args.apply:
        con = duckdb.connect(str(args.live))
        try:
            report = apply_transplant(con, args.copy, args.pub)
        finally:
            con.close()
    else:  # exact dry run: the apply path on a temporary copy of the live file
        report = plan_transplant(args.live, args.copy, args.pub)
    text = json.dumps(report, indent=2, default=str)
    if args.out:
        args.out.write_text(text)
    summary = {k: (len(v) if isinstance(v, dict) else v) for k, v in report.items() if k != "rows"}
    print(json.dumps(summary, default=str))
    print("rows:", json.dumps(report["rows"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

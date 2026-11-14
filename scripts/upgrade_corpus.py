#!/usr/bin/env python3
"""Explicitly upgrade an existing PaperClaw corpus to the current schema (backup first).

Usage: upgrade_corpus.py --corpus <path> --backup-dir <dir> [--dry-run]
Connecting never upgrades an existing corpus past v8; this script is the only path to v9.
Stop servers/sessions writing the corpus before running it.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from paperclaw_mcp.corpus import SCHEMA_VERSION, CorpusStore


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--backup-dir", required=True, type=Path)
    parser.add_argument("--dry-run", action="store_true", help="print the planned DDL, change nothing")
    args = parser.parse_args()
    result = CorpusStore(args.corpus).upgrade_schema(args.backup_dir, target=SCHEMA_VERSION, dry_run=args.dry_run)
    if args.dry_run:
        print(f"-- corpus v{result['from']} -> v{result['to']}")
        for statement in result["planned"]:
            print(statement if statement.startswith("--") else statement.strip() + ";")
    else:
        print(json.dumps({k: v for k, v in result.items() if k != "planned"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Pull Semantic Scholar evidence into the corpus. Runs only when you invoke it.

Modes: resolve, forward, enrich_refs, counts, preprints (see docs/CURRENT_STATE.md).
Key: PAPERCLAW_S2_API_KEY or S2_API_KEY (optional; a rejected key falls back to unauthenticated).
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from paperclaw_mcp.config import Settings
from paperclaw_mcp.s2 import MODES, S2Service


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--root", type=Path, default=Path(os.environ.get("PAPERCLAW_PROJECT_ROOT") or "."),
                        help="project root (default PAPERCLAW_PROJECT_ROOT or .); the corpus is PAPERCLAW_CORPUS_DATABASE or <root>/data/corpus.duckdb")
    parser.add_argument("--id", dest="ids", action="append", help="publication/reference id to restrict to (repeatable)")
    parser.add_argument("--force", action="store_true", help="refetch cached results")
    parser.add_argument("--limit", type=int, help="cap the number of subjects handled")
    parser.add_argument("--all", action="store_true", help="preprints: every open-access PDF not yet ingested (otherwise --id is required)")
    args = parser.parse_args()
    result = S2Service(Settings(args.root)).run(args.mode, args.ids, args.force, args.limit, args.all)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))


if __name__ == "__main__":
    main()

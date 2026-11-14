#!/usr/bin/env python3
"""Download arXiv LaTeX source (or PDF) into inbox/. Runs only when you invoke it.

ids: arXiv ids (2105.01234, optional vN) or publication ids (s2_<id> stubs, pub ids).
Writes inbox/arxiv_<id>v<n>.tar.gz (or .pdf) and a .meta.json sidecar; then run ingest.
Requests are paced at 3 s with a descriptive User-Agent. Needs network access.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from paperclaw_mcp.arxiv import ArxivService
from paperclaw_mcp.config import Settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("ids", nargs="+")
    parser.add_argument("--root", type=Path, default=Path(os.environ.get("PAPERCLAW_PROJECT_ROOT") or "."),
                        help="project root (default PAPERCLAW_PROJECT_ROOT or .)")
    parser.add_argument("--prefer", choices=["source", "pdf"], default="source")
    parser.add_argument("--force", action="store_true", help="refetch even if already in the corpus or fetched")
    args = parser.parse_args()
    print(json.dumps(ArxivService(Settings(args.root)).fetch(args.ids, args.prefer, args.force), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

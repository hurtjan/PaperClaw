"""``paperclaw index``: build the full-text search index next to the corpus.

Queries themselves go through the paperclaw-query MCP server (guide, run, start); this command is
the one thing that server does not do.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

import duckdb

from . import search_index
from .config import Settings, env_value


def main(argv: list[str] | None = None) -> int:
    """Entry point of the `paperclaw` command. Returns the exit code (0 ok, 1 the index could not be built)."""
    parser = argparse.ArgumentParser(prog="paperclaw", description="PaperClaw maintenance commands.")
    sub = parser.add_subparsers(dest="command", required=True)
    index = sub.add_parser("index", help="build the full-text search index (reads the corpus, never writes it)")
    index.add_argument("--corpus", help="corpus database (default: PAPERCLAW_CORPUS_DATABASE or <root>/data/corpus.duckdb)")
    index.add_argument("--out", help="index file (default: PAPERCLAW_SEARCH_DATABASE or search.duckdb next to the corpus)")
    ns = parser.parse_args(sys.argv[1:] if argv is None else list(argv))
    corpus = Path(ns.corpus) if ns.corpus else Settings(Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))).corpus_database
    out = Path(ns.out) if ns.out else search_index.sidecar_path(corpus)
    try:
        meta = search_index.build_index(corpus, out)
    except (search_index.IndexError_, duckdb.Error) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    sys.stdout.write(f"index built: {out} ({meta['n_papers']} papers, {meta['n_lines']} lines)\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

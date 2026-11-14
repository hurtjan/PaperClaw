"""``paperclaw``: maintenance commands that no MCP server offers.

  paperclaw index   build the full-text search index next to the corpus
  paperclaw tidy    move finished papers out of the ingestion database and compact its file
                    (the same step every new run starts with); --restore puts one back

Queries go through the paperclaw-query MCP server (guide, run, start).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import duckdb

from . import search_index
from .config import Settings, env_value


def _settings() -> Settings:
    return Settings(Path(env_value("PAPERCLAW_PROJECT_ROOT", ".")))


def main(argv: list[str] | None = None) -> int:
    """Entry point of the `paperclaw` command. Returns the exit code (0 ok, 1 the command failed)."""
    parser = argparse.ArgumentParser(prog="paperclaw", description="PaperClaw maintenance commands.")
    sub = parser.add_subparsers(dest="command", required=True)
    index = sub.add_parser("index", help="build the full-text search index (reads the corpus, never writes it)")
    index.add_argument("--corpus", help="corpus database (default: PAPERCLAW_CORPUS_DATABASE or <root>/data/corpus.duckdb)")
    index.add_argument("--out", help="index file (default: PAPERCLAW_SEARCH_DATABASE or search.duckdb next to the corpus)")
    tidy = sub.add_parser("tidy", help="archive finished papers out of the ingestion database and compact its file")
    tidy.add_argument("--no-compact", action="store_true", help="archive only; leave the file as it is")
    tidy.add_argument("--restore", metavar="REVISION_ID", help="put one archived revision back instead")
    ns = parser.parse_args(sys.argv[1:] if argv is None else list(argv))
    if ns.command == "tidy":
        from .service import IngestService

        try:
            service = IngestService(_settings())
            result = service.restore_archived(ns.restore) if ns.restore else service.archive_finished(compact=not ns.no_compact)
        except (ValueError, duckdb.Error) as exc:
            sys.stderr.write(f"error: {exc}\n")
            return 1
        sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")
        return 0
    corpus = Path(ns.corpus) if ns.corpus else _settings().corpus_database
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

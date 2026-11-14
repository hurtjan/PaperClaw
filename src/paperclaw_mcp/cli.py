"""Read-only ``paperclaw`` command line over the query service, for grep/cut/awk/jq pipelines."""
from __future__ import annotations

import argparse
import os
import sys

import duckdb

from . import rows
from .chain import ChainError
from .commands import REGISTRY, CliError, add_arguments, default_service, run_command
from .guide import guide_text
from .engine import execute
from .query import QueryService, compact


# ---------------------------------------------------------------- formatting

def _emit(table: rows.Table, as_json: bool) -> None:
    out = sys.stdout
    if as_json:
        for row in table.rows:
            out.write(compact(dict(zip(table.columns, row, strict=True))) + "\n")
        return
    out.write(rows.render_tsv(table))


def _show(table: rows.Table, as_json: bool) -> None:
    _emit(table, as_json)
    for note in table.notes:
        sys.stderr.write(f"note: {note}\n")
    if not as_json:
        for line in table.info:
            sys.stderr.write(line + "\n")


# ------------------------------------------------------------------ commands

def _service() -> QueryService:
    return default_service()


def cmd_guide(svc, a) -> None:
    sys.stdout.write(guide_text(a.topic))


# -------------------------------------------------------------------- parser

SESSION_COMMANDS = frozenset({"start", "unread", "progress", "searches", "cite", "check"})


def _runner(cmd):
    def fn(svc, a) -> None:
        _show(run_command(cmd, svc, a), a.json)
    return fn


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="paperclaw", description="Read-only PaperClaw corpus queries (TSV by default). "
                                "`paperclaw run '<script>' [--key K]` runs a pipeline script (commands, stages, grep/awk/...).")
    sub = p.add_subparsers(dest="command", required=True)
    sp = sub.add_parser("guide", help="print the query guide (brief, or one topic)")
    sp.set_defaults(fn=cmd_guide)
    sp.add_argument("topic", nargs="?", help="commands, graph, text, sql, chains, ids, session or cite")
    for cmd in REGISTRY.values():
        if cmd.name in SESSION_COMMANDS:      # run-only: the CLI reaches them as `paperclaw run '<cmd>' --key K`
            continue
        sp = sub.add_parser(cmd.name, help=cmd.help)
        sp.set_defaults(fn=_runner(cmd))
        add_arguments(sp, cmd)
    return p


def _run_script_cli(argv: list[str]) -> int:
    """`paperclaw run '<script>' [--key K]`: the script engine (kept out of _parser: the guard mirrors that parser)."""
    ap = argparse.ArgumentParser(prog="paperclaw run", description="Run a read-only pipeline script.")
    ap.add_argument("script")
    ap.add_argument("--key", help="session key (overflow files live in $TMPDIR/paperclaw/<key>/)")
    ap.add_argument("--input", metavar="FILE", help="text for the script's first command (`-` = stdin), e.g. `check`")
    ns = ap.parse_args(argv)
    data = None
    if ns.input:
        from pathlib import Path
        data = sys.stdin.read() if ns.input == "-" else Path(ns.input).read_text(encoding="utf-8")
    text, ok = execute(ns.script, ns.key, _service(), data)
    sys.stdout.write(text + "\n")
    sys.stdout.flush()
    return 0 if ok else 1


def _index_cli(argv: list[str]) -> int:
    """`paperclaw index [--corpus P] [--out P]`: build the full-text sidecar (CLI only; kept out of _parser and the run allowlist)."""
    from . import search_index
    from .config import Settings, env_value
    from pathlib import Path
    ap = argparse.ArgumentParser(prog="paperclaw index", description="Build the full-text sidecar index (read-only on the corpus).")
    ap.add_argument("--corpus", help="corpus database (default: PAPERCLAW_CORPUS_DATABASE or <root>/data/corpus.duckdb)")
    ap.add_argument("--out", help="sidecar path (default: PAPERCLAW_SEARCH_DATABASE or search.duckdb next to the corpus)")
    ns = ap.parse_args(argv)
    corpus = Path(ns.corpus) if ns.corpus else Settings(Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))).corpus_database
    out = Path(ns.out) if ns.out else search_index.sidecar_path(corpus)
    try:
        meta = search_index.build_index(corpus, out)
    except (search_index.IndexError_, duckdb.Error) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    sys.stdout.write(f"index built: {out} ({meta['n_papers']} papers, {meta['n_lines']} lines)\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Entry point of the `paperclaw` command: dispatch `run` and `index`, else a registered query command.
    Returns the exit code (0 ok, 1 user error, 2 bad chain); errors go to stderr, broken pipes exit quietly."""
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv[:1] == ["run"]:
        try:
            return _run_script_cli(argv[1:])
        except BrokenPipeError:
            os._exit(0)
    if argv[:1] == ["index"]:
        return _index_cli(argv[1:])
    args = _parser().parse_args(argv)
    try:
        svc = None if args.command == "guide" else _service()
        args.fn(svc, args)
        sys.stdout.flush()
    except BrokenPipeError:
        os._exit(0)
    except ChainError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2
    except (CliError, ValueError, FileNotFoundError, duckdb.Error) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

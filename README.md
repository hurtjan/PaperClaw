# PaperClaw MCP

PaperClaw turns scientific papers (PDF, Markdown, text, arXiv LaTeX) into a queryable DuckDB
corpus: sections, bibliography, citations with their contexts, summaries, and links between
references and the publications they cite. The reading is done by LLM workers; the server gives
each worker one small, validated task at a time and keeps every accepted result as a file.

It runs locally, as three MCP servers and one command-line tool:

| Entry point | What it is for | Who calls it |
|---|---|---|
| `paperclaw-coordinator` | start, resume and inspect ingestion runs; review and finalize; maintenance | the session that coordinates a run |
| `paperclaw-task` | `get_task`, `read_task_lines`, `renew_task_lease`, `submit_task` | one worker agent per task |
| `paperclaw-query` | `guide`, `run`, `start`: read-only questions to the corpus | any session or research agent |
| `paperclaw index` | build the full-text search index next to the corpus | people and scripts |
| `paperclaw tidy` | move finished papers out of the ingestion database and compact its file (every new run does this first) | people and scripts |

## Install and start

Requires Python 3.11+ and [uv](https://docs.astral.sh/uv/).

```
uv sync
```

Start Claude Code (or Codex / oh-my-pi) **from the repository root**. `.mcp.json` registers the
three servers; they read their configuration once, at start:

| Variable | Default | Meaning |
|---|---|---|
| `PAPERCLAW_PROJECT_ROOT` | `.` | root that holds `inbox/`, `processed/`, `data/` |
| `PAPERCLAW_CORPUS_DATABASE` | `<root>/data/corpus.duckdb` | the corpus to publish into and query |

To work on another root, start a new session with both variables set. The other variables
(leases, worker limits, auto-finalize, Semantic Scholar key) are listed in `config.py` and
forwarded by `.mcp.json`.

Typical use: put files into `inbox/`, ask the session to ingest, review what the run reports, and
finalize. The coordinator protocol is returned by the `ingest` tool itself
(`src/paperclaw_mcp/prompts/coordinator.md`). For questions about the corpus, call the query
server's `guide` first.

## Where things are

| Path | Content |
|---|---|
| `inbox/` | files waiting to be ingested |
| `processed/` | sources of finalized papers |
| `data/paperclaw.duckdb` | ingestion database: runs and the papers being worked on (revisions, tasks, submissions) |
| `data/artifacts/` | per revision: accepted stage outputs (write-once files) and, once finished, its ingestion rows (`ingestion_state.json.gz`) |
| `data/corpus.duckdb` | the corpus: what queries read |
| `data/debug/` | per-run traces when a run is started with debug |
| `src/paperclaw_mcp/` | the package; `prompts/` holds every worker and coordinator instruction |
| `docs/ARCHITECTURE.md` | how the code is laid out and how a paper moves through it |
| `docs/CURRENT_STATE.md` | detailed state per area (long; parts are out of date) |
| `AGENTS.md`, `CLAUDE.md` | rules for agents working in this repository |

## Tests

```
env -u PAPERCLAW_PROJECT_ROOT -u PAPERCLAW_CORPUS_DATABASE uv run pytest -q
```

About 915 tests, 6–10 minutes, roughly 4 GB of temporary files per full run. Run one full suite
at a time. Tests marked `live` start real headless workers and are deselected by default.

Run tests without the two `PAPERCLAW_*` variables. `tests/conftest.py` removes them for each
test, but a session that exports them points at a real corpus, and anything that runs outside a
test function would use it.

Lint: `ruff check --select F src`.

## Rules that are easy to break

- Nothing is published without review: `finalize_revision` writes the corpus and is confirmed
  each time unless a run was explicitly authorized to auto-finalize.
- Matching only adds links from a reference to a publication. It never merges, renames or
  promotes entries.
- No external lookups during ingestion or queries. Semantic Scholar and arXiv are reached only
  through `s2_fetch` / `arxiv_fetch`, on request.
- Workers never open a database; they get one task through the four task tools.

## Earlier version

This repository was rewritten in 2026 as a set of MCP servers. The earlier script-based PaperClaw
(slash commands and build scripts) is kept on the branch `legacy-scripts`; it shares no history
with `main`.

## Licence

MIT, see `LICENSE`.

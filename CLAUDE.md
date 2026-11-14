# Claude Code host notes

`AGENTS.md` holds the host-neutral PaperClaw rules and Claude Code loads it as
project instructions. If your Claude Code version does not, read `AGENTS.md`
before any ingestion work. This file only maps those rules onto Claude Code.

## MCP servers

- `.mcp.json` registers `paperclaw-coordinator`, `paperclaw-task`, and
  `paperclaw-query`; `.claude/settings.json` enables them. Each server takes
  `PAPERCLAW_PROJECT_ROOT` (default `.`, the directory Claude Code was started
  in, so start it from the repository root) and `PAPERCLAW_CORPUS_DATABASE`
  (default `<root>/data/corpus.duckdb`) from Claude Code's own environment.
  `uv` uses its normal cache; only the sandboxed Codex config pins
  `UV_CACHE_DIR=/tmp/paperclaw-uv-cache`.
- Servers read that environment only at startup. To target another root, such
  as a live E2E root, start a new session with the variables set, for example
  `PAPERCLAW_PROJECT_ROOT=<root> PAPERCLAW_CORPUS_DATABASE=<root>/data/corpus.duckdb claude`,
  and confirm the servers in `/mcp`.
- `paperclaw-coordinator.ingest` in `AGENTS.md` is the Claude Code tool
  `mcp__paperclaw-coordinator__ingest`; task and query tools follow the same
  `mcp__<server>__<tool>` pattern.

## Ingestion

The coordinator protocol, including the Claude Code dispatch rules (Agent tool,
`subagent_type`, worker ids, Codex option), is served by
`paperclaw-coordinator.ingest` as `coordinator_instructions`; follow it. The
`paperclaw-task` tools are visible in this session through the shared server
but are never called from the coordinator.

## Research questions

Corpus/paper questions: use `paperclaw-query` (`mcp__paperclaw-query__guide`,
`run`, `start`); call `guide` first and follow it. For delegated lookups use the
`paperclaw-query` agent and pass it the rules and a session key from `start`.

## Permissions

`.claude/settings.json` pre-allows the four task tools, every coordinator tool
except `finalize_revision`, and all query tools, so workers are not stopped by
permission prompts or the auto-mode classifier. `finalize_revision` publishes to
the corpus and asks each time. `identity_review_apply` and `identity_review_undo` write
the corpus as well and also ask each time. `identity_review` and `identity_review_decide` are pre-allowed.
The autopilot run tools `run_status`, `run_holds` and `run_resolve` are pre-allowed; they touch only the
run database. `run_authorize_finalize` turns on a run's auto-finalize (corpus writes, after a backup)
and asks each time. `run_control` is pre-allowed (run database plus worker processes); `run_rerun_stage`
asks each time (it spends tokens and supersedes a revision).
`legacy_rerun` (spends tokens, step 5b) and `legacy_rerun_undo` (corpus write) ask each time.

## Live E2E

See the Claude Code section of `docs/LIVE_INGESTION_E2E.md`.

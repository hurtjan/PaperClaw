If a `.memory/` folder exists (it is local and not part of the repository), it holds
persistent project memories. Keep each durable memory in its own descriptively named
Markdown file. Maintain `.memory/overview.md` as an index containing exactly one link and
short one-line description for each memory file. Read the overview and any relevant linked
memories before work that depends on prior project decisions.

When the user asks to ingest (including resume or restart), call
`paperclaw-coordinator.ingest` (or `ingest_resume(run_id)` to continue an
interrupted run) and follow the `coordinator_instructions` and
`next.instruction` it returns. The coordinator protocol (dispatch, waiting,
outcome reporting, resume, restart, isolation, host-specific dispatch) is
served by the MCP from `src/paperclaw_mcp/prompts/coordinator.md` and is
authoritative; it is intentionally not duplicated here.

Before any `finalize_revision`, show the user the run's `review` and wait for
their go-ahead.

Corpus/paper questions: use `paperclaw-query` (tools `guide`, `run`, `start`);
call `guide` first and follow it. Subagents get these rules and a session key
from `start`, and call `guide` first. The guide is served from
`src/paperclaw_mcp/prompts/query.md`.

## Working on the code

- Orientation: `README.md` (what it is, how to run and test), `docs/ARCHITECTURE.md` (module
  map, glossary, the two databases and their locks, rules a change must keep, how to add a
  tool, a stage or a query command). `docs/CURRENT_STATE.md` is detailed but partly out of date;
  where it disagrees with the code or with `ARCHITECTURE.md`, the code is right.
- Tests: `env -u PAPERCLAW_PROJECT_ROOT -u PAPERCLAW_CORPUS_DATABASE uv run pytest -q`. Run the
  test files of the area you changed while working and the full suite once at the end, one full
  run at a time (it is slow and writes several GB of temporary files). Never run tests or
  scripts against `data/` or a live root under `.paperclaw/`.
- Service code decides; SQL for the ingestion database goes into `ingest_store.py`; corpus SQL
  stays in `corpus.py`. Keep work that is not a database statement out of
  `with self._database():` blocks.
- Do not rename MCP tools, tables, columns, artifact files, diagnostic codes or worker line
  formats, and keep the worker profiles of the three hosts identical.
- One-off code (`migration.py`, `transplant.py`, `service_legacy.py`,
  `identity_review_legacy.py`, most scripts) is on its way out: do not extend or depend on it.
- Prefer one synthetic end-to-end test over many per-function tests.

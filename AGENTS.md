Persistent project memories live in `.memory/`. Keep each durable memory in its
own descriptively named Markdown file. Maintain `.memory/overview.md` as an
index containing exactly one link and short one-line description for each
memory file. Read the overview and any relevant linked memories before work
that depends on prior project decisions.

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

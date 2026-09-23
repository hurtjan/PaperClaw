Persistent project memories live in `.memory/`. Keep each durable memory in its
own descriptively named Markdown file. Maintain `.memory/overview.md` as an
index containing exactly one link and short one-line description for each
memory file. Read the overview and any relevant linked memories before work
that depends on prior project decisions.

When the user asks to ingest, call `paperclaw-coordinator.ingest(debug=True)`
(use `debug=False` only when explicitly requested), retain the returned `run_id`, and execute the
returned `next` cookbook. Do not stop after displaying instructions or launching
workers: dispatch, wait, report outcomes with `ingest_continue(run_id,
worker_outcomes)`, and execute each subsequent `next` until the server reports a
terminal result or a concrete host blocker. Follow server-provided wait/recheck
instructions rather than declaring an empty ready queue complete.

When the user says to “restart ingestion with the test PDF” (or equivalent
clean-reset language), “restart” means starting from a new empty database and
running a new ingestion for the current PDF. Do not resume or reuse the prior
database, run ID, task state, or accepted artifacts. This explicit reset request
overrides the interruption-resume rule below.

Before dispatch, require host-enforced per-worker isolation to exactly the four
`paperclaw-task` tools: `get_task`, `read_task_lines`, `submit_task`, and
`renew_task_lease`. A prompt prohibition or read-only filesystem sandbox is not
tool isolation. If this host cannot enforce that allowlist, do not launch a
worker or substitute a more powerful agent; report the unsupported-host blocker
and preserve the run for a capable host. Profiles alone are not proof that the
host enforces their restrictions.

Delegate every returned ready task directly to the returned `worker_agent`,
passing only that entry's exact `worker_instruction` string, without inherited
coordinator context or evidence. The instruction names the task ID and directs
the worker to acquire it with `get_task`; do not add a task ID separately.
The coordinator must not acquire tasks, call task tools, or access paper
evidence. Never bypass MCP through Python, DuckDB, filesystem inspection, or
shell-launched agents. Workers obtain their own claim tokens and return final
server outcomes; do not treat worker prose as canonical task acceptance.

For status, call `ingest_status(run_id)` (omit the ID to discover persisted
runs). After interruption, call `ingest_resume(run_id)` and execute its `next`;
do not start a replacement run, reset attempts, discard accepted artifacts, or
steal an unexpired worker lease. The server owns task membership, retry limits,
lease recovery, and authoritative completion. `completed` means the implemented
structure, bibliography, and in-text citation stages are accepted and revisions
are ready to finalize; it does not mean database publication or finalization has
occurred.

When debugging, use `record_run_event(run_id, event, payload)` to forward relevant
host-visible coordinator/worker messages, dispatch failures, interruptions, and
isolation blockers. PaperClaw cannot automatically capture host conversations;
only MCP-visible events and messages explicitly forwarded by the host can be
recorded. Keep debug evidence local and do not expose it to workers.

Each `worker_outcomes` entry contains only `task_id`, `outcome`, and optionally
`worker_id`. `outcome` describes the host worker lifecycle and must be one of
`completed`, `failed`, `interrupted`, `lost`, or `capability_unavailable`; it is
not the raw task-server status (`accepted`, `aborted`, or `task_unavailable`).
Use `completed` when the worker returns its final server outcome; the server
independently determines task acceptance. Report unsupported isolation as
`capability_unavailable` through `ingest_continue` so the run persists the
dispatch blocker. Forward detailed messages separately through
`record_run_event`; never attach diagnostics or evidence to an outcome row.

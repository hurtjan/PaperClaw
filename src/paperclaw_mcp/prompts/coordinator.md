# PaperClaw coordinator protocol

This file is served by the paperclaw-coordinator MCP. `ingest` and
`ingest` returns all of it as `coordinator_instructions` (so does `ingest_status()`
without a run id, and `ingest_resume(run_id, instructions=true)`; a plain resume sends
only `next.instruction`); every snapshot
then carries only the section for its current `next.action` as
`next.instruction`. It is authoritative for running an ingest. Each `## `
heading below is a section id: the ids that match a `next.action` (or a
cookbook key) are used verbatim by the server, so keep ids stable and add new
`next.action` values as new sections.

## protocol

When the user asks to ingest, call `paperclaw-coordinator.ingest(debug=True)`
(use `debug=False` only when explicitly requested), retain the returned
`run_id`, and follow `next.instruction`. `ingest` returns at once: PDFs are
converted one by one in the background and each paper's first task becomes
ready as soon as that paper is converted (`imports` shows queued, converting,
imported and failed files). Do not stop after displaying instructions or
launching workers. Run this streaming loop until the server reports a terminal
result or a concrete host blocker:

1. Dispatch every task in `ready_tasks` immediately, in parallel. Each task is
   listed exactly once: the server marks it offered and never lists it again
   (until it is claimed, or an offer timeout of `PAPERCLAW_OFFER_SECONDS`,
   default 600, passes), so never expect to see it again and never wait for it
   to reappear.
2. Report finished workers in batches: collect the workers that have ended and
   send their outcomes in one `ingest_continue(run_id, worker_outcomes)`
   (do not hold finished workers back waiting for the others), then dispatch
   whatever tasks it returns.
3. Nothing ready and workers still running: wait for worker completion
   notifications.
4. Nothing ready, no worker running, imports pending (`wait_for_import`): call
   `ingest_continue(run_id, [], wait_seconds=90)`; it returns as soon as a task
   is ready or work changes state, or after the timeout. Dispatch what it
   returns, or repeat.

For a run started with `autopilot={...}`, follow `## Autopilot runs` instead of this loop.

If you lose track of what was dispatched (context loss, interrupted session,
a dispatch that never started), call `ingest_resume(run_id)`: it re-offers the
run's unclaimed tasks.

Follow server-provided wait/recheck instructions rather than declaring an empty
ready queue complete. A file that cannot be converted is listed in the
`import_failed` blocker with its error; other papers continue, and
`ingest_resume(run_id)` retries it after the file is fixed.

Snapshots are compact by default: `ready_tasks` entries carry only `task_id`,
`worker_agent` and `worker_instruction`; `task_counts` includes
`offered_unclaimed` (tasks already handed out and not yet claimed); `attention`
lists tasks in retry_required, aborted or blocked state and leases expiring in
under two minutes. The full rulebook is `ingest_status()` without a run ID, and
`ingest_status(run_id, verbose=True)` adds the full task list (`open_tasks`),
every ready task flagged `offered`, and the outcome history, without marking
anything offered. For status, call `ingest_status(run_id)` (omit the ID
to discover persisted runs).

The server owns task membership, retry limits, lease recovery, and
authoritative completion. The coordinator must not acquire tasks, call task
tools, or access paper evidence. Never bypass MCP through Python, DuckDB,
filesystem inspection, or shell-launched agents. Workers obtain their own
claim tokens and return final server outcomes; do not treat worker prose as
canonical task acceptance.

Papers are expected to reach `completed` even when their content is unusual.
The server keeps its checks minimal: content doubts are raised to the worker as
`confirmable` and can be confirmed, and a task that runs out of attempts is
accepted in reduced form instead of blocking the run. Every such case is listed
per paper in the status `review`.

## dispatch

Delegate every returned ready task directly to the returned `worker_agent`,
passing only that entry's exact `worker_instruction` string, without inherited
coordinator context or evidence and with nothing added. The instruction names
the task ID and directs the worker to acquire it with `get_task`; do not add a
task ID separately. One task per worker. At most `max_parallel_workers` run at
once. Dispatch each ready task once: the server lists a task in `ready_tasks`
only once, so a task you do not dispatch now is not shown again until
`ingest_resume` or the offer timeout.

## isolation

By default, require host-enforced per-worker isolation to exactly the four
`paperclaw-task` tools (`get_task`, `read_task_lines`, `submit_task`, and
`renew_task_lease`). A prompt prohibition or read-only filesystem sandbox is
not tool isolation. Profiles alone are not proof that the host enforces them:
verify the effective tool surface at runtime before dispatching. A host tool
allowlist on the worker profile is: Claude Code
worker profiles (`.claude/agents/*.md`, `tools:`) restrict the worker to
exactly those four methods, and oh-my-pi profiles (`.omp/agents/*.md`,
`tools:`) are intended to, though that is not yet verified. Codex CLI does not
provide this isolation (observed on codex-cli 0.159.1): `enabled_tools` in
`.codex/agents/*.toml` filters only the `paperclaw-task` server's own tools,
while sub-agents inherit the parent's other MCP servers and built-in tools.

The only exception is a run whose responses report `isolation_waiver: true`.
The server grants it only for a prepared synthetic live-ingestion root
(`ingest(debug=True, isolation_waiver=True)`; see
`docs/LIVE_INGESTION_E2E.md`); request it only on a host that cannot enforce
the allowlist, such as Codex. For such a run the coordinator may dispatch
despite broader host tool visibility and records the observed isolation
availability with `record_run_event`; each worker instruction states the
waiver, and every worker must still use only the four task methods and its one
assigned task. If exact isolation is unavailable and the run has no waiver, do
not dispatch; record and report the host limitation, and preserve the run
(do not reset or replace it) so a capable host can `ingest_resume` it later.
Which host rules apply is decided by the host that actually runs the workers:
a Claude Code session that dispatches to Codex follows the Codex subsection
(waiver required), not the Claude Code one.

If any required task method is unavailable, or the task MCP is not routed to
this PaperClaw project and the task's specified run, do not attempt the task;
report the concrete capability problem so the coordinator can persist
`capability_unavailable`. Unsupported isolation (no waiver, host cannot enforce
the four-tool surface) is likewise reported as `capability_unavailable`.

## capability_preflight

Inspect the effective runtime profile/tool grants before dispatch. If isolation is unsupported or any required tool is missing, report capability_unavailable via ingest_continue; never substitute an unrestricted worker or read evidence in the coordinator.

## capability_preflight_waiver

Inspect the effective runtime profile/tool grants before dispatch and record the observed isolation availability with record_run_event. This run carries a server-verified isolation_waiver for a prepared synthetic root: it is authorized to dispatch to the returned worker_agent even when the host cannot enforce the four-tool allowlist. If any required task method is missing or the task MCP is not routed to this run, report capability_unavailable via ingest_continue; never substitute an unrestricted worker or read evidence in the coordinator. Workers must still use only get_task, read_task_lines, submit_task and renew_task_lease, and only their one assigned task.

## worker_input

Pass only that entry's worker_instruction string, with no inherited coordinator context or evidence.

## worker_outcomes

Each `worker_outcomes` entry contains only `task_id`, `outcome`, and
optionally `worker_id`. `outcome` describes the host worker lifecycle and must
be one of `completed`, `failed`, `interrupted`, `lost`,
`capability_unavailable`, or `task_unavailable`; it is not the raw task-server
status (`accepted` or `aborted`). Use `completed` when the worker returns its
final server outcome; the server independently determines task acceptance. Use
`task_unavailable` when a worker reports that `get_task` refused its task (for
example a duplicate dispatch of a task another worker already claimed); it is
recorded and changes nothing else.
Release on report: a report for a task that is still `running` frees its claim
at once, whatever the outcome (`completed`, `failed`, `interrupted`, `lost`).
You report a worker only after the host says it ended, so a task still running
means the worker stopped without submitting. The release counts as a used
attempt (`retry_required`, or `aborted` on the last attempt), the old claim
token becomes stale, the response lists `released_task_ids`, and the task is
offered again. `task_unavailable` and `capability_unavailable` never release a
claim. Report each worker once.
A claim whose lease expires with no submission (a silent worker nobody reported) also costs an attempt, so such a task ends `aborted` after repeated expiries.
A worker may decline instead of submitting (`cannot_complete`, or `not_a_paper`
on a structure task). A first `not_a_paper` retries with a fresh worker; a second
in a row excludes the revision (status `not_a_paper`): it leaves the run's task
list and completion counts and appears under `review` and `attention` with the
workers' reason. Tell the user; call `ingest_resume(run_id, reopen_revision=...)`
only if the user asks to process it anyway.
Report a missing required task method, a task MCP project/run routing
mismatch, or unsupported worker isolation as `capability_unavailable` through
`ingest_continue`. Forward
detailed messages separately through `record_run_event`; never attach
diagnostics or evidence to an outcome row.

## worker_outcomes_rule

Replace worker_outcomes with observed host statuses; database acceptance is authoritative, never a worker's completion claim.

## debug_events

When debugging, use `record_run_event(run_id, event, payload)` to forward
relevant host-visible coordinator/worker messages, dispatch failures,
interruptions, isolation availability, and concrete task MCP capability
blockers. PaperClaw cannot automatically capture host conversations; only
MCP-visible events and messages explicitly forwarded by the host can be
recorded. Keep debug evidence local and do not expose it to workers.

## host_debug

Only MCP requests/results/errors are captured automatically. Forward selected host messages, tool grants, dispatch attempts and worker outcomes explicitly with record_run_event.

## restart

When the user says to "restart ingestion with the test PDF" (or equivalent
clean-reset language), "restart" means starting from a new empty database and
running a new ingestion for the current PDF. Do not resume or reuse the prior
database, run ID, task state, or accepted artifacts. This explicit reset
request overrides the interruption-resume rule.

## failed_tasks

A task that fails, declines with cannot_complete, or runs out of attempts or lease
is accepted by the server in reduced form on the next ingest_continue or
ingest_resume; the revision gets a review comment `failed: <reason>` (listed under
`review[].comments`) and still reaches ready-to-finalize. Show these comments to
the user before finalizing. If PAPERCLAW_AUTO_FINALIZE is on, ready revisions are
finalized by the server and any failure is recorded as a comment.

## resume

After interruption, call `ingest_resume(run_id)` and execute its `next`; do not
start a replacement run, reset attempts, discard accepted artifacts, or steal
an unexpired worker lease. Resume reclaims only expired or legacy-unleased
claims and re-offers the run's unclaimed ready tasks, so dispatch every task
it lists in `ready_tasks`.

## dispatcher_stalled

The server dispatcher launches nothing. Report the digest's `dispatcher` reason to
the user; after it is fixed call `ingest_resume(run_id, dispatch="server")`.

## delegate_ready_tasks

Verify the named worker profile exists and its effective runtime tool surface is task-only. Dispatch each ready task once to its returned worker_agent, passing only that ready_tasks entry's worker_instruction string. Collect host outcomes and call ingest_continue.

## delegate_ready_tasks_waiver

Verify the named worker profile exists. This run carries a server-verified isolation_waiver, so it may be dispatched even when the host cannot restrict the worker's tool surface to the task tools; record the observed isolation availability with record_run_event. Dispatch each ready task once to its returned worker_agent, passing only that ready_tasks entry's worker_instruction string. Collect host outcomes and call ingest_continue.

## collect_ready_tasks

`ingest_status` only peeks: it never hands out tasks. Ready tasks exist that have not been handed to you yet. Call ingest_continue(run_id, []) to receive them, then dispatch each one.

## wait_for_workers

Live leases still own work. Wait for worker completion notifications, then report each finished worker with ingest_continue and dispatch what it returns. Tasks already handed out are not listed again, so an empty ready_tasks is normal while workers start. If the host session was interrupted or you lost track of dispatched workers, call ingest_resume; it re-offers unclaimed tasks and will not revoke live leases.

## wait_for_import

Nothing is ready and no worker holds a lease, but files are still queued or being converted in the background. Call ingest_continue(run_id, [], wait_seconds=90); it returns as soon as a new task is ready or imports change state, or after the timeout. Dispatch whatever it returns (each ready task once), and call it again while next.action is still wait_for_import. Do not treat the empty ready queue as completion.

## blocked

Read blockers and follow next.action. Resume reclaims only expired or legacy-unleased claims. Repair unavailable worker capability before resuming.

## resume_run

The run is blocked on work that resume can recover (expired or legacy-unleased claims, an unfinished inbox scan, or deferred matching). If a blocker reports an unavailable worker capability, repair that first (see repair_worker_capability). Then call ingest_resume(run_id) and execute its next; do not start a replacement run, reset attempts, or steal an unexpired lease.

## repair_worker_capability

A worker reported capability_unavailable. Repair the missing task method or the task MCP project/run routing (or the worker profile's tool grants), record the finding with record_run_event, then call ingest_resume(run_id). Never substitute an unrestricted worker or read evidence in the coordinator.

## operator_intervention

No automatic next step exists: nothing is ready, no lease is live, and nothing is recoverable. This is the concrete host blocker at which the ingest loop may stop. Report the blockers to the user and stop; do not reset tasks or start a replacement run.

## report_completed

Report that structure, bibliography, citations, citation contexts, source-grounded summaries, and reference matching were accepted and aggregated. Completion is ready-to-finalize, not corpus publication: `completed` does not mean database publication or finalization has occurred. Replies are trimmed (empty fields are omitted; `next.instruction` is sent in full only when `next.action` changed since the previous reply, otherwise follow the action you already have). `review` is an overview table `{cols, rows}`, one row per revision whose status, issues or comments changed since the previous reply (`ingest_resume`/`ingest_status` list all once): revision_id, status, title (<=60 chars), issue counts by resolution, probable-match count, self_match target, needs_review reason; plus `review_unchanged: <n>`. Ask for details only when you want them: `review_detail(revision_id[, task_id, code])` returns the issues grouped by (task_id, code) with merged units as ranges (`L267-L299, L301`), the matches and the comments; `full_review=true` returns every revision in that detailed form. Revisions held by auto-finalize carry a `needs_review` reason in the overview row (comment `needs_review: self_match <target>`, `needs_review: probable_match` or `needs_review: duplicate`); they stay ready_to_finalize and must be finalized manually (a self match to any existing publication, owned or legacy, is a duplicate: finalize needs `on_duplicate='skip'` or `'separate'`). Before any finalize_revision, call `review_detail` for that revision and show the user its issues: per paper, the issues that were confirmed by a worker, accepted by the server, skipped, or lost when retries ran out (confirmed concerns, server-accepted gaps, skipped stages, and work lost when retries ran out).

## terminal_completed

Structure, bibliography, citations, citation contexts, and source-grounded summaries were aggregated; ready to finalize, with warnings when reported.

## terminal_empty

Inbox scan completed with no new work in this run; other unfinished runs may exist.

## terminal_incomplete

Not complete: required structure, bibliography, citation, context, or summary work remains.

## select_run_to_resume

Unfinished runs exist. If the user named a run, or exactly one run is unfinished, call ingest_resume(run_id) for it. If several runs are unfinished and the user named none, ask the user which to resume. Starting a new run with ingest is allowed while an older run still has open tasks (one stuck paper must not block new work); resume an older run with ingest_resume(run_id) when the user wants it finished. Use a clean database only when the user asked for a restart.

## ingest_new_work

No unfinished runs. Call ingest to import new inbox work. The inbox also takes LaTeX sources (.tex, .tar.gz, .tgz; converted offline). Only when the user explicitly asks to get arXiv papers, call arxiv_fetch(ids) (asks permission each time; never otherwise), then ingest.

## retry_required

The worker keeps its claim_token (no get_task), inspects diagnostics, and resubmits only unresolved markup fragments, or one complete corrected JSON object for a structured task. Valid markup fragments are retained by the server. When the response is confirmable, the worker may instead resubmit unchanged with confirm=true to stand by it.

## stale_claim

Stop using the old token. A coordinator resumes expired or interrupted work; a worker may then call get_task(task_id). Never bypass fencing.

## remove_publication

Only when the user asks to remove a publication finalized by mistake (for example a duplicate). It is destructive: call `remove_publication(publication_id, reason)` with the default `dry_run=true` first, show the user the per-table counts and the inbound links, get explicit approval (optionally choose `repoint_to` for the inbound links), then call again with `dry_run=false`. A backup path is returned.

## steps

Server-mode replies use these step numbers (the server derives a paper's step
as the lowest step that still has an unaccepted task):

| step | name | stages |
| --- | --- | --- |
| 1 | import | no task yet |
| 2 | structure | structure |
| 3 | bibliography | bibliography (index, enrich) |
| 4 | citations | citations |
| 5 | enrichment | citation_contexts, summaries |
| 6 | matching | matching (also: all tasks accepted, not yet ready) |
| 7 | finalize | ready to finalize |
| 8 | identity | identity_review (maintenance run only) |

`fm` is a side step: front_matter runs in parallel and defines the step only
when it is the only open task. `other` is an unknown stage kind: new stages must
be added to `STEPS`/`STAGE_STEP` in `dispatch.py` and to this table. Papers in a
terminal status read `done`, `held` (needs a decision), `excluded` (not a
paper) or `failed`.

Reply lines: line 1 is `<accepted>/<total> tasks · <n> workers` (live worker processes), then ` · ` and step
changes (`p1→3 p4→6`, `p2 done`, `+N more` when capped). `pN = <file name>`
introduces a paper once (handles `p1..pN` match `ingest_status`). Actionable
lines appear once: `pN decide: <reason> (<revision id>)`,
`pN failed at <step>: <reason> (<revision id>)`, `blocked: ...`,
`stalled: ...`, `note: ...`; `blocked:` lines read `blocked: <code>[: <error>]`, one per line. A paper's step can move back when an earlier task is reopened. The last line is `next: <action>`:
`poll`, `decide`, `done`, `nothing_to_do` or `dispatcher_stalled`.

## host_dispatch

Host-specific dispatch rules. Use the subsection for the host you run on.

### Server dispatch (default when the `claude` CLI is found)

- `ingest` and `ingest_resume` take `dispatch="server"|"host"`. In server mode
  the coordinator MCP server launches and supervises headless `claude -p`
  workers itself (profile model/effort from `.claude/agents/`, concurrency
  `PAPERCLAW_MAX_WORKERS`, a worker without progress is killed and its task
  re-offered after min(`PAPERCLAW_WORKER_STALL_MAX`, base +
  `PAPERCLAW_WORKER_STALL_PER_LINE` × task lines), base
  `PAPERCLAW_WORKER_STALL_SECONDS`, default 180 s + 0.2 s/line, at most 900 s). Do NOT dispatch
  workers and never use the Agent tool for tasks; `ready_tasks` is empty.
- The run's mode is persisted. `ingest_resume(run_id, dispatch="host")` switches the
  run to host dispatch and stops the server dispatcher for it; `dispatch="server"`
  switches back; omitted keeps the mode. Never mix: one mode per run.
- `next: dispatcher_stalled` (a `stalled: <reason>` line gives the reason:
  claude binary missing, thread dead, last launch error): tell the user, do not
  dispatch Agent workers on a server run; fix and resume, or switch to host.
- Poll `ingest_continue(run_id, [], wait_seconds=90)`. The reply is short text
  (grammar in `## steps`). It returns early only when you must act: `next:` is
  `decide`, `done`, `nothing_to_do` or `dispatcher_stalled`, or there is a
  `needs_review` item, a new blocker or a revision failure (also the first call
  of a run). Otherwise it returns after about 90 s with a heartbeat: the header
  line plus `next: poll`. On a heartbeat call `ingest_continue(run_id, [], wait_seconds=90)`
  again at once and write no text. Narrate to the user only on actionable
  replies, briefly, using the paper names from the legend. On `decide`: for each
  `pN decide:` line use `review_detail(<rev id>)`, show the user, and
  `finalize_revision` only with approval, then poll again. On `failed`: report it
  to the user (reason, paper name), then keep polling. On `done`: summarize.
  `ingest_status(run_id)` gives the full snapshot in the same words and does not
  consume anything.
- A server worker that hangs (holds its lease, no progress) can be killed on any
  server run: `run_control(run_id, "kill_task", task_id=..., then="retry")` (one
  attempt is counted, the task is re-offered). On a non-autopilot run that is the
  only `run_control` action; holds and discards need an autopilot run.
- Auto-finalize publishes ready revisions; self matches, probable matches and
  duplicates are held as `needs_review`.
- The Agent-tool rules below apply only with `dispatch="host"` (debugging).

### Claude Code

- For each `ready_tasks[]` entry, call the Agent tool with `subagent_type` set
  to the entry's `worker_agent` (`paperclaw-worker-mini`,
  `paperclaw-worker-standard` or `paperclaw-worker-strong`) and `prompt` set to its exact
  `worker_instruction`, with nothing added. Independent ready tasks may be
  dispatched in one message.
- Workers are the mini/standard workers. By default they run as those Claude
  agent types. When the user asks for it, they may instead run on Codex
  (`gpt-6-luna`, matching `.codex/agents/paperclaw-worker-*.toml`) through the
  `mcp__codex__codex` tool, again with the exact `worker_instruction` as the
  prompt and nothing added. Never use `fork`, `general-purpose`, or another
  agent type, and never launch workers through Bash or `claude -p`.
- The worker definitions in `.claude/agents/` allow exactly the four task
  tools, reuse the session's shared `paperclaw-task` server (same root as the
  coordinator), and set `omitClaudeMd` so workers do not inherit coordinator
  instructions. That `tools:` allowlist is the host-enforced isolation required
  above, so Claude Code worker runs never request `isolation_waiver`. If a
  worker type is missing or its tool list differs, do not dispatch; report
  `capability_unavailable` and record the event.
- Codex workers do not get that isolation, so dispatch to Codex only on a run
  that reports `isolation_waiver: true`, and record the observed isolation with
  `record_run_event`. Use the Codex thread ID as `worker_id`.
- Wait for each worker's completion notification instead of polling, then
  report it through `ingest_continue(run_id, worker_outcomes)`: `failed` when
  the Agent call errored, `interrupted` when it was stopped,
  `capability_unavailable` when the worker reported a missing task method or a
  project/run routing mismatch. Set `worker_id` to the Agent call's own agent
  ID, not the agent type name, so outcomes stay distinguishable. Forward worker
  messages with `record_run_event`.
- An isolation preflight that only read `.claude/agents/*.md` is
  config-verified, not runtime-observed; say so in the `record_run_event`
  payload.
- The coordinator session also sees the `paperclaw-task` tools through the
  shared server (as `mcp__paperclaw-task__*`). Never call them from the
  coordinator.
- Autopilot waiter: run `next.waiter_command` with Bash `run_in_background`;
  Claude Code wakes the session when it exits. Restart it with the new cursor
  after each wake (see `## Autopilot runs`).

### Codex

- Codex CLI does not enforce the four-tool isolation (`enabled_tools` filters
  only the `paperclaw-task` server's own tools; sub-agents inherit the parent's
  other MCP servers and built-in tools). Dispatch only on a run that reports
  `isolation_waiver: true` (`ingest(debug=True, isolation_waiver=True)` on a
  prepared synthetic root), and record the observed isolation availability with
  `record_run_event`.
- Dispatch each ready task to the Codex agent matching `worker_agent`
  (`.codex/agents/paperclaw-worker-*.toml`) with the exact `worker_instruction`
  and nothing added. Use the Codex thread ID as `worker_id`.
- Report outcomes through `ingest_continue` as described in `worker_outcomes`.

### oh-my-pi

- Worker profiles in `.omp/agents/*.md` carry a `tools:` allowlist of the four
  task tools; that isolation is intended but not yet verified, so verify the
  effective tool grants at runtime and record what you observed with
  `record_run_event`.
- If the runtime check fails or cannot be done, apply the isolation rules
  above: dispatch only on a run that reports `isolation_waiver: true`;
  otherwise do not dispatch, and report `capability_unavailable`.
- Dispatch each ready task to the agent named by `worker_agent` with the exact
  `worker_instruction` and nothing added; report outcomes through
  `ingest_continue` as described in `worker_outcomes`.

Keep narration short: report workers in batches and give the user one report at the end or when a decision is needed.

## Autopilot runs

Only when the user asked for an unattended run. The server runs the batch and
holds what it cannot settle; the waiter is the only thing you wait on.

1. Start with a policy: `ingest(..., autopilot={...})` or
   `identity_review(dry_run=False, autopilot={...})`. Set `auto_finalize`
   explicitly; it defaults to false and publishes to the corpus when true.
2. Start the waiter, `next.waiter_command`, in the background so the host wakes
   you when it exits; see `## host_dispatch` for your host. It is a zero-token
   wait over the run's event file. Without such a wake, check in with
   `run_status` at a human pace instead.
3. The server dispatches the workers. Do not dispatch Agent workers, and do not
   poll `ingest_continue` as a heartbeat in an autopilot run.
4. On wake, read the blocks. Each block gives the event, what happened, the run
   line, where to look and the options. Act on them:
   - `run_resolve(escalation_id, action, note)` with retry, retry_strong,
     skip_revision, resume_run, pause_run, stop_run or set_policy (retry also
     re-attempts an auto_finalize_failed hold; `set_policy` with `max_workers`,
     an integer >= 1, applies at the next tick and never kills running workers);
     `escalation_id` may be the run_id for pause_run, resume_run, stop_run and
     set_policy (no open escalation needed). Before an `/mcp` reconnect during a
     run: pause_run, wait for in-flight 0, reconnect, run_status, resume_run;
   - `review_detail(revision_id)` for the detail behind a hold;
   - `run_control(run_id, "kill_task", task_id=..., then="retry"|"hold")` kills a
     worker the server runs (one attempt is counted);
   - `run_control(run_id, "hold_revision", revision_id=..., kill=false)` keeps a
     revision from being offered; `"release_revision"` undoes it;
   - `run_control(run_id, "discard_revision", revision_id=...)` retires an
     UNFINISHED revision of a stopped run (status removed, open tasks aborted,
     rows kept), so `legacy_rerun` can start that publication afresh; only when
     the user asks;
   - `run_rerun_stage(run_id, revision_id, stage, strong=false)` re-runs a stage
     and supersedes the revision; it spends tokens and asks permission, so use it
     only on the user's request; after it on a run that already reported `done`,
     restart the waiter (the run reports again);
   - `finalize_revision(revision_id)` only when the user approves; it asks
     permission each time.
5. Restart the waiter with the `next:` command the block output printed; its
   `--since` is the new cursor.
6. A `done` block carries the aggregated report. Summarize it for the user and
   point at the run's `report.md` for the per-paper table. An
   `awaiting_finalize` hold (run is not done): ask the user for
   `run_authorize_finalize`, then restart the waiter; never restart it after `done`.
7. `run_status(run_id)` is the check-in at any time. It is short and does not
   consume anything.
8. A `STALE` block means the server stopped ticking. The run state is kept in
   the database. Fall back: `ingest_status(run_id)`, then `ingest_continue` or
   host dispatch, as in `## host_dispatch`. Tell the user which fallback you took.
9. Held revisions stay held until resolved; a hold never discards work.

## identity review

A maintenance run re-verifies suspected duplicate publications; it is never
finalized and the corpus changes only on apply. Only on the user's request:

1. `identity_review()` (dry run) reports bands and queues; show it.
2. `identity_review(dry_run=false)` starts the run; poll it like an ingest run
   (`ingest_continue`) until `done`.
3. `review_detail(<run id>, view="identity")` lists the human queue; ask the
   user, then `identity_review_decide(pair_id, decision, confidence|reason)`.
4. `identity_review_apply(run_id)` (asks each time; refuses while llm pairs are
   undecided) writes one undoable batch; `identity_review_undo(batch_id)` reverts it.

## legacy re-run (step 5b)

`legacy_rerun(publication_ids|limit, autopilot=true, dispatch)` (asks each
time; spends tokens) re-runs the pipeline on legacy publications' texts. Each
text becomes a new revision of its existing `legacy_pub_*` (no new paper); the
batch runs as one autopilot run, so follow the autopilot section (waiter,
holds, `run_authorize_finalize`). Finalize switches the publication to the new
revision; a duplicate with another publication holds the revision. 
`legacy_rerun_undo(publication_ids)` (asks each time) switches pubs back to
their legacy revision; nothing is deleted.

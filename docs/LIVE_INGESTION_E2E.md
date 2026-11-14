# Live ingestion E2E with a synthetic Markdown source

This fixture exercises the production-equivalent downstream ingestion and
host-orchestrated worker path from canonical Markdown source lines. The source
is defined in
[`fixtures/live_ingestion_e2e/source.md`](../fixtures/live_ingestion_e2e/source.md).
It includes nested headings, repeated author-year citations, a multi-reference
citation, descriptive claims with explicit denominators and limitations, and a
References section with two entries. Compare the accepted result with
[`expected_semantics.json`](../fixtures/live_ingestion_e2e/expected_semantics.json).
Citation expectations use named sections and unique literal fragments from
`source.md`, not line numbers that might be mistaken for PDF extraction lines.
When matching these anchors against extracted or published text, normalize
whitespace first because normalization can change line breaks.

The full worker path can run on any host the repository ships worker profiles
for: Codex, oh-my-pi, or Claude Code. The profiles, MCP registrations, the
isolation waiver, and the preparation and sidecar tooling below are implemented
and covered by checked-in file, configuration, and service tests. One live run
has been performed, on Claude Code (2026-09-29, run `run_Ov1Vn6CW22dw`, the
sonnet worker profiles dispatched through the Agent tool): it reached
`completed` with 6 of 6 tasks accepted, was not finalized, and its result has
not been compared with `expected_semantics.json`. It is verified only for those
points, and it predates the isolation waiver and its content binding and the
2026-09-30 profile-prompt, task-prompt, and retry-diagnostic changes. It needed
exactly two retries (bibliography index: a repeated `</pc-bibliography>`;
citation contexts: `pc-cite` tags in the context text) and one
`invalid_line_range` read; the diagnostics and prompts now target those cases
(see "Retry diagnostics" below), but no live run has exercised them. No Codex or
oh-my-pi run has been performed, so their first live run is also the first
verification of their path.

The hosts differ on isolation, and the rest of this guide follows that.
Claude Code's `tools:` allowlist is the only shipped host restriction documented
to confine a worker to the four task tools. Codex cannot provide that isolation:
`enabled_tools` in `.codex/agents/*.toml` filters only the `paperclaw-task`
server's own tools, sub-agents inherit the parent's other MCP servers and
built-in tools, and no per-profile key removes built-ins (recorded in
`src/paperclaw_mcp/prompts/coordinator.md`). oh-my-pi's `tools:` list is intended as an allowlist but has not
been verified. A Codex run of this fixture therefore starts with
`ingest(debug=True, isolation_waiver=True)`, which the server accepts only for a
root prepared as described next whose inbox still holds only the fixture.

## Prepare a fresh isolated project root

From the repository root, run:

```sh
UV_CACHE_DIR=/tmp/paperclaw-uv-cache uv run python scripts/prepare_live_ingestion_e2e.py
```

Choose a writable temporary path for `UV_CACHE_DIR` if `/tmp` is not writable
on the host.

By default, the script creates a uniquely named directory under the ignored,
persistent `.paperclaw/live_ingestion_e2e/` directory in the repository. It
does not remove that root on exit, and every invocation creates a new root, so
the synthetic run database and debug trace remain available after temporary
directory cleanup. It refuses to reuse a supplied `--root`. Its `inbox/`
contains only `lantern-network-synthetic.md`, copied byte-for-byte from the
canonical fixture; workflow data and the corpus database are under that new
root. It prints a JSON summary with the absolute paths, a `synthetic_root_marker`
field naming the marker file described below, and an `environment` object
holding the two environment variables. Save the printed root for the full run. Do not point either MCP server at the normal project data directory.
Keep prior roots intact when preparing a new run.

Every prepared root also holds `.paperclaw-synthetic-root.json` at its top
level, with `kind` (`paperclaw_live_ingestion_e2e`), `fixture_sha256` (the
SHA-256 of the staged inbox file, which is the `SYNTHETIC_FIXTURE_SHA256`
constant in `src/paperclaw_mcp/synthetic.py`), and `created_at` (a UTC
timestamp). The script fails before writing the marker if the staged inbox does
not match that hash. The waiver is bound to the fixture's content, not to the
marker alone: the coordinator accepts `ingest(isolation_waiver=True)` only when
the project root it serves has a marker whose `kind` matches and whose
`fixture_sha256` equals the constant, and the inbox holds only files with exactly
the fixture's bytes (at least one; identical duplicate copies are tolerated). A
missing or invalid marker raises a `ValidationError` naming the marker file; a
bad inbox raises one naming the offending entry (a subdirectory, symlink, hidden,
extra, different, modified, or oversized file, or an empty or missing inbox).
Both checks run before a run is created, so a refusal creates no run, source, or
artifact. The
inbox rule is checked again at the start of every scan of a waiver run and per
file at import, so putting another file into a prepared root later (a real paper
included) makes the waiver run fail rather than import it. The marker itself is
a plain file anyone can write and authorizes nothing on its own. The script also
prints a reminder on stderr that hosts which cannot enforce per-worker tool
isolation (for example Codex) must start the root's run with
`ingest(debug=True, isolation_waiver=True)`. Keep the inbox as prepared. A root
prepared by an earlier version of the script has no marker and cannot take the
waiver; prepare a new one.

The live worker path does not convert this Markdown to PDF. The inbox scan
accepts `.md` and `.txt` files as well as `.pdf`. The bytes must be valid UTF-8;
a single leading byte-order mark is dropped from `raw.txt` and `normalized.txt`,
and CRLF and CR line endings become LF there. Invalid UTF-8 and an empty,
whitespace-only, or BOM-only file are rejected. A rejected file aborts the whole
scan: `ingest()` raises, the run is left blocked, nothing is imported from that
file, files sorted after it are not reached, and every later `ingest()` fails
the same way until the file leaves the inbox or is corrected. The revision
records extractor `UTF-8 text` version `1` with page count 0. The original bytes
are kept as `source.md` beside `raw.txt` and `normalized.txt` in the revision's
artifact directory. PDF extraction (Docling) is a separate intake path and is
not tested by this preparation command.

## Run on a capable host (Codex, oh-my-pi, or Claude Code)

A capable host can route the MCP servers to the isolated root and dispatch each
ready task to the named `worker_agent`. By default it must also enforce a
per-worker allowlist of exactly the four task tools; Codex cannot, so a Codex
run relies on the isolation waiver instead. The repository ships configuration
for all three hosts:

| | Codex | oh-my-pi | Claude Code |
|---|---|---|---|
| Session MCP registration | `.codex/config.toml`: coordinator and task | `.omp/mcp.json`: coordinator and task, no `env` | `.mcp.json`: coordinator, task, and query, each forwarding root and corpus env (and, for coordinator and task, the debug and lease env); `.claude/settings.json` enables them |
| Worker profiles | `.codex/agents/*.toml` | `.omp/agents/*.md` | `.claude/agents/*.md` |
| Profile tool restriction | `enabled_tools` on the profile's own `paperclaw-task` entry. It filters only that server's tools, so it is not isolation: sub-agents inherit the parent's other MCP servers and built-ins | `tools:` list of the four task tools; intended as an allowlist, unverified | `tools:` list of the four task tools (an exact allowlist per Claude Code) plus `mcpServers: - paperclaw-task` |
| Isolation waiver | required: `ingest(debug=True, isolation_waiver=True)` | only if the allowlist cannot be confirmed (step 2) | never requested (`coordinator.md`, Claude Code subsection) |
| Worker model | `gpt-6-luna` | `openai-codex/gpt-6-luna` | `haiku` |
| Live run | none performed | none performed | one (2026-09-29), completed, not finalized |

Every host defines `paperclaw-worker-mini` (returned for structure,
bibliography, and citations tasks), `paperclaw-worker-standard` (returned for
citation-context and summary tasks): the only two names the server returns as
`worker_agent`, so six profiles in all. Each profile's prompt body is the same
on all three hosts, and `tests/test_host_profiles.py` fails if a host defines a
profile the server cannot return.

1. Set the printed `PAPERCLAW_PROJECT_ROOT` and
   `PAPERCLAW_CORPUS_DATABASE` in the MCP process environment before starting
   `paperclaw-coordinator` and `paperclaw-task`. Both use the isolated project
   root; the coordinator's corpus path points inside that root. Codex also
   needs `UV_CACHE_DIR` set to a writable temporary cache path for both MCP
   processes (the Codex sandbox needs a writable cache); Claude Code does not.
   Verify the active server processes received those values before starting;
   changing a shell environment after they have started does not change their
   configuration. Only the Claude Code registration includes `paperclaw-query`;
   it is needed only for the optional post-finalization readback described
   below.
   - Codex: put the variables in the `env` tables of the coordinator and task
     entries in `.codex/config.toml` (checked in with only `UV_CACHE_DIR`),
     restart Codex, and revert the edit afterwards so the checked-in config
     keeps pointing at the default root. Each `.codex/agents/*.toml` also
     declares its own `paperclaw-task` entry; keep its `env` identical to the
     session entry (`tests/test_host_profiles.py` compares them) so workers and
     coordinator resolve the same root.
   - oh-my-pi: `.omp/mcp.json` registers coordinator and task without `env`.
     Supply the variables to both entries through oh-my-pi's MCP server
     environment mechanism and restart the session; how oh-my-pi forwards that
     environment has not been checked for this repository. Its worker profiles
     define no server and use the session's servers.
   - Claude Code: see the Claude Code subsection below.
2. Settle worker isolation before dispatching. A prompt instruction or a
   read-only filesystem sandbox does not enforce the tool restriction. In every
   case, stop if a profile is missing, and never replace the restricted worker
   with a broader agent or shell-launched process.
   - Claude Code: confirm the two agent types are listed with exactly the four
     `paperclaw-task` tools (see the Claude Code subsection). Run without a
     waiver.
   - oh-my-pi: confirm that the host loads each profile with exactly the four
     `mcp__paperclaw-task__*` tools. The `tools:` list is intended as an
     allowlist, but that has not been verified for this repository. If it is
     confirmed, run without a waiver. If it cannot be confirmed, either use the
     waiver as for Codex (`coordinator.md` permits it on a host that cannot enforce
     the allowlist) or stop and preserve the prepared root for a host that can.
   - Codex: there is no allowlist to confirm. `enabled_tools` on the profile's
     `paperclaw-task` entry filters only that server's tools, while the worker
     inherits the parent's other MCP servers (such as the coordinator) and
     built-in tools, and no profile key removes built-ins. Use the waiver
     (step 3); without it `coordinator.md` requires that no task is dispatched. The
     server grants the waiver only for a root prepared as above whose inbox
     still holds only the fixture.
3. Call `paperclaw-coordinator.ingest(debug=True)`; for Codex, and for oh-my-pi
   when using the waiver, call `ingest(debug=True, isolation_waiver=True)`
   instead. If the server raises a `ValidationError` naming
   `.paperclaw-synthetic-root.json`, the MCP server is not routed to a root
   prepared by the current script (check `PAPERCLAW_PROJECT_ROOT`, or prepare a
   new root). If it says the inbox does not hold only the synthetic fixture and
   names an entry, that root's inbox was changed after preparation: restore it
   to the single prepared file, or prepare a new root. A waiver run whose scan
   is interrupted and rescanned by `ingest_resume` re-checks the inbox the same
   way; on a violation it raises, stays `blocked`, and imports nothing until the
   inbox is fixture-only again. A waiver run reports `isolation_waiver: true` in its snapshot and
   in `next.dispatch_policy` (where `task_only_tool_surface_required` is false),
   and every `worker_instruction` ends with "This run is authorized to proceed
   despite broader host tool visibility; use only get_task, read_task_lines,
   submit_task and renew_task_lease, and only this task." Its `next.instruction` asks the
   coordinator to record the observed isolation availability with
   `record_run_event`; do so, naming what the host actually exposes to workers.
   A waiver only lifts the dispatch blocker: workers must still use just the four
   task methods and their one task, which on a waiver run nothing but the
   instruction enforces. Use it only on this synthetic root. Keep the returned
   `run_id` and follow its returned `next.instruction` and the
   `coordinator_instructions` (the protocol served from `coordinator.md`).
   `ingest` returns at once: files convert one by one in the background
   (`imports` counts queued, converting, imported, failed) and each paper's task
   becomes ready as soon as it is converted. Dispatch every returned
   `ready_tasks[]` entry to its returned `worker_agent` through the host's
   named-agent mechanism, passing only that entry's exact `worker_instruction`
   string (the waiver sentence included). The instruction already names the run
   ID and the task ID. Do not add task IDs, source text, expected answers, or
   coordinator evidence around it.
   Each task is listed once; an empty `ready_tasks` after dispatch is normal
   (`task_counts.offered_unclaimed` counts tasks handed out and not yet claimed).
   After losing track of workers, `ingest_resume` re-offers unclaimed tasks.
   A worker that ends without submitting is freed by its `ingest_continue`
   report (`released_task_ids`; counted as an attempt). Workers may decline via
   `submit_task(decline=...)`: two `not_a_paper` declines exclude the revision
   (shown under `review`/`attention`; `ingest_resume(run_id, reopen_revision=...)`
   only if the user asks). Renewals stop at `PAPERCLAW_MAX_ATTEMPT_SECONDS` (3600).
4. Wait for each worker's final server outcome. Report host worker lifecycle
   only through `ingest_continue(run_id, worker_outcomes)`, reporting each
   worker alone as soon as it finishes and dispatching what comes back. When
   `next.action` is `wait_for_import` (nothing ready, no worker running, imports
   pending), call `ingest_continue(run_id, [], wait_seconds=90)` until tasks
   appear. Each outcome row
   contains `task_id`, `outcome`, and optionally `worker_id`; use
   `completed`, `failed`, `interrupted`, `lost`, or `capability_unavailable`.
   The `outcome` describes the worker lifecycle, not the task server's
   `accepted`/`aborted` status. Follow every returned `next`, including waits,
   retries, and subsequent ready tasks, until the server reports a terminal
   result or a concrete host blocker. An empty ready queue by itself is not
   completion.
5. Forward relevant dispatch failures, worker messages, interruptions, and
   isolation blockers with `record_run_event(run_id, event, payload)`. Debug
   traces contain only events explicitly forwarded by the host. Keep source
   evidence and coordinator diagnostics out of worker instructions.
6. For a host interruption, call `ingest_resume(run_id)` and execute its
   returned `next`; do not start another run, clear state, reset attempts, or
   take over a worker lease that has not expired. For a blocked dispatch,
   report `capability_unavailable` through `ingest_continue` and record details
   with `record_run_event`.

### Retry diagnostics

A rejected submission returns `retry_required` (codes unchanged) with
worker-facing diagnostics, and a worker retries only from them:

- `marker_not_allowed_*` (bibliography index and enrichment, citations,
  structure) names the line and each offending marker (`offending_markers`), for
  example a `</pc-bibliography>` the worker repeated from the source.
- `source_evidence_mismatch` for citation contexts and summaries lists every
  failing line or evidence block at once, each with `expected_text` (the source
  line with its `pc-*` tags stripped), and says to remove all `pc-*` tags and any
  `[L#]` prefix.
- Structured (JSON) retries say to resubmit one complete corrected object.
- A `read_task_lines` call must fit inside ONE allowed range (at most 200
  lines); otherwise `invalid_line_range` explains the rule, and `get_task` states
  it in `instructions` for a task with several ranges.

The task prompts (`citation_contexts.md`, `bibliography_index.md`,
`bibliography_enrich.md`, `citations.md`, `summaries.md`) carry the same rules.
These are implemented and covered by checked-in tests, and not yet observed on a
live run. When checking a run, note whether these retries recur and whether the
diagnostics were enough for the worker to correct them in one resubmission.

### Claude Code

`CLAUDE.md` maps tool names onto Claude Code, and the coordinator protocol
served by `ingest` (`coordinator.md`) carries the Claude Code dispatch rules; this
subsection applies them to the isolated root.

By default (`claude` CLI on PATH, or `PAPERCLAW_CLAUDE_BIN`) `ingest` uses
`dispatch="server"`: the coordinator MCP launches headless `claude -p` workers
itself (`PAPERCLAW_MAX_WORKERS`, default 50; an autopilot run's `max_workers` (integer >= 1, no cap) can be changed during the run with `run_resolve(action="set_policy", policy={"max_workers": N})` and applies at the next tick: raising starts more workers, lowering never kills running ones; stalled-worker watchdog
Run-level actions (`pause_run`, `resume_run`, `stop_run`, `set_policy`) accept `escalation_id = <run_id>` and need no open escalation; `pause_run` lets running workers finish. Before an `/mcp` reconnect during a run: `pause_run`, wait for in-flight 0, reconnect, `run_status`, `resume_run`.
`PAPERCLAW_WORKER_STALL_SECONDS`, default 180; logs in
`<ROOT>/data/debug/<run_id>/<task_id>.jsonl`) and `ingest_continue` returns
short text replies (header with task counts and step changes such as `p1→3`, actionable lines, last line `next: <action>`; a heartbeat when nothing needs the coordinator; step table in `coordinator.md` `## steps`), so steps below that dispatch workers by hand apply only with
`ingest(dispatch="host")`. Leases are short (`PAPERCLAW_LEASE_SECONDS`, 300)
and renewed by every worker call; `.mcp.json` sets `PAPERCLAW_AUTO_FINALIZE=1`
for the coordinator.

PDF conversion (docling) runs in a child process with a hard timeout:
T = min(`PAPERCLAW_PDF_TIMEOUT_MAX` 1800, `PAPERCLAW_PDF_TIMEOUT_BASE` 120 +
`PAPERCLAW_PDF_TIMEOUT_PER_PAGE` 5 × pages) seconds; 600 s when the page count
can't be read. On a timeout or a docling status other than SUCCESS the import
fails (`ingest_status` blocker `import_failed`) and the next file continues.
`PAPERCLAW_PDF_CONVERT_CMD` and `PAPERCLAW_PDF_PAGES_CMD` are test hooks that
replace the child commands. docling may contact huggingface.co on first use if
its models are not cached yet.

1. Start a new Claude Code session from the repository root, so `.mcp.json`,
   `.claude/settings.json`, `.claude/agents/`, and `CLAUDE.md` load, with the
   printed values in its environment:

   ```sh
   PAPERCLAW_PROJECT_ROOT=<ROOT> \
   PAPERCLAW_CORPUS_DATABASE=<ROOT>/data/corpus.duckdb \
   claude
   ```

   `.mcp.json` forwards these variables to all three servers, and the servers
   read them only when the session starts, so a session already running against
   another root must be restarted this way. Set both `PAPERCLAW_*` variables:
   a stale `PAPERCLAW_CORPUS_DATABASE` in the launching environment would
   otherwise override the corpus path derived from the root. `.mcp.json` does
   not set `UV_CACHE_DIR`, so uv uses its default cache (or a `UV_CACHE_DIR`
   already exported in the launching environment); a blank value for any
   `PAPERCLAW_*` variable counts as unset.
2. Approve the project MCP servers if Claude Code still asks
   (`.claude/settings.json` already lists all three under
   `enabledMcpjsonServers`), then check `/mcp` for `paperclaw-coordinator`,
   `paperclaw-task`, and `paperclaw-query`. A fresh root has no persisted runs,
   so `ingest_status()` without a run ID should return an empty
   `unfinished_runs` list and `completed_run_count` 0; anything else means the
   session is not using the isolated root.
3. Isolation is the `tools:` allowlist in `.claude/agents/paperclaw-worker-*.md`:
   exactly the four `mcp__paperclaw-task__*` tools. The profiles also set `mcpServers: - paperclaw-task` (the session's
   shared task server, so the worker uses the same root as the coordinator),
   `permissionMode: dontAsk` (anything not pre-allowed is denied), and
   `omitClaudeMd: true` (workers do not inherit coordinator instructions).
   `.claude/settings.json` pre-allows the four task tools so workers are not
   stopped by permission prompts. Check that the two agent types are listed
   with exactly those tools (for example in `/agents`); otherwise do not
   dispatch. Claude Code runs never request `isolation_waiver` (`coordinator.md`), so
   the run's snapshot should report `isolation_waiver: false`; nothing in
   `.claude/settings.json` prevents the request, so check it.
4. Ask the session to ingest. It follows the `coordinator_instructions` that `ingest` returns: `ingest(debug=True)`,
   then for each `ready_tasks[]` entry an Agent call with `subagent_type` set to
   the entry's `worker_agent` and `prompt` set to its exact `worker_instruction`.
   Independent ready tasks may go out in one message. Do not use `fork`,
   `general-purpose`, Bash, or `claude -p` as workers.
5. The coordinator session also sees the `paperclaw-task` tools through the
   shared server and must never call them. `.claude/settings.json` pre-allows
   every coordinator tool except `finalize_revision`, which asks each time.

## Debug the coordinator through a fresh MCP sidecar

To load current editable coordinator code without restarting the MCP process
registered in the host, prepare a fresh root as above and run one of:

```sh
UV_CACHE_DIR=/tmp/paperclaw-uv-cache uv run python scripts/debug_mcp_sidecar.py --root /tmp/paperclaw-live-ingestion-e2e-...
UV_CACHE_DIR=/tmp/paperclaw-uv-cache uv run python scripts/debug_mcp_sidecar.py --root /tmp/paperclaw-live-ingestion-e2e-... --ingest
```

On macOS, `/tmp` resolves to `/private/tmp`; the sidecar accepts roots under
that path as well as roots under the host's `tempfile` directory.

Each invocation launches and tears down a new `paperclaw-coordinator` stdio
process through the MCP Python SDK. The default probe lists coordinator tools
and calls `ingest_status`; `--ingest` starts `ingest(debug=True)` (never with
`isolation_waiver`, so its run is an ordinary run even on a marked root), prints
the returned `run_id` and ready worker instructions, then reports
`capability_unavailable` for every ready task because this sidecar dispatches
no workers. It follows that continuation only far enough to confirm the
server's concrete worker-capability blocker. It never claims a task or calls
any `paperclaw-task` tool. `--ingest` leaves a real blocked run in that root's
database and imports the inbox source (later scans skip it by SHA-256), so
prepare a separate root for the worker run above.

The sidecar accepts only a root under the host temporary directory, `/tmp`, or
the dedicated persistent `.paperclaw/live_ingestion_e2e/` directory created by
`prepare_live_ingestion_e2e.py`. It checks that the inbox contains exactly the
canonical synthetic Markdown fixture and pins the corpus database inside that
root. It refuses the repository root and repository default corpus path. Keep
the generated root if you need to inspect its debug trace or run database.
This sidecar loads current editable code in its own process; it cannot hot-swap
tools already registered in the current host session and cannot establish
host-enforced per-worker isolation or run real workers. Use a capable host
(Codex, oh-my-pi, or Claude Code) for the full worker E2E above.

## Check the result through MCP

At terminal completion, inspect `ingest_status(run_id)` (add `verbose=True` for every task and the outcome history) and confirm the
required structure, bibliography, in-text citation, citation-context, and
summary work has reached its accepted terminal state. The coordinator exposes
status and finalization here, but no MCP method for reading pre-finalization
revision artifacts. `completed` confirms accepted and aggregated stages and
means revisions are ready to finalize; it does not publish them. Therefore,
the exact semantic comparison with the manifest cannot be completed through
the currently registered coordinator MCP alone.

The 2026-09-29 Claude Code run was not finalized, so no readback comparison
exists for it yet. Finalization is optional. To enable readback, first call
`finalize_revision` through the coordinator using the completed revision ID;
Claude Code asks for permission because `.claude/settings.json` deliberately
does not pre-allow it.
After finalization, reading the isolated corpus needs a `paperclaw-query` MCP
registration (`guide`, `run`, `start`) pointing to the same isolated root. The server entry point is
`uv run paperclaw-query`; its environment must be set before it starts.

- Claude Code: `paperclaw-query` is already registered in `.mcp.json` with the
  same environment forwarding and is pre-allowed, so the session that ran the
  ingest can call it after finalization. The server opens the corpus read-only
  on each call, so it may have started before the corpus existed; its calls
  fail with a missing-database error until finalization creates the file.
- Codex and oh-my-pi: the checked-in session configs do not register it. Use a
  separate verifier session whose MCP config adds the entry, replacing `<ROOT>`
  with the absolute path printed by the setup script. For Codex:

  ```toml
  [mcp_servers.paperclaw-query]
  command = "uv"
  args = ["run", "paperclaw-query"]
  cwd = "/Users/jhurt/Documents/claw_testing/PaperClaw-mcp"

  [mcp_servers.paperclaw-query.env]
  PAPERCLAW_PROJECT_ROOT = "<ROOT>"
  PAPERCLAW_CORPUS_DATABASE = "<ROOT>/data/corpus.duckdb"
  UV_CACHE_DIR = "/tmp/paperclaw-uv-cache"
  ```

  For oh-my-pi, add an equivalent entry (same command and environment) to the
  verifier session's MCP config. Restart the verifier session after saving its
  config.

In the query MCP, call `guide` first, then `run("schema")` to inspect the
views, and bounded read-only `run("sql ...")` for bibliography and
citation-context rows. Use `run` with `pub`, `citations`, and `summaries` for
the corresponding records. Compare heading and
citation readback where available, and confirm the 11/15 result remains
explicitly about returned forms, 11/24 is not substituted as the denominator,
and limitations and missing-response uncertainty remain represented. Some
pre-finalization source-location detail may not be retained in the corpus
projection, and it stores no extractor, page count, or source filename (they
stay in the workflow database), so readback cannot show that the source was
Markdown. Report any comparison that the available readback cannot establish. Keep this corpus inside the generated project root. Do not inspect,
query, or modify the default `data/corpus.duckdb` for this exercise.

This guide does not simulate workers or invoke service internals. The separate
[`run_synthetic_ingestion.py`](../scripts/run_synthetic_ingestion.py) runner
is a fixture-answer/service-level simulation that stubs PDF extraction; passing
it does not demonstrate live restricted-worker dispatch. This Markdown E2E
uses the common downstream workflow, bibliography, citation, context, and
summary stages with the canonical source lines. It does not test PDF extraction.

# PaperClaw MCP — Current State

> **Read this first (2026-11-14).** This file has not been kept up with the code. For the module
> layout, glossary, databases and rules see `ARCHITECTURE.md`; where the two disagree, the code and
> `ARCHITECTURE.md` are right. Known wrong statements below: the corpus schema is v10, not v8;
> there are three worker profiles (mini, standard, strong), not two; the coordinator server has
> about 30 tools, not 8; the query server exposes only `guide`, `run` and `start`; the task reply
> cap defaults to 45,000 characters, not 16,000; the test counts are old; the "repository" section
> describes the package before `service.py` was split and `ingest_store.py` was added.

> **Last updated:** 2026-10-14
>
> **Current:** corpus schema v8, 492 tests passing (2026-10-14). New since
> 2026-10-10: front_matter stage, link-only reference matching, compact query
> output, S2 pulling on request via s2_fetch, S2 citer stubs +
> citation_edges source column, PageRank rank/related.
>
> **Publication removal:** coordinator tool `remove_publication` (dry run by default, backup, audit table
> `publication_removals`, optional `repoint_to`; revision marked `removed`).
>
> **Reference linking (2026-10-10):** link-only forward matching, the corpus
> schema v2 link layer, the legacy backfill, link commit in
> `finalize_revision`, and the `references`/`cited_by` queries are
> implemented. 289 tests pass. They were exercised on scratch copies of the
> real workflow root and corpus, with worker judgments simulated through the
> degrade path. The live `data/corpus.duckdb` was migrated to schema v2 and
> backfilled on 2026-10-10. The pre-backfill backup is in
> `data/backups/2026-10-10-pre-backfill/`. See `identity`, `matching`, `integration`, `query`, and
> `docs/LINKING_DESIGN.md`. The status paragraph below predates this work.
>
> **Status:** Staged ingestion runs from source import through structure,
> bibliography, citation, citation-context, and paper/section-summary tasks, and
> accepted bundles can be finalized into the separate queryable corpus through
> the coordinator API. The inbox accepts UTF-8 Markdown/text sources as well as
> PDFs. Two worker profiles per host and MCP registrations are checked in for
> Codex, oh-my-pi, and Claude Code. Only Claude Code's `tools:` allowlist is
> documented to restrict a worker to the four task tools; Codex cannot provide
> that isolation (per `coordinator.md`), and oh-my-pi's is unverified. A server-checked per-run
> `isolation_waiver`, accepted only for a prepared synthetic root whose inbox
> still holds nothing but the fixture (bound to its SHA-256), is how a
> Codex live run proceeds. The service suite (189 tests), the host-profile and
> environment drift tests, and the synthetic fixture runner are the
> fixture-level verification surfaces. One live Claude Code run of the synthetic
> Markdown source reached `completed` on 2026-09-29 (not finalized; readback
> comparison open); Codex and oh-my-pi live runs and real-PDF Docling
> extraction remain unverified.

## Reading and update rules

Pair every section with the same section in `GOAL.md`. Use `implemented` when
code/configuration exists; use `verified` only for behavior exercised on its
actual surface. Replace obsolete claims rather than preserving a diary.

## Section index

| Section | Current-state subject |
|---|---|
| `runtime` | Local server/configuration/inbox state |
| `orchestration` | Persistent run, lease, round, and fragment behavior |
| `ingest` | Source import (PDF, Markdown, text) and staged artifacts |
| `markers` | Addressed XML-like markup validation |
| `citations` | Bibliography index/enrich and citation-shard aggregation |
| `identity` | Canonical paper identity |
| `matching` | Candidate and decision model |
| `revisions` | Imported revision lifecycle |
| `integration` | Corpus publication |
| `cleaning` | Controlled repairs |
| `query` | Consumer SQL surface |
| `data` | Schema and artifacts |
| `mcp` | Registered tool surfaces |
| `repository` | Checked-out layout |
| `invariants` | Enforced guarantees |
| `deferred` | Absent scope |

## Current summary

Repository phase: **implemented staged source-to-grounded-enrichment pipeline
with corpus finalization, three-host worker configuration, and focused test
coverage**. A stable PDF, or a UTF-8 Markdown/text file, produces immutable
source and normalization artifacts, structure-boundary markup, bibliography
indexing and optional-field enrichment, server-aggregated citation output,
server-cut citation contexts (sentence before/current/after, same paragraph) with worker-judged purpose/stance/claim, and paper/section summaries with mandatory
evidence anchors. The revision reaches `ready_to_finalize` or
`ready_to_finalize_with_warnings` after required task work reaches terminal
accepted state. `finalize_revision` then publishes the immutable bundle into a
separate corpus database; ingestion completion and publication are distinct.

Checked-in tests exercise staged task execution, citation/context/summary
aggregation, exact source-scope rejection, retries, finalization, corpus
readback, Markdown/text intake (BOM handling, rejections, and a `.md` and a
`.txt` source taken through finalization), the per-run isolation waiver and its
content binding, the `ingest_runs.isolation_waiver` database migration, the
worker-facing retry diagnostics and task prompts, blank-environment handling,
and the consistency of the per-host worker profiles and MCP configuration
files; all 189 checked-in tests passed on 2026-09-30,
which is fixture, service, and configuration-file coverage only. The synthetic
runner simulates workers through normal service task contracts. None of this
demonstrates a real Docling PDF import or a host actually honoring a profile's
tool allowlist, and no checked-in test dispatches a worker on any host.

The only host-dispatched evidence is one live Claude Code run: on 2026-09-29 a
session dispatched the `paperclaw-worker-mini` and `paperclaw-worker-standard`
profiles through the Agent tool against a prepared root holding
`fixtures/live_ingestion_e2e/source.md`, and run `run_Ov1Vn6CW22dw` reached
`completed` with 6 of 6 tasks accepted. It is verified only for that: Markdown
intake and the five staged stages, executed by Claude Code workers through the
task MCP (which also started the coordinator and task servers under Claude Code),
on that one synthetic source. It did not finalize the revision or compare the
accepted result with `expected_semantics.json`, recorded no inspection of a
worker's effective tool list, predates the 2026-09-30 changes (isolation
waiver and its content binding and column migration, generic waiver rule in the
profile prompts, BOM handling, and the retry-diagnostic and task-prompt changes
under `orchestration`), and says nothing about Codex, oh-my-pi, or PDF
extraction. That run needed exactly two retries (bibliography index: a repeated
`</pc-bibliography>`; citation contexts: `pc-cite` tags in the context text) and
one `invalid_line_range` read; the diagnostic and prompt changes target those
cases and have not been exercised on a live run.
`docs/LIVE_INGESTION_E2E.md` describes the live run for all three hosts.

## Section: runtime

**State:** `implemented`; checked-in fixture-based service coverage

### Present

`paperclaw-coordinator` and `paperclaw-task` are FastMCP stdio applications.
Both construct `IngestService(Settings(...))` from `PAPERCLAW_PROJECT_ROOT`
(default `.`), `PAPERCLAW_DEBUG` (enabled only by `1`), and
`PAPERCLAW_TASK_LEASE_SECONDS` (default 900). The standalone
`paperclaw-query` stdio server constructs `QueryService` with
`Settings.corpus_database`; it opens the corpus projection, not the workflow
database, and reads only `PAPERCLAW_PROJECT_ROOT` and
`PAPERCLAW_CORPUS_DATABASE`. `Settings` uses `inbox/`, `data/paperclaw.duckdb`,
`data/corpus.duckdb`, and `data/artifacts/`; `PAPERCLAW_CORPUS_DATABASE` may
override the corpus path (`~` is expanded). A set-but-empty or whitespace-only
`PAPERCLAW_*` value is treated exactly like an unset one (`config.env_value`),
so host configs may forward optional settings as `${VAR:-}`; a non-integer or
non-positive lease value still raises. The environment is read when a server
process starts. Database mutations use short-lived locked DuckDB transactions.

The PDF importer uses Docling with OCR disabled and table-structure detection
enabled. It records Docling name/version, page count, and `source_complete` for
text-producing imports. Markdown and text sources bypass Docling (see `ingest`).
Per-run debug JSONL is enabled by `ingest()` by default;
pass `debug=False` to opt out. Process-wide debug is enabled by
`PAPERCLAW_DEBUG=1`. Coordinator and task MCP requests, results, and errors are
traced automatically; explicit host dispatch and lifecycle events are written
only by `record_run_event`. Token-named fields are redacted.

### Verification

Checked-in tests exercise service lifecycle behavior with fixture extraction,
and `tests/test_env_settings.py` covers the environment defaults, overrides,
and blank-value handling. They do not provide proof of a real Docling PDF
extraction, stdio MCP startup under a host, or isolated worker dispatch. The
2026-09-29 live Claude Code run necessarily started the coordinator and task
stdio servers under Claude Code; startup of `paperclaw-query`, and of any
server under Codex or oh-my-pi, is unexercised.

## Section: orchestration

**State:** `implemented`; checked-in focused lifecycle coverage

### Present

Each ready task is handed out once: a snapshot's `ready_tasks` (and the global
`ready_tasks()` tool) lists a task, sets `tasks.offered_at`, and does not list it
again while it is unclaimed and offered less than `PAPERCLAW_OFFER_SECONDS`
(default 600, read by `IngestService.offer_seconds`) ago. `get_task`, lease
recovery, a retry outcome, a failed/interrupted/lost worker report for an
unclaimed task, and `ingest_resume` clear the marker. The compact reply lists
only `{task_id, worker_agent, worker_instruction}` per task, carries
`task_counts.offered_unclaimed` and an `attention` list (retry_required, aborted,
blocked, leases expiring in under two minutes), and drops `open_tasks`;
`ingest_status(run_id, verbose=True)` keeps `open_tasks`, lists every ready task
flagged `offered`, and marks nothing. `next.action` is `delegate_ready_tasks`
only when the reply lists new tasks. Import claims record `claimed_by`/`claimed_at`
on `run_imports`; recovery requeues only claims whose owner process is dead or
that are older than 30 minutes, and `ingest_continue`/`ingest_status`/the
long-poll restart a dead converter thread while files are queued.

Cheap calls: `PAPERCLAW_OFFER_SECONDS` lives in `Settings.offer_seconds`. Schema and
migrations run once per process per database file (`database._PREPARED`; a deleted
file is prepared again). `ingest_status` (any form) only peeks: it writes nothing,
never marks offers, and reports `collect_ready_tasks` ("call ingest_continue(run_id,
[])") when unoffered tasks exist; only `ingest`, `ingest_continue`, `ingest_resume`
and the global `ready_tasks()` hand tasks out. `ingest_continue` retries a deferred
matching (corpus locked) at most every 60 s per revision per instance
(`matching_retry_seconds`); `ingest` and `ingest_resume` retry at once. Worker outcome
`task_unavailable` (duplicate dispatch) is accepted and stored in `run_workers`.

Claim lifecycle: a worker never holds a task needlessly. (A) `ingest_continue` frees the
claim of any reported task still `running` (outcomes `completed`/`failed`/`interrupted`/
`lost`; `task_unavailable` and `capability_unavailable` never release; a repeated report
with the same `worker_id` is ignored): the release counts as an attempt (`retry_required`,
`aborted` at max), clears claim/lease/offer, the old token is `stale_claim`, and the result
lists `released_task_ids` (`task_submissions` row `released_on_report`). (B) `submit_task(...,
decline={code, reason})` ends the claim: `cannot_complete` (any stage) is a counted retry;
`not_a_paper` (structure only) retries once, and a second one in a row (no other submission
between) sets the revision `not_a_paper` and its tasks `excluded`; such revisions are left
out of `tasks`, counts and blockers and listed in `review` (with `reason`) and `attention`.
`ingest_resume(run_id, reopen_revision=<id>)` puts one back (user's call). (C) `renew_task_lease`
never extends past `claimed_at + Settings.max_attempt_seconds` (`PAPERCLAW_MAX_ATTEMPT_SECONDS`,
default 3600): it answers `attempt_time_limit` and the lease ends at the cap; `_recover` then frees it.
Lease expiry of a claimed `running` task (`_recover`) also counts an attempt (`released_on_report` row, code `lease_expired`; aborted at max); tasks `running` without a claim token recover without cost.

`ingest()` creates a persistent run, scans the inbox, and returns a metadata-only
compact snapshot (`attention`, `ready_tasks`, `blockers`, `review`, and `next` with its
`instruction`; `ingest` also returns `imported` and `debug`). `ingest_status(run_id,
verbose=True)` returns the full snapshot (all `tasks`, `worker_outcomes`, cookbook).
`ingest_status()` discovers unfinished runs (and keeps the full cookbook);
`ingest_resume()` recovers only expired or unleased running tasks; and
`ingest_continue()` records constrained host outcomes. The server derives
`runnable`, `waiting`, `blocked`, or `completed` from persisted task state. An
empty ready list while a claim is live is `waiting`, not completion.

The coordinator protocol (dispatch, waiting, outcome reporting, resume,
restart, isolation, per-host dispatch for Claude Code, Codex and oh-my-pi) lives
in `src/paperclaw_mcp/prompts/coordinator.md`, shipped with the package like
the stage prompts. `ingest` and `ingest_resume` return the whole file as
`coordinator_instructions`; every snapshot's `next.instruction` is the
section whose id equals `next.action`. `AGENTS.md` and `CLAUDE.md` only point
to it. New `next.action` values need a new section.

Imports stream: `ingest()` hashes the inbox, queues unknown files in the
`run_imports` table and returns at once; a daemon converter thread
(`IngestService(background_imports=True)`, used by the coordinator server)
converts one file at a time with the database lock held only for the final
writes, so each paper's structure task is ready as soon as it is converted.
`IngestService(settings)` drains the queue inside `ingest()`/`ingest_resume()`
(first failure raises, as before). A failed file is listed in the
`import_failed` blocker; `ingest_resume` re-queues rows left `converting` and
retries failed files. `ingest_continue` and `ingest_status(run_id)` accept
`wait_seconds` (max 90) to long-poll; `next.action` is `wait_for_import` when
only imports are pending.

A task uses `blocked`, `pending`, `running`, `retry_required`, `accepted`,
`accepted_with_warnings`, or `aborted` state. A task has at most eight attempts
in each phase. The accepted bibliography index phase resets the task's attempt
count before it enters enrichment. If the same diagnostic family recurs twice
for unresolved fragments, the server can safely degrade the remaining work to
`accepted_with_warnings` without discarding the accepted-content snapshot.

A worker acquires a task-specific token, reads only server-scoped addressed
ranges, may renew its lease, and submits incremental markup fragments or one
complete structured JSON response. Structure tasks are atomic: a rejected
structure submission retains nothing, and its retry diagnostics tell the worker
to resubmit the complete corrected structure markup, exact contiguous source
text, and complete title and bibliography markers. Bibliography and citation
markup retries contain only unresolved fragments; structured
(citation-context and summary) retries replace the whole invalid object.
For every returned ready task, the host sends only its exact
`worker_instruction` to that entry's `worker_agent`, without inherited
coordinator context or evidence. The instruction names the run ID and the task
ID (`You are a PaperClaw task agent. For run ID <run_id>, pull assigned task ID
<task_id> with get_task and execute that task. Do nothing else.`); `get_task`
still selects by task ID alone, so a task server routed to another root answers
`task_unavailable` for an unknown task. A run snapshot's `ready_tasks` lists only
that run's tasks, and the coordinator's `task_list_ready` joins tasks through
`run_tasks`, so each entry it returns carries its owning run's ID in its
instruction. The server returns `paperclaw-worker-standard` for
`citation_contexts` and `summaries` tasks and `paperclaw-worker-mini` for the
rest.

`outcome=continue` directs a worker to reacquire the same task for its next
phase; it is not terminal. Each submission is recorded append-only, while the
task's `accepted_content` is the current merged snapshot used by retries and
aggregation. Stored task state and server-derived phase progress, rather than
host prose, are canonical.

Worker-facing retry diagnostics (codes are unchanged) name what to fix:

- `marker_not_allowed_*` rejections (bibliography index and enrichment,
  citations, structure) report one entry per added marker that the stage does
  not allow, with its line and text: the retry item carries `line`,
  `offending_markers`, and an instruction such as "`</pc-bibliography>` at L12
  is already in the source; do not repeat it."
- `source_evidence_mismatch` rejections for summaries are collected across every
  evidence block of the response rather than stopping at the first. Each retry
  item lists the failing line, the failing block (`blocks`), and `expected_text`
  (that source line with its `pc-*` tags stripped), and says to remove all
  `pc-*` tags and any `[L#]` prefix. Citation-context tasks have no text-copy
  rule: `citations.cut_context` cuts before/current/after sentences on the server
  when citations are accepted (stored in `citations.json`), and the worker returns
  per occurrence `purpose`, `stance`, `claim` (<= 300 chars), `confidence`,
  optional `uncertainty`; invalid enums or a long claim are listed per occurrence
  in `blocks`. `citation_contexts` rows in the corpus carry `purpose`, `stance`,
  `claim`, `confidence` (NULL on legacy rows); `citations` and `references` return them with the
  context, and `cited_by` returns compact mentions unless `include_contexts=true`.
- Retries of structured (JSON) tasks say to resubmit one complete corrected
  object, because the whole response is revalidated.
- `read_task_lines` `invalid_line_range` explains that a read must fit entirely
  inside ONE allowed range and span at most 200 lines, and echoes the request and
  `allowed_ranges`; `get_task` appends the same rule to `instructions` for a task
  with more than one allowed range.

The task prompts carry the same rules: `bibliography_index.md`,
`bibliography_enrich.md`, and `citations.md` forbid repeating a `pc-*` marker
already in the source; `summaries.md` states the
visible-text rule (drop `[L#]`, remove tags but keep their text, with a worked
example) and `citation_contexts.md` defines the judgment fields and enums; all
state the one-range read rule except `citation_contexts.md`, where reading lines
is optional.

`ingest(debug=True, isolation_waiver=False)` takes a per-run isolation waiver,
bound to the fixture's content rather than to a caller-written label
(`src/paperclaw_mcp/synthetic.py`). `SYNTHETIC_FIXTURE_SHA256` is the SHA-256 of
`fixtures/live_ingestion_e2e/source.md`; a test guards it against drift. Before
it creates a run row, imports any source, or writes any artifact
(`IngestService._waiver_rejection`), the service rejects `isolation_waiver=True`
with a `ValidationError` unless both of these hold:

- the project root holds a `.paperclaw-synthetic-root.json` marker that is a JSON
  object whose `kind` is `paperclaw_live_ingestion_e2e` and whose
  `fixture_sha256` equals `SYNTHETIC_FIXTURE_SHA256`; and
- the inbox holds only the fixture (`synthetic_inbox_violation`): it exists, is
  non-empty, and every entry in it, hidden files included, is a regular file
  whose bytes hash to `SYNTHETIC_FIXTURE_SHA256`. A missing or empty inbox, a
  subdirectory or symlink, and any extra, hidden, different, modified, or
  oversized (over 1 MiB, refused unread) file are refused, and the error names
  the offending entry. Identical duplicate copies of the fixture are allowed.

The inbox rule is checked again in `_scan` at the start of every scan of a waiver
run (reached from `ingest`, and from `ingest_resume` when the run's scan is
incomplete); a violation there raises `ValidationError`, leaves the run
`blocked`, and imports nothing. Each file's bytes are also hashed at import, so
a swap after the inbox check cannot bring other content into a waiver run.
`scripts/prepare_live_ingestion_e2e.py` writes the marker into each fresh root
and fails fast if the staged inbox does not match the hash.
Because no run exists for a refusal, only the process-level debug trace
(`PAPERCLAW_DEBUG=1`) records it. A granted waiver is stored on the run
(`ingest_runs.isolation_waiver`, `BOOLEAN NOT NULL DEFAULT FALSE`; see `data` for
the migration) and reported as `isolation_waiver` in every run
snapshot (`ingest`, `ingest_status`, `ingest_resume`, `ingest_continue`), in each
`unfinished_runs` entry, and in `next.dispatch_policy` (present only while the
action is `delegate_ready_tasks`). For a waiver run,
`dispatch_policy.task_only_tool_surface_required` is false; the
`capability_preflight` and `next.instruction` (`cookbook.runnable` in verbose) texts say the run may be
dispatched even when the host cannot restrict the worker's tool surface, and ask
the coordinator to record the observed isolation availability with
`record_run_event`; and every `worker_instruction` (including `task_list_ready`
entries for that run) ends with: "This run is authorized to proceed despite
broader host tool visibility; use only get_task, read_task_lines, submit_task
and renew_task_lease, and only this task." A marker alone does not enable it: an
`ingest()` without the flag on a marked root is an ordinary run, and the
fixture-only inbox rule does not apply to it. Only the coordinator's reported
policy and instruction text change; claim tokens, scoped reads, and submission
validation on the task server are identical, and the server cannot observe or
restrict which tools a worker actually has. The marker is a plain file anyone
can write, so it authorizes nothing on its own: a marker naming another hash is
invalid, and a marked root whose inbox holds a real paper or any other file is
refused. `coordinator.md` tells Claude Code runs never to request it; nothing in
`.claude/settings.json` enforces that. Roots prepared before the marker existed
have none and cannot take the waiver.

The task stages are `structure`, `bibliography`, `citations`,
`citation_contexts`, and `summaries`.
Bibliography is one task with `phase=index` followed by `phase=enrich` on that
same task. Citation source-range shards are internal tasks such as
`citations:0001`, but worker-facing task metadata remains `stage=citations` and
`phase=main`. Context work reuses bounded citation shards and requires exactly
one output per immutable occurrence ID. Summary work uses one paper task and
bounded section batches keyed by immutable section IDs.

### Verification

Checked-in tests cover live claim fencing, stale recovery, phase reacquisition,
incremental retry retention for bibliography markup, the atomic structure retry
diagnostics, the run-ID worker instruction, per-phase eight-attempt limits,
repeated-diagnostic degradation, and worker-report non-authority.
`tests/test_isolation_waiver.py` covers the waiver: refusal without a marker
(no run row, source, artifact, or inbox change; the process trace records it),
malformed, wrong-kind, directory, kind-only, wrong-hash, and self-consistent
forged markers; the fixture hash constant matching `source.md`; refusal before
any run for an extra, hidden, different, modified, or oversized file, a
subdirectory, a nested copy, a symlink, and a missing or empty inbox, while an
identical duplicate copy is accepted; a resume rescan refusing an intruding file
(run left `blocked`, nothing imported) and resuming once it is removed; a swap
after the inbox check still failing the import digest; non-waiver runs ignoring
the inbox rule; persistence and reporting across status, resume, continue, and
ready-task instructions and across a fresh service, a marker alone not enabling
it, a waived and a plain run in one database, the unchanged non-waiver text, the
column migration (see `data`), and the prepare script's marker being accepted
end to end. These test server behavior only. They do not verify host tool
isolation or that any host acts on the waiver sentence.
`tests/test_ingest_citations.py` covers the diagnostics: a repeated
`</pc-bibliography>` and a new `<pc-year>` in bibliography indexing (line,
`offending_markers`, retry text), the shared disallowed-marker helper, every
failing citation-context line with `expected_text`, summary mismatches collected
across sections, and the `invalid_line_range` and multi-range `get_task`
guidance; `tests/test_task_prompts.py` checks the prompt wording. The citations,
enrichment, and structure call sites of the marker helper are not driven
end to end by a test. None of this has been observed on a live run.

## Section: ingest

**State:** `implemented`; checked-in fixture-based service coverage

### Present

The scan considers `.pdf`, `.md`, and `.txt` files (case-insensitive suffix),
skips other suffixes and symlinks, rejects a file whose size or mtime changes
during reading, SHA-256 deduplicates source bytes, and writes immutable
`source.<ext>` (the original bytes, `source.pdf`, `source.md`, or
`source.txt`), `raw.txt`, and sequentially addressed `normalized.txt` beneath
the revision ID. PDFs go through Docling. Markdown and text files are decoded
with `utf-8-sig`: strict UTF-8 that also drops a single leading byte-order mark
(so `raw.txt` and `normalized.txt` never start with U+FEFF, while `source.<ext>`
and the recorded SHA-256 and byte count keep the original bytes, BOM included).
Invalid UTF-8, an empty file, a whitespace-only file, and a BOM-only file are
rejected with a `ValidationError`. CRLF and CR line endings become LF in
`raw.txt`. The revision records extractor `UTF-8 text` version `1`, page count
0, and `source_complete` true. Intake creates `source_id`, `ingest_id`, and
`revision_id`; each queued unit has a `task_id` and a task-specific claim token
while leased.

A source that fails (invalid or empty text, an unreadable PDF, a file that
changed during reading) aborts the whole scan. `ingest()` raises, that run is
left `blocked` with `scan_complete` false and `last_error` `ValidationError`, and
nothing is recorded or written for the failing file. Each source commits
independently, so files sorted before it in the same scan stay imported, while
files sorted after it are not reached. Because a failed file never records a
hash, every later `ingest()` (and `ingest_resume` of the blocked run, which
rescans) fails the same way until the file leaves the inbox or its content is
corrected; a corrected file imports normally.

Accepted structure work writes `normalized.structure.txt` and
`structure.records.json`. Bibliography index writes
`normalized.bibliography.indexed.txt` and `bibliography.indexed.records.json`.
The subsequent enrichment phase for optional fields writes
`normalized.bibliography.txt` and `bibliography.records.json`. Server
aggregation of accepted citation shards writes `normalized.citations.txt` and
`citations.json`, then schedules context and summary tasks. Their final
aggregation writes `citation_contexts.json`, `summaries.json`, and `manifest.json`,
then sets the revision status to
`ready_to_finalize` or `ready_to_finalize_with_warnings` when all required
staged work has terminal accepted state.

Checks are split into hard and confirmable ones. Hard checks guard integrity:
fragment format, anchoring, source preservation, marker syntax and stage
allowlists, JSON shape, and evidence that must quote the source exactly.
Confirmable checks (`CONFIRMABLE_CODES` in `diagnostics.py`) are content
judgments: title count, year, a missing or empty bibliography region,
bibliography entry style, same-line entries, unmarked bibliography text,
citation-context and section-summary coverage, and a null paper summary. A
validator collects every confirmable concern at once. The first time, the task
returns `retry_required` with `confirmable: true` and a confirm hint; the worker
either fixes the submission or resubmits it with `submit_task(..., confirm=true)`.
`confirm` only waives concerns the server already reported for that task and
never waives hard checks. When a task uses its last attempt and still fails,
the server degrades instead of aborting: it retries validation with all
confirmable concerns waived on the submission, then on an empty submission
(markup kinds) or an empty payload (`{"contexts": []}`, `{"sections": []}`,
`{"paper": null}`), and accepts the first that passes as
`accepted_with_warnings`. A structure with no bibliography region skips the
bibliography stage (`no_bibliography`, empty `bibliography.records.json`) and
goes straight to citations, which are then all unresolved. Aggregation tolerates
the recorded gaps (missing contexts or section summaries, null paper summary;
`summaries.json` status `incomplete`). Every confirmed concern, server-accepted
gap, fallback, skipped stage, and degraded task is stored in `tasks.issues` with
its `resolution` (`confirmed_by_worker`, `accepted_by_server`,
`server_fallback`, `retries_exhausted`, `stage_skipped`, `warning`), listed per
paper in the run snapshot's `review`, and copied into `manifest.json` `issues`.

### Verification

Checked-in fixture-based tests cover staged import, structure, bibliography
indexing and enrichment, citation aggregation, source reconstruction, and
completion. For Markdown/text intake they cover:

- a CRLF `.md` and a mixed CR/CRLF `.txt` file (raw and addressed text,
  `source<ext>` bytes, extractor metadata, and the pending structure task);
- a leading BOM on `.md` and `.txt` files: absent from `raw.txt`,
  `normalized.txt`, and the worker's task view, while the stored source bytes and
  recorded hash and byte count are the original file's;
- rejection of invalid and truncated UTF-8 and of empty, whitespace-only, and
  BOM-only files: `ingest()` raises, the run is `blocked` and listed by
  `ingest_status()`, no source, revision, task, run-task row, or artifact exists,
  the inbox file is untouched, and once the file is corrected a new `ingest()`
  imports it;
- a `.md` (LF) and a `.txt` (CRLF) source driven through every stage with
  fixture answers, then `finalize_revision` and corpus readback (title, authors,
  year, search, citations, summaries), with the original source bytes and the
  workflow record unchanged and an idempotent second finalize.

The multi-file ordering above (earlier files kept, later files not reached) and
`ingest_resume` rescanning a blocked run are implemented but not exercised by a
test. None of this demonstrates real-PDF Docling extraction.

## Section: markers

**State:** `implemented`; checked-in focused coverage

### Present

Markup is source-preserving and XML-like. All markup is paired `pc-*` markup;
removing accepted markers reconstructs the prior accepted source, including
physical line boundaries.
Structure markup uses `pc-title`, `pc-author`, `pc-year`, `pc-heading`, and
`pc-bibliography`. `pc-bibliography` carries an enumerated bibliography-region
type, making bibliography boundaries explicit. A region marks any printed
reference list, whatever its heading says ("References", "Further reading",
"Literature", ...); the worker decides by content and the server does not check
heading wording. The prompt asks for the region to open with its printed heading
marked as a nested `pc-heading`, or at its first entry when no heading is
printed, and to close after the final entry. The validator requires at least one
region, rejects nested or empty regions, and accepts a region that does not open
with a marked heading without a warning (a headingless list is normal; removed
as a warning on 2026-10-12). A paper may have several regions:
each has its own `region_id` and type, sections whose heading lies inside a
region get role `bibliography` and are skipped by summaries, other sections'
`source_units` exclude region lines, citation shards exclude every region, the
bibliography index resolves types and handles per region and records each
reference's `region_id`, and citation tasks for multi-list papers receive the
region list and per-reference `region_id`.

Bibliography markup uses `pc-bib`. During indexing, the server rewrites each
submitted entry ID to a locally unique `bib_*` handle derived from its
bibliography type and printed entry, with numeric suffixes for duplicates. When
no type-specific handle is available, a valid submitted handle is the fallback;
otherwise the fallback is `bib_<ordinal>`; the accepted handle is the server's
canonical result.
Its optional metadata markers are `pc-label`, `pc-author`, `pc-year`,
`pc-title`, `pc-venue`, `pc-volume`, `pc-issue`, `pc-pages`, `pc-doi`, and
`pc-arxiv`. Citation markup uses `pc-cite` with either one `ref` or multiple
`refs` using syntactically valid `bib_*` handles.

Fragments are anchored to assigned addressed source windows. Structure matching
is exact; later bibliography and citation processing may use permitted
whitespace-only variance and is rendered with canonical source whitespace. The
server rejects malformed markup, invalid citation handles, ambiguity, overlap,
crossings, out-of-scope content, and changes to upstream accepted markup. For
bibliography and citation tasks, valid non-overlapping fragments survive
subsequent retries in the task's accepted-content snapshot. A structure
submission is validated as a whole, so a rejected one leaves the snapshot
unchanged and the retry must resubmit the complete markup.

### Verification

Checked-in tests cover marker validation, source reconstruction, scoped
submission, same-line bibliography headings, flexible IDs, and citation
`ref`/`refs`.

## Section: front_matter

**State:** `implemented` (2026-10-13); steps 1-3 of the authors/affiliations plan. Identity (steps 4-5) is not built.

### Present

- **Stage.** `front_matter` (mini tier) is created when `structure` is accepted, in parallel with
  `bibliography` (dependency: the structure task) and listed after the other ready tasks. Input
  is the unmarked `normalized.txt`: the paper start (`front_matter.front_matter_range`: lines 1 up to
  the line before the first section that is neither an abstract nor an unclassified heading, min 12,
  max 60 lines, never into a reference list) plus each run of affiliation or contact footnote lines
  printed later (`front_matter.front_matter_scope`: up to line 200, never in a reference list). These
  ranges are the task's `source.allowed_ranges`; `scope_start`/`scope_end` span them and `scope_ranges`
  holds each one. Output: `normalized.front_matter.txt` and `front_matter.records.json`
  (`authors[{position, printed, family, given, initials, family_key, orcid, email, affil_keys}]`,
  `affiliations[{key, printed}]`). Prompt `prompts/front_matter.md`.
- **Markers.** `<pc-author affils="1,2">`, `<pc-affil key="1">`, `<pc-orcid>`, `<pc-email>`;
  keys are the printed ones and stay outside the marker text. Validation (`front_matter.accept_front_matter`):
  exact source text, every referenced key exists, several affiliations each need a key, a lone
  unkeyed affiliation applies to all authors (stored with key `''`), zero affiliations allowed, no
  authors is a confirmable concern (`missing_front_matter_authors`). Non-strict validation (per fragment,
  fallback) drops dangling keys with a warning. No external lookups.
- **Completion.** `_complete_revision` waits for `front_matter.records.json` while a front_matter task
  is open; the manifest lists it. An abandoned front_matter task (attempts exhausted, lease lost, or
  declined as `cannot_complete`) is settled by `_settle_front_matter` as `accepted_with_warnings`
  with issue `front_matter_not_completed` and no records, so it does not hold the revision; the
  revision completes with warnings and finalize falls back to cleaned names. Revisions without the
  task (finished earlier) complete as before.
- **Corpus schema v3.** `publication_authors` and `publication_affiliations` (see `prompts/query.md`).
  `finalize_revision` fills them from `front_matter.records.json`, else from cleaned
  `metadata.authors` (no affiliations). `publications.authors` keeps its JSON.
- **First-author key fix.** `publication_keys.first_author` is computed from `identifiers.clean_authors`
  (digit/mark-stripped names), and forward blocking cleans corpus target authors the same way.
  `uv run python -c "from pathlib import Path; from paperclaw_mcp.migration import backfill_author_layer; print(backfill_author_layer(Path('<db>'), apply=False))"` (script removed 2026-10-14; dry run by default; `apply=True` writes) corrects existing
  keys and fills `publication_authors` for publications without rows.
- **Organisation keys.** `identifiers.is_organisation` recognises organisation names: a digit-led or
  digit-letter token (`50Hertz`, `350.org`, `D2L`), a single all-capitals word (`BGR`), a lower-case
  link word (`Center for Climate and Energy Solutions`) or an organisation word (`Institute`,
  `Solutions`, ...). Such a name is kept whole and keyed by `identifiers.organisation_key` (full
  normalised name: `50hertz`, `350org`, `bgr`, `centerforclimateandenergysolutions`). Digit and mark
  stripping and the last-word rule apply to person names only.
- **Organisation acronym keys (corpus schema v4).** A bracketed acronym is not part of the full name:
  `Federal Institute for Geosciences and Natural Resources (BGR)` is keyed `federalinstituteforgeosciencesandnaturalresources`
  and also by its acronym `bgr`. `identifiers.organisation_keys` returns `[full, acronym]` (acronym only from a
  bracketed all-caps token or a one-word all-caps name; never from initials); `identifiers.author_keys` gives the
  first author's keys. `publication_keys.first_author` keeps the full key; `publication_keys.first_author_alt`
  (new, nullable, additive, filled by the backfill) holds the acronym. Matching treats two first authors as the
  same when any key agrees, in candidate generation (`TargetIndex`), the `first_author` signal and the corpus
  blocking query (which also reads `first_author_alt` when the column exists). Scores are otherwise unchanged;
  author Jaccard still uses the primary key only. `migration.backfill_author_layer` fills `first_author_alt`,
  corrects `first_author`, and never writes NULL or an empty key over a stored one (the wrapper script
  `scripts/backfill_author_keys.py` was removed 2026-10-14).
  Existing corpora need `migration.backfill_author_layer(..., apply=True)` before acronym matches or the corrected full
  keys apply to stored rows.

### Verification

`tests/test_front_matter.py`, `tests/test_front_matter_pipeline.py`, `tests/test_organisation_keys.py`,
`tests/test_organisation_matching.py`; full suite 447 passed.

## Section: citations

**State:** `implemented`; checked-in focused coverage

### Present

Structure work first marks bibliography regions and their enumerated type.
Bibliography indexing consumes those boundaries, canonicalizes `pc-bib` handles,
and records entries and their optional fields. The same bibliography task then
exposes `phase=enrich`, which may augment entries with optional fields without
altering accepted source boundaries or canonical bibliography IDs.

Citation work is partitioned by source range. Internal shard task identities
allow independent progress, while workers see a normal citations task
(`stage=citations`, `phase=main`) and only its scoped evidence. A citation shard
may add only `pc-cite` markup in its range; it cannot add or alter structure or
bibliography markup. Citations within bibliography regions are rejected.

The server retains accepted shard content in task snapshots, orders and
aggregates it, and derives revision-scoped citation occurrences, visible text,
source units, offsets, section links, and resolution state in `citations.json`.
A syntactically valid but unknown `bib_*` reference is accepted
as unresolved; an occurrence resolves only when every referenced handle appears
in the revision bibliography.

Context tasks receive immutable accepted occurrence IDs, handles, reference IDs,
resolution state, section links, and source units. The server requires 1:1
coverage, keeps repeated mentions distinct, retains every multi-reference link,
and validates each context span as an exact unambiguous substring of contiguous
in-scope source units. Summary tasks require exact evidence anchors for every
paper and section summary and preserve explicit limitations.

Source validation proves that submitted quotations occur exactly within the
declared task scope and that required IDs are covered. It does not independently
prove that a prose summary is a correct statistical interpretation, a causal
claim is warranted, or all relevant caveats were selected. Those semantic
judgments remain worker output, bounded by prompts and retained evidence for
review.

### Verification

Checked-in tests cover shard scheduling and ordering, empty shards,
multi-reference citations, unresolved-reference retention, context identity,
summary evidence, aggregate artifacts, and completion behavior.

## Section: identity

**State:** `implemented`; fixture coverage and a run on a copy of the real corpus

Corpus schema v2 adds `publication_identifiers` (doi, arxiv, s2, pmid, pmcid,
legacy_id; `UNIQUE(scheme, value)`), `publication_keys`, `reference_keys`, and
`publication_relations` (`same_work` only). Normalizers live in
`identifiers.py`. Finalize writes the paper's own DOI/arXiv from structure
metadata. Revisions whose structure artifacts predate that field fall back to
parsing the front matter of `normalized.txt` (see `matching`). There are no
aliases or stubs. Source, ingest, revision, and `bib_*` IDs remain
workflow-local.

The legacy backfill (`migration.backfill_reference_links`, dry run by default; the wrapper script was removed 2026-10-14)
was rehearsed on scratch copies; a second apply there added nothing. On
2026-10-10 it was applied to the live `data/corpus.duckdb`, after a backup to
`data/backups/2026-10-10-pre-backfill/`. That run wrote 38,285 identifiers,
40,502 publication keys, 53,628 reference keys and 53,628 accepted
`legacy_import` links in one batch. It reported one shared-DOI conflict
(`10.1016/j.jedc.2026.105313`). Invariants were clean, and `citation_edges`
holds 75,260 rows.

## Section: matching

**State:** `implemented` (forward direction); fixture coverage plus a simulated
run on copies of the real workflow root and corpus. No live worker has judged a
matching task.

The design is in `docs/LINKING_DESIGN.md`.

- **Planning.** Once the bibliography is accepted, `_plan_matching` blocks
  candidates by SQL against the corpus (read-only) and against same-run `rev:`
  targets, then scores them with `matching.score_pair`.
- **Recording.** Frozen offers go to `match_candidates`. Auto, none and self
  decisions go straight to `match_decisions`.
- **Worker tasks.** `matching:NNNN` tasks (standard tier, at most 20 items) are
  created only for the 3.5–6.0 band.
- **Validation and degrade.** Worker lines are checked against the offered
  set. After the last attempt, the remaining items become `match` at a top
  score of 6.0 or more, else `none`, with origin `degraded`.
- **Locked corpus.** The revision is set to `matching_pending` and retried on
  continue, resume and ingest.
- **Completion.** `_complete_revision` requires `matches.json` before
  `ready_to_finalize*`, and `ingest()` re-opens ready revisions that predate
  the stage.

Simulated run on copies of the five pending revisions:

| Revision | Auto | Review | None |
|---|---|---|---|
| x3T | 8 | 1 | 48 |
| IYhm | 3 | 1 (self) | 73 |
| otIo | 3 | 1 (self) | 73 |
| 3Y0 | 0 | 0 | 5 |
| 8sK | 0 | 0 | 0 refs |

- The three expected 7.0 examples became auto links: x3T bib_28 → Ahmad
  2021, x3T bib_17 → Schölkopf 2021, IYhm bib_17 → Ruhnau 2023.
- The review items were forced through the degrade path, which is a
  simulation and not a worker judgment.
- The IYhm/otIo self items, each offering the other at 5.0, are where a real
  worker decides the duplicate.

Live run `run_1QjGOVA15vSP` (2026-10-10, Claude Code `paperclaw-worker-standard`
workers, real root, live corpus after backfill):
- **Re-opening:** `ingest()` re-opened IYhm, otIo and x3T. 3Y0 and 8sK
  completed matching without worker tasks.
- **Tasks:** all three matching tasks were accepted. IYhm needed one retry
  because the worker dropped the `rev:` prefix.
- **x3T:** a worker matched bib_6 to `legacy_pub_ruhnau_2023_natural`
  (exact), giving 9 matches and 48 none.
- **IYhm/otIo:** the self verdicts **disagree**. The IYhm worker said
  `match rev:otIo` (probable); the otIo worker said `none`. Both had only the
  exact title as evidence, because both papers' structure metadata lacks
  authors and year and neither has an own DOI in its front matter.
- **Status:** all five revisions have `matches.json` and are
  `ready_to_finalize*`. None is finalized.

## Section: revisions

**State:** `implemented`; checked-in focused lifecycle coverage

`revisions` stores source and workflow IDs, extractor name/version, page count,
`source_complete`, status, and creation time. Required staged structure,
bibliography, citation-shard, and aggregation work reaches `accepted` or
`accepted_with_warnings` before the revision advances to `ready_to_finalize` or
`ready_to_finalize_with_warnings`. Corpus finalization is explicit and separate;
the workflow status remains an ingestion state rather than claiming publication.

## Section: integration

**State:** `implemented core`; checked-in finalization/readback coverage

`CorpusStore.finalize_revision` validates ready workflow state, artifact
identity, declared context/summary artifacts, and immutable artifact digests,
then transactionally publishes the revision into `data/corpus.duckdb`.
Re-finalizing identical bytes is idempotent and changed bytes are rejected. The
projection keeps title, authors, and year from the structure records, the
workflow status, `source_complete`, the artifact digest, and a
`workflow_artifact` provenance naming the revision; it stores no extractor,
page count, or source filename (they stay in the workflow database), so
readback cannot show whether a publication came from a PDF or a Markdown/text
source.

Finalize now:
- **Requires `matches.json`.**
- **Re-validates decisions:** a missing target is dropped. `rev:<B>` becomes
  `pub_B` once B is finalized, and is deferred until then. A `none` item with a
  now-unique exact DOI/arXiv hit becomes an auto link.
- **Writes in the same transaction:** identifiers (conflicts reported, not
  raised), keys, `reference_links`, and one `finalize` `link_batches` row, with
  `assert_link_invariants` before commit.
- **Resolves deferred same-run links** when the second paper of the pair is
  finalized.
- **Handles duplicates:** a self-match to an owned publication blocks it unless
  `on_duplicate='skip'` (no corpus write; recorded in `finalize_outcomes`) or
  `'separate'` (publish plus a `same_work` relation).

On copies of the real data, finalizing x3T, IYhm and 3Y0 created 11 links and
only three new `publications` rows. Invariants were clean, and
`cited_by(legacy_pub_sampedro_2024_energy)` returned IYhm.

Not implemented:
- Reverse matching.
- Link correction, rollback and relink.
- Stub promotion and representative selection (out of scope).

## Section: cleaning

**State:** `not_started`

No scan, issue model, preview, or controlled repair path exists.

## Section: query

**State:** `implemented bounded read API`; standalone MCP wiring added

The dedicated `paperclaw-query` server exposes exactly `guide(topic)`,
`run(script | [scripts], key, input)` and `start(label)`; the coordinator has
no corpus readback tools. `run` executes read-only commands (`search`,
`passages`, `read`, `outline`, `pub`, `refs`, `cited-by`, `rank`, `related`,
`summaries`, `analysis`, `sql`, `schema`, session and `cite`/`check`) with pipe
stages; the terminal twin is `paperclaw run`. Full text search uses the sidecar
`data/search.duckdb` (`paperclaw index`). The `paperclaw-query` agent (haiku,
`guide`/`run`/`start` only) does delegated lookups. All commands read
`Settings.corpus_database` through the agent views.

Example flow: `guide()`, then `run("search climate --limit 10")`, select a
returned `id`, then `run(["pub ID", "summaries ID"])`. For tabular exploration,
`run("sql \"SELECT publication_id, title FROM papers LIMIT 10\"")`.
The corpus database is opened read-only on each call, so the server may start
before the corpus exists; calls fail with a missing-database error until
finalization creates the file.

Reference links are readable on a schema-v2 corpus:
- **`citations ID`:** each occurrence carries its resolved `target_id`.
- **`refs ID [--contexts]`:** the bibliography with each entry's link, or null.
- **`cited-by ID [--limit N --contexts --printed-only]`:** citing publications
  through accepted links (plus S2 rows); `--contexts` gives one row per mention
  (purpose, stance, claim, text).

On a v1 corpus these return null links or empty results and create nothing.
The projection does not provide aliases, inferred relationships, bulk export,
or full-text/embedding search.

## Section: data

**State:** `implemented`; checked-in focused schema and lifecycle coverage

The workflow store owns source, revision, task, task-submission, ingest-run,
run-task, worker, bibliography, citation-shard, and aggregate state required by
the staged pipeline. `task_submissions` records are append-only. A task's
`accepted_content` is a replaceable current snapshot of merged valid fragments,
cleared when bibliography moves from index to enrich; it is not an
append-only accepted-fragment history. Accepted artifacts are create-once. The
database owns schema setup, task/phase persistence, attempt accounting, and
transaction locking.

Revision artifacts are create-once beneath `data/artifacts/<revision_id>/`:
`source.pdf` (or `source.md` / `source.txt` for a text source), `raw.txt`, `normalized.txt`, `normalized.structure.txt`,
`structure.records.json`, `normalized.bibliography.indexed.txt`,
`bibliography.indexed.records.json`, `normalized.bibliography.txt`,
`bibliography.records.json`, `normalized.citations.txt`, `citations.json`,
`citation_contexts.json`, `summaries.json`, `matches.json`, and
`manifest.json`. A manifest written before the matching stage existed is
replaced once, atomically, when its reopened revision completes; every later
write is create-once. The workflow store also holds `match_candidates`,
`match_decisions`, `match_assignments`, and `finalize_outcomes`. The corpus
schema v2 tables are listed under `identity` and in `docs/LINKING_DESIGN.md`.
The enrichment
phase always writes its final artifacts, including empty context arrays, even
when no optional fields are present. Debug traces live under `data/debug/` when enabled.

`ingest_runs.isolation_waiver` is `BOOLEAN NOT NULL DEFAULT FALSE` on fresh and
migrated databases. DuckDB 1.5.5 cannot `SET NOT NULL` on a column of a table
that foreign keys reference, so a database whose column is missing or nullable
has `ingest_runs`, `run_tasks`, and `run_workers` rebuilt in one transaction on
first open (rows preserved, NULL becomes FALSE, the transaction rolled back on
error); later opens skip the rebuild (`database._migrate_isolation_waiver`).
`tests/test_isolation_waiver.py` covers both legacy shapes (row, foreign-key,
default, and NOT NULL behavior afterwards, and a second open as a no-op) and a
fresh database.

## Section: mcp

**State:** `implemented`; worker dispatch observed on Claude Code in one live
run only; Codex and oh-my-pi dispatch unverified, and Codex cannot provide
per-worker tool isolation

The coordinator registers `ingest`, `ingest_status`, `ingest_resume`,
`ingest_continue`, `record_run_event`, `inbox_scan`, `task_list_ready`,
`finalize_revision` (with optional `on_duplicate`). `ingest` takes
`debug` (default true) and `isolation_waiver` (default false; see
`orchestration`); the `ingest` and `inbox_scan` tool descriptions name stable
PDF, Markdown, or text files. The task server registers exactly `get_task`, `read_task_lines`, `submit_task`, and
`renew_task_lease`. The separate `paperclaw-query` server registers `schema`,
`sql`, `search`, `publication`, `citations`, `references`, `cited_by`,
`summaries`, and `analysis`, plus
the `paperclaw://schema` resource. Its SQL tool is restricted to read-only
queries with a row limit.

The task server has no list, status, scan, arbitrary artifact, database, or SQL
surface. `get_task` returns `task_unavailable` for an unknown, unavailable, or
exhausted task. `renew_task_lease`, `read_task_lines`, and `submit_task` return
`stale_claim` for an unknown task or any invalid, expired, or superseded claim.
A current unexpired claim token is otherwise required for renewal, scoped
evidence reads, and submission.

Three worker profile sets are checked in, one per host: `.codex/agents/*.toml`
(Codex), `.omp/agents/*.md` (oh-my-pi), and `.claude/agents/*.md` (Claude Code).
Each defines exactly `paperclaw-worker-mini` and `paperclaw-worker-standard`,
the only two names the server returns as `worker_agent` (the unused
`paperclaw-markup-worker` profile was removed from every host). Each profile's
prompt body is identical on the three hosts (canonical source: the Codex
`developer_instructions`). It confines the worker, by instruction, to the four
task methods and carries one generic waiver rule and no run or task IDs: if the
worker's `worker_instruction` states that the run is authorized to proceed
despite broader host tool visibility, the worker may proceed on a host that
exposes more tools, still using only those four methods and its one assigned
task; otherwise, on a host that cannot enforce the allowlist, it reports the
unsupported-host isolation blocker without acquiring the task. What each host's
profile restricts differs:

- Claude Code: a `tools:` list of the four `mcp__paperclaw-task__*` names, which
  Claude Code documents as an exact allowlist, plus `mcpServers: -
  paperclaw-task` (the session's shared task server, hence the coordinator's
  root), `permissionMode: dontAsk`, and `omitClaudeMd: true`. This is the only
  shipped profile documented to give the host-enforced isolation `coordinator.md`
  requires. The live run recorded no inspection of a worker's effective tool
  list, so enforcement here rests on that documentation, not on an observation.
- oh-my-pi: a `tools:` list of the same four names, intended as an allowlist but
  unverified (no check against oh-my-pi has been made); the profile defines no
  server and uses the session's.
- Codex: `enabled_tools` on the profile's own `paperclaw-task` server entry
  (`required = true`, read-only sandbox), whose command, args, cwd, and env
  mirror `.codex/config.toml`. This is not isolation: `enabled_tools` filters
  only that server's own tools, sub-agents inherit the parent's other MCP servers
  (such as the coordinator) and built-in tools, and no per-profile key removes
  built-ins. `coordinator.md` records this, observed on codex-cli 0.159.1
  (`.memory/host-parity.md`); this document did not re-test it, and the
  checked-in tests read files and cannot show it either way. A Codex run
  therefore proceeds only under the isolation waiver on a prepared synthetic
  root; without a waiver `coordinator.md` requires no dispatch.

Worker models are `gpt-6-luna` on Codex and `openai-codex/gpt-6-luna` on
oh-my-pi (mini low, standard medium reasoning effort) and `haiku` on Claude
Code (mini low, standard medium effort). PaperClaw itself cannot observe or
enforce any host's tool allowlist. Instructions and a read-only sandbox alone do
not enforce isolation, and a host that cannot enforce the allowlist must report
an isolation blocker unless the run carries the server-verified waiver.

Session-level registrations differ by host. `.codex/config.toml` registers the
task server (with `enabled_tools`) and the coordinator, with only
`UV_CACHE_DIR=/tmp/paperclaw-uv-cache` in their env (the Codex sandbox needs a
writable uv cache; the Codex worker profiles set the same value), and no query
server. `.omp/mcp.json` registers the coordinator and
task servers with no env block and no query server. Claude Code's `.mcp.json`
registers all three servers as `uv run <name>` stdio entries; each forwards
`PAPERCLAW_PROJECT_ROOT=${PAPERCLAW_PROJECT_ROOT:-.}`,
`PAPERCLAW_CORPUS_DATABASE=${PAPERCLAW_CORPUS_DATABASE:-}`, and the coordinator
and task entries also forward `PAPERCLAW_DEBUG` and
`PAPERCLAW_TASK_LEASE_SECONDS` (both default empty, which the server treats as
unset). It does not set `UV_CACHE_DIR`: Claude Code does not sandbox MCP
servers, so uv's default cache (or a `UV_CACHE_DIR` exported in the launching
environment) applies. The committed
`.claude/settings.json` enables those three servers and pre-allows the four task
tools, every coordinator tool except `finalize_revision`, and a server-level
rule for all `paperclaw-query` tools; `finalize_revision` publishes to the
corpus and is left to prompt. Because Claude Code's coordinator session shares
the task server, it also sees the task tools, and `coordinator.md` (Claude Code subsection) forbids calling
them there. `CLAUDE.md` maps tool names onto Claude Code: `mcp__<server>__<tool>`
tool names, the permission model, and the new-session requirement for targeting
an isolated root. Dispatch through the Agent tool (`subagent_type` = the
returned `worker_agent`, `prompt` = the exact `worker_instruction`) is in
`coordinator.md`.

`tests/test_host_profiles.py` guards profile drift: identical agent names and
`name` fields on the three hosts, a profile on every host for each `worker_agent`
the service can return and no host profile the service cannot return, identical
prompt bodies (compared after line-ending and
blank-line normalization) that use bare method names, contain no run or task IDs,
and state the generic waiver rule, exactly four tools in each allowlist (the
Codex `enabled_tools` list included), the Claude `mcpServers`/`omitClaudeMd`
settings, the Codex profile's task entry matching the session config, and the
presence of the coordinator and task servers in each host's session config.
`tests/test_env_settings.py` checks the `.mcp.json` shape and env forwarding
(including that it sets no `UV_CACHE_DIR`) and that the `.claude/settings.json`
allow list matches the servers' actual tool lists. These tests read files; they
do not show that a host honors a field, and a four-entry Codex `enabled_tools`
list passing them says nothing about Codex isolation. No checked-in test
demonstrates worker dispatch on any host; the only dispatch evidence is the live
Claude Code run described in the summary.

## Section: repository

**State:** `implemented`; worker dispatch observed on Claude Code in one live
run only

The package contains server and service lifecycle code; structure, bibliography,
citation, markup, and patch validation/derivation modules; persistence, artifact,
debug, and prompt modules; `synthetic.py` (the fixture hash, marker check, and
inbox check behind the isolation waiver); and focused tests. Host configuration lives beside it:
session MCP registrations in `.codex/config.toml`, `.omp/mcp.json`, and
`.mcp.json` with `.claude/settings.json`; two worker profiles (mini and
standard) for each of the three hosts, six files in all; `AGENTS.md`
(memory rule and pointer to the coordinator protocol), `CLAUDE.md` (Claude Code
mapping), and `src/paperclaw_mcp/prompts/coordinator.md` (the protocol). Scripts:
`scripts/run_synthetic_ingestion.py` (fixture-answer/service-level simulation
with stubbed PDF extraction, over `fixtures/ingestion_examples/`),
`scripts/prepare_live_ingestion_e2e.py` (creates a fresh isolated root holding
the synthetic Markdown source from `fixtures/live_ingestion_e2e/`, writes the
root's `.paperclaw-synthetic-root.json` marker with `kind`, `fixture_sha256`
(`SYNTHETIC_FIXTURE_SHA256`), and `created_at`, fails fast if the staged inbox
does not match that hash, and prints a JSON summary whose `environment` object holds the two
variables to use and whose `synthetic_root_marker` field names the marker, plus a
stderr hint that hosts unable to enforce per-worker isolation, such as Codex,
must start the run with `ingest(debug=True, isolation_waiver=True)`; the
persistent roots live under `.paperclaw/live_ingestion_e2e/`, which is
gitignored), and `scripts/debug_mcp_sidecar.py` (launches a fresh coordinator
stdio process over the MCP Python SDK against such a root, lists tools and calls
`ingest_status`, and with `--ingest` starts a debug run without the waiver and
reports `capability_unavailable` for its ready tasks; it dispatches no workers
and never calls a task tool). `docs/LIVE_INGESTION_E2E.md` is the host-neutral
guide for the live run on Codex, oh-my-pi, or Claude Code; only a Claude Code run
has been performed (see the summary). The staged rewrite is implemented in the existing package
layout. There is no migrations directory, external coordinator/worker split
module, generic models module, or separate ingest module.

## Section: invariants

**State:** `implemented`; checked-in focused coverage

1. PaperClaw is the sole canonical writer for its workflow database and artifacts.
2. Imported source bytes are immutable, SHA-256 deduplicated, and never passed as
   base64 through normal MCP calls.
3. Submission records are append-only and accepted artifacts are create-once;
   each task's accepted content is its current replaceable snapshot.
4. Workers submit source-grounded markup (whole for structure, incremental for
   bibliography and citations) or whole structured task responses; the server
   validates scope, exact anchors, coverage, identities, persistence, and
   canonical aggregation.
5. Removing accepted `pc-*` markers reconstructs the prior accepted source.
6. The server canonicalizes flexible local bibliography IDs to unique `bib_*`
   handles; those handles never identify a canonical database paper.
7. A task ID selects one revision unit and phase; a live claim token gates scoped
   evidence reads, renewal, and submission.
8. Expired or superseded claims cannot mutate canonical state.
9. Valid accepted bibliography and citation fragments survive retries in the
   accepted-content snapshot; a rejected structure submission retains nothing.
   Repeated same-family diagnostics can safely reach `accepted_with_warnings`
   within the eight-attempt limit for that phase.
10. Run completion means required staged and aggregate work reached a terminal
    accepted state. Corpus publication occurs only through explicit finalization.
11. `ingest(isolation_waiver=True)` is refused before any run row, import, or
    artifact exists unless the project root holds a synthetic-root marker naming
    `SYNTHETIC_FIXTURE_SHA256` and the inbox holds only files with those bytes.
    The inbox rule is rechecked on every scan of a waiver run and per file at
    import. A granted waiver is per run and durable, and it is stated in every
    worker instruction of that run. The server enforces this and nothing about
    which tools a host gives a worker.

## Section: deferred

**State:** `planned`

No reverse matching, `link_status` preview, link correction/rollback/relink,
corpus cleaning, or external identifier lookup (other than the on-request
Semantic Scholar pull above) exists. No HTTP transport, OCR, graph convenience surface,
bulk export system, generic write-SQL tool, or destructive merge path belongs to
this slice.

## Section: Semantic Scholar pull (on request only)

**State:** `implemented`

Schema v5 adds `s2_records` and `s2_citing` and widens `reference_links.origin`
with `s2` (the table is rebuilt once on migration). S2 is called only by the
coordinator tool `s2_fetch(mode, ids?, force?, limit?)` (not in the allow list:
it asks every time) and `scripts/s2_fetch.py`; ingestion, matching, finalize and
`paperclaw-query` never call it (query tools read the stored rows and add an
`external` block to `publication` and `cited_by`). Key: `PAPERCLAW_S2_API_KEY` /
`S2_API_KEY`; a 403 retries unauthenticated, 429/5xx back off from 5 s.
S2 key: env PAPERCLAW_S2_API_KEY / S2_API_KEY, else paperclaw.local.yaml (s2_api_key: …, gitignored).
Modes: `resolve` (publications by DOI batch, then title match with the forgiving
rule: title agrees, nothing contradicts), `enrich_refs` (unlinked references),
`forward` (citing papers; incremental by count: skipped when S2's citationCount equals the stored rows, else all pages are fetched, `force` always; unlinked references of corpus papers that
S2 says cite a corpus paper get an accepted `origin='s2'` link; every citer is then identified, see below),
`counts`, `preprints` (open-access PDFs of papers not yet ingested into `inbox/`,
validated `%PDF`, atomic). Cached `not_found` expires after 30 days or when the
reference/publication DOI or title changes. S2 never overwrites printed fields.

Schema v6 (additive) puts S2 citers into the citation graph. `s2_citer_links` identifies
each citer `s2_id` with a publication like `reference_links` does a reference (append-only;
method doi|s2_id|title_author_year|stub, confidence exact|probable, status, supersedes,
batch; one accepted row per `s2_id`; `link_batches` kind `relink`). A citer matching no
publication (DOI, found S2 record, forgiving title rule; legacy stubs included) becomes one
`s2_stub` publication `s2_<s2_id>` (title/year/authors/doi from S2, no bibliography, no
reference links), reused by later pulls and never edited. `s2_fetch(mode="rematch")` (no
network) re-identifies stored citers; a strictly better target (the paper ingested later)
supersedes the row and the then edge-less stub is hidden from `search`. `forward` creates the
rows and stubs for its own citers. Views: `citation_edges` gains `source` printed|s2 (S2 rows: one per pair, occurrence/reference NULL, only where no printed link exists; no `citation_graph` view) and
`s2_citer_overlap(citer, n_seeds, seeds)`. `s2_records.citing_unresolvable` stores citers S2
lists without a paperId; the forward skip rule is `count == stored + unresolvable`.
`s2_fetch` results report `duplicate_seeds` (two publications with one `s2_id`). `cited_by`
adds `source` "s2" rows (`include_s2=false` hides, `offset` pages, `total_printed` /
`total_s2_only`; purpose/stance stay printed-only), `publication` adds `s2_cites`.
Validated on a copy of the live corpus: 8,586 citers -> 2,381 to existing publications,
6,205 stubs; of 14,098 edges 1,889 printed-duplicate skipped, 3,295 s2 to existing, 8,914 s2
to stub; 2,984 citers cite two or more seeds (1,693 stubs).

Schema v8 (query output compaction): `publications.state` is `finalized` for published papers (was the workflow status; v8 backfills `ready_to_finalize*`). Query MCP tools return compact tables `{columns,rows}` (empty columns dropped, constants in `const`, scores 3 significant digits), `sql` rows are arrays, `analysis` payload is JSON, `schema()` is one line per table (`full=true` = JSON), `publication(full=true)` adds the manifest, an explicit `limit` caps chain input; coordinator tools return compact strings; query server instructions are a short pointer to `guide`.

Schema v7 (S2 stores everything): `s2_records` and `s2_citing` gain `raw` (full S2 paper
object) plus typed `oa_pdf_url`, `is_open_access`, `oa_status`, `venue`, `publication_date`,
`publication_types`, `fields_of_study`, `reference_count`, `abstract`, `s2_url` (`s2_citing` also
`external_ids`, `citation_count`). Requested fields: externalIds, openAccessPdf, isOpenAccess,
citationCount, referenceCount, influentialCitationCount, venue, publicationVenue, journal,
publicationDate, publicationTypes, fieldsOfStudy, s2FieldsOfStudy, url, abstract (all in `raw`).
Every `s2_stub` has an `s2_records` row (`match_method` NULL, filled from `s2_citing`; written by
`s2_identify_citers`, so `rematch` backfills old stubs without network). `s2_fetch(mode="refresh")`
re-fetches all fields for all stored S2 ids via POST /paper/batch. `publication().external.s2` and
`cited_by` S2 rows show `oa_pdf_url` (preprints already used stub records).

S2 preprints guard and pacing: `s2_fetch(mode="preprints")` refuses without `ids` (error "preprints needs ids") unless `all=true` (`--all` in `scripts/s2_fetch.py`); with `ids` (publication ids incl. `s2_<id>` stubs, or S2 ids) it downloads exactly those PDFs to `inbox/` and reports per id downloaded / no_oa_link / already_ingested / already_in_inbox / error. Request spacing is `PAPERCLAW_S2_MIN_INTERVAL` seconds (default 1.05, key or not; forwarded by `.mcp.json`); retry/backoff unchanged.

Query CLI: `paperclaw` (`src/paperclaw_mcp/cli.py`, entry point in pyproject) is a read-only TSV/`--json` twin of the paperclaw-query tools over `QueryService`, plus `paperclaw cap` (60 lines / 6000 chars, overflow to `$TMPDIR/paperclaw/outN.tsv`). The MCP query server is unchanged; the CLI usage section lives in `prompts/query.md`.

## Task payload cap and failed-task settling

- Every task-tool reply is capped at `PAPERCLAW_MAX_TASK_PAYLOAD_CHARS` (default 16000). `get_task` for a citation_contexts or summaries task whose assignment is too large returns `assignment.paged` with line-window `pages`; `read_task_lines` then returns the page's slice of the assignment (`assignment`), cuts windows at a line boundary (`next_start`) and shrinks oversized strings with a truncation marker. No server-side task splitting; existing pending tasks page without re-creation.
- A task that exhausts attempts (failure, `cannot_complete`, lease expiry) is accepted in degraded form on the next `ingest_continue`/`ingest_resume`; a `failed: <reason>` comment is stored in `revision_comments` and listed in `review[].comments`. `ingest()` may start a new run while older runs are unfinished. Coordinator replies are compact JSON strings (`shape_reply`: empty fields dropped, `next.instruction` only when the action changed); `review` is an overview table and the coordinator tool `review_detail(revision_id, task_id, code)` returns grouped issues, matches and comments (`full_review=true` for all revisions).
- `PAPERCLAW_AUTO_FINALIZE=1` finalizes ready revisions through `finalize_revision`; failures become `failed: auto-finalize ...` comments (no retry).

## Task payload cap, paging and shards

- Reply cap default 45,000 chars (`PAPERCLAW_MAX_TASK_PAYLOAD_CHARS`), up to
  `PAPERCLAW_MAX_PARALLEL_PAGES` (4) pages per turn. `instructions` are never shortened;
  an oversized citations reference list becomes a `bibliography` page index
  (`regions`, `ids_in_order`) read through `read_task_lines`; `omitted` names dropped parts.
- Reads may cover any line (`context-only` header flag outside the task ranges); only
  `allowed_ranges` accept markup.
- Citation/summary shards are sized by `PAPERCLAW_WORKER_CONTEXT_TOKENS` (100,000): chars/3.5,
  minus prompt and reference table, 15% margin, divided by a stage factor (2.0/1.2/1.3).
- Real-paper fixture `tests/fixtures/real_papers/`; `tests/test_live_headless.py` is `-m live`.

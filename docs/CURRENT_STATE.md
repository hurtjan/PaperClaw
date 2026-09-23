# PaperClaw MCP — Current State

> **Last updated:** 2026-09-22
>
> **Status:** Staged ingestion now continues from citation aggregation through
> bounded citation-context and source-grounded paper/section-summary tasks.
> Accepted bundles can be finalized into the separate queryable corpus through
> the coordinator API. The service suite and synthetic fixture runner are the
> verification surfaces; real-PDF extraction and live isolated MCP worker
> dispatch remain unverified.

## Reading and update rules

Pair every section with the same section in `GOAL.md`. Use `implemented` when
code/configuration exists; use `verified` only for behavior exercised on its
actual surface. Replace obsolete claims rather than preserving a diary.

## Section index

| Section | Current-state subject |
|---|---|
| `runtime` | Local server/configuration/inbox state |
| `orchestration` | Persistent run, lease, round, and fragment behavior |
| `ingest` | PDF import and staged artifacts |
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
with corpus finalization and focused test coverage**. A stable PDF produces immutable source and
normalization artifacts, structure-boundary markup, bibliography indexing and
optional-field enrichment, server-aggregated citation output, exact-source
citation contexts, and paper/section summaries with mandatory evidence anchors.
The revision reaches `ready_to_finalize` or
`ready_to_finalize_with_warnings` after required task work reaches terminal
accepted state. `finalize_revision` then publishes the immutable bundle into a
separate corpus database; ingestion completion and publication are distinct.

Checked-in tests exercise staged task execution, citation/context/summary
aggregation, exact source-scope rejection, retries, finalization, and corpus
readback. The synthetic runner simulates workers through normal service task
contracts. It does not demonstrate a real Docling PDF import, host-enforced
worker isolation, or stdio MCP worker dispatch.

## Section: runtime

**State:** `implemented`; checked-in fixture-based service coverage

### Present

`paperclaw-coordinator` and `paperclaw-task` are FastMCP stdio applications.
Both construct `IngestService(Settings(...))` from `PAPERCLAW_PROJECT_ROOT`,
`PAPERCLAW_DEBUG`, and `PAPERCLAW_TASK_LEASE_SECONDS`. The standalone
`paperclaw-query` stdio server constructs `QueryService` with
`Settings.corpus_database`; it opens the corpus projection, not the workflow
database. `Settings` uses `inbox/`, `data/paperclaw.duckdb`,
`data/corpus.duckdb`, and `data/artifacts/`; `PAPERCLAW_CORPUS_DATABASE` may
override the corpus path. Database mutations use short-lived locked DuckDB
transactions.

The importer uses Docling with OCR disabled and table-structure detection
enabled. It records Docling name/version, page count, and `source_complete` for
text-producing imports. Per-run debug JSONL is enabled by `ingest()` by default;
pass `debug=False` to opt out. Process-wide debug is enabled by
`PAPERCLAW_DEBUG=1`. Coordinator and task MCP requests, results, and errors are
traced automatically; explicit host dispatch and lifecycle events are written
only by `record_run_event`. Token-named fields are redacted.

### Verification

Checked-in tests exercise service lifecycle behavior with fixture extraction.
They do not provide proof of a real Docling PDF extraction, stdio MCP startup,
or isolated worker dispatch.

## Section: orchestration

**State:** `implemented`; checked-in focused lifecycle coverage

### Present

`ingest()` creates a persistent run, scans the inbox, and returns a metadata-only
snapshot, cookbook, and next action. `ingest_status()` discovers unfinished runs;
`ingest_resume()` recovers only expired or unleased running tasks; and
`ingest_continue()` records constrained host outcomes. The server derives
`runnable`, `waiting`, `blocked`, or `completed` from persisted task state. An
empty ready list while a claim is live is `waiting`, not completion.

A task uses `blocked`, `pending`, `running`, `retry_required`, `accepted`,
`accepted_with_warnings`, or `aborted` state. A task has at most eight attempts
in each phase. The accepted bibliography index phase resets the task's attempt
count before it enters enrichment. If the same diagnostic family recurs twice
for unresolved fragments, the server can safely degrade the remaining work to
`accepted_with_warnings` without discarding the accepted-content snapshot.

A worker acquires a task-specific token, reads only server-scoped addressed
ranges, may renew its lease, and submits incremental markup fragments or one
complete structured JSON response. Retried markup submissions contain only
unresolved fragments; structured retries replace the whole invalid object.
For every returned ready task, the host sends only its exact
`worker_instruction` to that entry's `worker_agent`, without inherited
coordinator context or evidence.
`outcome=continue` directs a
worker to reacquire the same task for its next phase; it is not terminal. Each
submission is recorded append-only, while the task's `accepted_content` is the
current merged snapshot used by retries and aggregation. Stored task state and
server-derived phase progress, rather than host prose, are canonical.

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
incremental retry retention, per-phase eight-attempt limits, repeated-diagnostic
degradation, and worker-report non-authority. They do not verify host tool
isolation.

## Section: ingest

**State:** `implemented`; checked-in fixture-based service coverage

### Present

The scan skips non-PDFs and symlinks, rejects a file whose size or mtime changes
during reading, SHA-256 deduplicates source bytes, and writes immutable
`source.pdf`, `raw.txt`, and sequentially addressed `normalized.txt` beneath the
revision ID. Intake creates `source_id`, `ingest_id`, and `revision_id`; each
queued unit has a `task_id` and a task-specific claim token while leased.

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

### Verification

Checked-in fixture-based tests cover staged import, structure, bibliography
indexing and enrichment, citation aggregation, source reconstruction, and
completion. They do not demonstrate real-PDF Docling extraction.

## Section: markers

**State:** `implemented`; checked-in focused coverage

### Present

Markup is source-preserving and XML-like. All markup is paired `pc-*` markup;
removing accepted markers reconstructs the prior accepted source, including
physical line boundaries.
Structure markup uses `pc-title`, `pc-author`, `pc-year`, `pc-heading`, and
`pc-bibliography`. `pc-bibliography` carries an enumerated bibliography-region
type, making bibliography boundaries explicit.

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
crossings, out-of-scope content, and changes to upstream accepted markup. Valid
non-overlapping fragments survive subsequent retries in the task's
accepted-content snapshot.

### Verification

Checked-in tests cover marker validation, source reconstruction, scoped
submission, same-line bibliography headings, flexible IDs, and citation
`ref`/`refs`.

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

**State:** `not_started`

No schema or API exists for canonical paper IDs, aliases, identifiers, or stubs.
The present source, ingest, revision, and flexible bibliography IDs are workflow
identifiers only.

## Section: matching

**State:** `not_started`

No candidate index, normalizer, scorer, decision history, or current-match
projection exists.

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
Re-finalizing identical bytes is idempotent and changed bytes are rejected.
Canonical matching, stub promotion, representative selection, and correction
history remain deferred.

## Section: cleaning

**State:** `not_started`

No scan, issue model, preview, or controlled repair path exists.

## Section: query

**State:** `implemented bounded read API`; standalone MCP wiring added

The coordinator retains its existing literal publication search and
publication, citation, summary, and analysis readback tools. The dedicated
`paperclaw-query` server exposes `schema`, bounded read-only `sql` (default
maximum 50 rows), `search` (default 20, capped at 100), `publication`,
`citations`, `summaries`, and `analysis`; the same schema is available as the
`paperclaw://schema` MCP resource. All methods read `Settings.corpus_database`.

Example flow: call `search("climate", limit=10)`, select a returned
`publication_id`, then call `publication(publication_id)`,
`citations(publication_id)`, `summaries(publication_id)`, or
`analysis(publication_id, kind="claim")`. For tabular exploration, inspect
`schema` and run a bounded query such as
`SELECT publication_id, title FROM publications LIMIT 10` with `max_rows=10`.
The projection offers local read access to preserved corpus records; it does
not provide canonical reference-graph traversal, matching, aliases, inferred
relationships, bulk export, or full-text/embedding search.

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
`source.pdf`, `raw.txt`, `normalized.txt`, `normalized.structure.txt`,
`structure.records.json`, `normalized.bibliography.indexed.txt`,
`bibliography.indexed.records.json`, `normalized.bibliography.txt`,
`bibliography.records.json`, `normalized.citations.txt`, `citations.json`,
`citation_contexts.json`, `summaries.json`, and `manifest.json`. The enrichment
phase always writes its final artifacts, including empty context arrays, even
when no optional fields are present. Debug traces live under `data/debug/` when enabled.

## Section: mcp

**State:** `implemented`; worker-dispatch verification pending

The coordinator registers `ingest`, `ingest_status`, `ingest_resume`,
`ingest_continue`, `record_run_event`, `inbox_scan`, `task_list_ready`,
`finalize_revision`, `corpus_publication`, `corpus_citations`, and
`corpus_summaries`, `corpus_analysis`, and `corpus_search`. The
task server registers exactly `get_task`, `read_task_lines`, `submit_task`, and
`renew_task_lease`. The separate `paperclaw-query` server registers `schema`,
`sql`, `search`, `publication`, `citations`, `summaries`, and `analysis`, plus
the `paperclaw://schema` resource. Its SQL tool is restricted to read-only
queries with a row limit.

The task server has no list, status, scan, arbitrary artifact, database, or SQL
surface. `get_task` returns `task_unavailable` for an unknown, unavailable, or
exhausted task. `renew_task_lease`, `read_task_lines`, and `submit_task` return
`stale_claim` for an unknown task or any invalid, expired, or superseded claim.
A current unexpired claim token is otherwise required for renewal, scoped
evidence reads, and submission.

The checked-in `paperclaw-worker-mini`, `paperclaw-worker-standard`, and
`paperclaw-markup-worker` OMP profiles each configure the host allowlist as
exactly those four task MCP tools. Other profile formats require the host to
enforce that allowlist and to report an isolation blocker if it cannot;
instructions and a read-only sandbox alone do not enforce isolation. No
checked-in verification demonstrates worker dispatch.

## Section: repository

**State:** `implemented`; worker-dispatch verification pending

The package contains server and service lifecycle code; structure, bibliography,
citation, markup, and patch validation/derivation modules; persistence, artifact,
debug, and prompt modules; two MCP configurations; three worker profile variants
(mini, standard, and markup); and focused tests. The staged rewrite is
implemented in that existing layout. There is no migrations directory, external
coordinator/worker split module, generic models module, or separate ingest module.

## Section: invariants

**State:** `implemented`; checked-in focused coverage

1. PaperClaw is the sole canonical writer for its workflow database and artifacts.
2. Imported source bytes are immutable, SHA-256 deduplicated, and never passed as
   base64 through normal MCP calls.
3. Submission records are append-only and accepted artifacts are create-once;
   each task's accepted content is its current replaceable snapshot.
4. Workers submit source-grounded incremental markup or whole structured task
   responses; the server validates scope, exact anchors, coverage, identities,
   persistence, and canonical aggregation.
5. Removing accepted `pc-*` markers reconstructs the prior accepted source.
6. The server canonicalizes flexible local bibliography IDs to unique `bib_*`
   handles; those handles never identify a canonical database paper.
7. A task ID selects one revision unit and phase; a live claim token gates scoped
   evidence reads, renewal, and submission.
8. Expired or superseded claims cannot mutate canonical state.
9. Valid accepted fragments survive retries in the accepted-content snapshot.
   Repeated same-family diagnostics can safely reach `accepted_with_warnings`
   within the eight-attempt limit for that phase.
10. Run completion means required staged and aggregate work reached a terminal
    accepted state. Corpus publication occurs only through explicit finalization.

## Section: deferred

**State:** `planned`

No canonical identity, matching, cleaning, arbitrary SQL/query language, or
correction workflow exists. No HTTP transport, OCR, graph convenience surface,
bulk export system, generic write-SQL tool, or destructive merge path belongs to
this slice.

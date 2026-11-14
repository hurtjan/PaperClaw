# PaperClaw MCP — Project Direction

> **Historical (marked 2026-11-14).** This describes the direction at the time of the staged
> rewrite and has not been kept up. Its tool lists and "deferred" items are out of date. For the
> current layout see `ARCHITECTURE.md`.

> **Status:** Intended scope aligned to the implemented staged-ingestion rewrite.
> Source and observed MCP behavior take precedence. End-to-end stdio and Docling
> runtime verification of this rewrite remains pending.

## Reading and update rules

Read the matching section in `CURRENT_STATE.md` before changing a subsystem.
This document defines the contract; `CURRENT_STATE.md` records implementation
and verification state. Keep section names synchronized. Replace obsolete
claims rather than keeping a design diary.

## Section index

| Section | Intended scope |
|---|---|
| `runtime` | Local stdio services and owned state |
| `orchestration` | Persistent runs, claims, rounds, and restricted workers |
| `ingest` | PDF import through aggregated citation artifacts |
| `markers` | Source-preserving XML-like markup fragments |
| `citations` | Bibliography index/enrich and citation-shard aggregation |
| `identity` | Publication identifiers; no aliases or stubs |
| `matching` | Link-only reference-to-publication matching |
| `revisions` | Imported revision lifecycle |
| `integration` | Corpus publication with reference links |
| `cleaning` | Corpus repair — deferred |
| `query` | Read-only corpus SQL — deferred |
| `data` | Workflow store and immutable artifacts |
| `mcp` | Coordinator and task-tool boundaries |
| `repository` | Current module layout |
| `invariants` | Guarantees enforced by this slice |
| `deferred` | Explicitly absent functionality |

## Section: runtime

### Purpose

Run local MCP processes that own workflow state and canonical artifact writes
without depending on one agent host.

### Decisions

- Version 1 uses two local stdio entry points: `paperclaw-coordinator` and
  `paperclaw-task`. There is no HTTP listener or remote access.
- `Settings` resolves `inbox/`, `data/paperclaw.duckdb`, and
  `data/artifacts/` beneath one project root. Every mutation uses a short-lived
  DuckDB connection under one project-wide file lock.
- The extractor is Docling with OCR disabled and table-structure detection
  enabled. Unreadable or textless PDFs fail explicitly; OCR is deferred.
- Each import records extractor name/version, page count, and a `source_complete`
  boolean on its revision. The importer does not classify conversion completeness
  beyond successful text extraction.
- `ingest()` persists per-run JSONL tracing by default; pass `debug=False` to
  opt out. `PAPERCLAW_DEBUG=1` additionally enables process-level tracing.
  Traces are local private data and redact token-named fields. Host dispatch and
  lifecycle events appear only through explicit `record_run_event` calls.

## Section: orchestration

### Purpose

Keep queue state, evidence access, validation, and canonical writes on the
server while a host coordinates bounded workers.

### Flow

```text
PDF in inbox/
  → coordinator calls ingest()
  → server persists a run and returns its cookbook
  → host verifies exact worker-tool isolation
  → host dispatches only each ready task's worker_instruction to its worker profile
  → worker claims the task, reads only its scoped evidence, and submits fragments
  → outcome=continue means reacquire that same task for its next phase
  → server preserves accepted fragments and reports `accepted_fragment_count`;
    `get_task` retains the task's full static `source.allowed_ranges` on retry
    rather than exposing only unresolved locations
  → structure boundaries identify bibliography regions and their type
  → bibliography indexes, then always enriches optional fields on the same task
  → source-range citation shards are server-aggregated
  → terminal staged work produces ready_to_finalize
```

### Decisions

- The coordinator receives metadata and task IDs, never paper evidence or claim
  tokens. It passes only the exact `worker_instruction` returned for a ready
  task to that task's worker; the instruction directs the worker to call
  `get_task(task_id)`.
- Before dispatch, the host must enforce an exact allowlist of `get_task`,
  `read_task_lines`, `submit_task`, and `renew_task_lease`. A prompt, profile,
  or read-only filesystem sandbox is not enforcement. If unavailable, report
  `capability_unavailable` through `ingest_continue`; do not dispatch a broader
  worker. The only exception is a run started with `isolation_waiver=True`,
  which the server accepts only for a prepared synthetic live-ingestion root;
  its workers are told so in their instruction and must still use only those
  four methods and their one assigned task.
- The server owns persistent run membership. `ingest_status` discovers
  unfinished runs; `ingest_resume` recovers only expired or unleased claims and
  never resets rounds or steals a live claim.
- Base stages are `structure`, `bibliography`, and `citations`. Bibliography uses
  `phase=index` then `phase=enrich` on one task. Citation shards are stored as
  internal identities such as `citations:0001`, while workers see
  `stage=citations`, `phase=main`.
- A task moves through `blocked`, `pending`, `running`, `retry_required`,
  `accepted`, `accepted_with_warnings`, or `aborted`. Each task phase has at most
  eight attempts. Bibliography `index` → `enrich` resets attempts, so each phase
  may use up to eight attempts. When the same diagnostic family recurs twice for
  unresolved fragments, the server safely degrades the remaining work to
  `accepted_with_warnings`.
- `outcome=continue` is a worker instruction, not a terminal completion report:
  the worker reacquires the same task and completes its next phase under a new
  valid claim.
- Workers submit incremental fragments. The server retains valid accepted
  fragments and reports `accepted_fragment_count`; a later failure cannot replace
  accepted content. `get_task` continues to expose the task's full static
  `source.allowed_ranges` rather than only unresolved locations.
- Retry responses expose canonical source text and compact code-specific
  correction instructions. Internal diagnostics retain detailed validation data;
  worker responses omit expected/received payloads.
- A worker completion report is not acceptance. Persisted task state, accepted
  fragments, and server-derived phase progress are canonical.

## Section: ingest

### Purpose

Produce source-grounded, revision-local structure, bibliography, and aggregated
citation artifacts from a PDF. This slice does not create canonical paper
identities or publish to a corpus.

### Flow and outputs

```text
PDF in inbox/
  → immutable source import and SHA-256 deduplication
  → Docling extraction to raw.txt
  → deterministic normalization and addressed normalized.txt
  → structure-boundary markup and structure records
  → bibliography index, then optional-field enrichment on the same task
  → source-range citation shards and server aggregation
  → reference matching after bibliography acceptance (server auto decisions,
    worker tasks only for the uncertain band) → matches.json
  → aggregate citation artifacts and ready_to_finalize
```

`source_id`, `ingest_id`, and `revision_id` are generated at intake. Every
queued unit has a `task_id`; a live worker receives a task-specific claim token.
The artifact directory is `data/artifacts/<revision_id>/`; source bytes,
accepted phase outputs, and aggregate outputs are create-once.

### Decisions

- Scans ignore non-PDFs and symlinks, reject sources changing during copy, and
  deduplicate exact source bytes.
- Normalization converts line endings to LF, strips trailing whitespace per line,
  and writes exactly one trailing newline. Address prefixes are evidence
  metadata, not source content.
- Structure markup establishes source-preserving document boundaries. It marks
  bibliography regions and their enumerated type so bibliography work is bounded
  to explicit regions rather than inferred from a global pass. The type is a
  validated declaration and worker hint; indexing observes entry style, and an
  incompatible observed type can resolve to `mixed`.
- Bibliography indexing produces `normalized.bibliography.indexed.txt` and
  `bibliography.indexed.records.json`. After index acceptance, enrichment is
  always scheduled on the same task; its acceptance writes
  `normalized.bibliography.txt` and `bibliography.records.json`, including when
  the enrichment is empty.
- Citation work is partitioned into source-range shards. Shards may progress
  independently, but the server alone orders and aggregates accepted shard
  fragments into revision-level citation artifacts.
- Workers submit incremental fragments. The server validates each fragment and
  preserves prior accepted fragments and unsubmitted source. On retry, workers
  receive the full static assigned ranges and `accepted_fragment_count`, not a
  reduced list of only unresolved locations.
- `ready_to_finalize` means all required staged work reached `accepted` or
  `accepted_with_warnings`, including citation aggregation. It is not
  finalization, integration, publication, or proof of annotation quality on a
  real paper.

## Section: markers

### Purpose

Allow workers to add source-preserving inline markup through bounded, addressed
fragments.

### Decisions

- Markup uses paired XML-like `pc-*` opening and closing markers. Structure
  markup is `pc-title`, `pc-author`, `pc-year`, `pc-heading`, and
  `pc-bibliography`; `pc-bibliography` carries an enumerated bibliography-region
  type.
- Bibliography markup is `pc-bib` with a locally unique flexible `id` in the
  `bib_*` family. Its optional metadata markers are `pc-label`, `pc-author`,
  `pc-year`, `pc-title`, `pc-venue`, `pc-volume`, `pc-issue`, `pc-pages`,
  `pc-doi`, and `pc-arxiv`.
- Citation markup is `pc-cite` using either one `ref` or multiple `refs` local
  bibliography IDs. These identifiers are revision-local and never canonical
  paper IDs.
- A fragment is anchored to its assigned addressed source window. Structure
  matching is exact; downstream bibliography and citation work may use permitted
  whitespace-only variance and is rendered with canonical source whitespace.
- A worker may submit independent non-overlapping fragments only within its
  scoped read and task phase. Out-of-scope content, ambiguous anchors, crossings,
  malformed markers or unsupported attributes, invalid citation-handle syntax,
  and overlap are rejected. Bibliography entry ID proposals are canonicalized or
  replaced, including malformed proposals.
- Removing accepted markers reconstructs the prior accepted source exactly,
  including physical line boundaries. A later phase cannot remove or change
  accepted upstream markup. Valid accepted fragments persist across retries.

## Section: citations

### Purpose

Derive revision-local bibliography records and citation occurrences through
indexed bibliography processing and source-range citation aggregation.

### Decisions

- Bibliography indexing consumes structure-marked text and is limited to marked
  `pc-bibliography` regions of the declared type. It produces local `pc-bib`
  records and any optional nested metadata fields.
- Bibliography enrichment always runs as `phase=enrich` on that same task after
  index acceptance. All enriched fields are optional; acceptance writes
  `normalized.bibliography.txt` and `bibliography.records.json` even when no
  fields are added, without changing indexed source spans, bibliography IDs, or
  structure boundaries.
- Citation shards consume the accepted revision-local bibliography reference
  catalog and may add only `pc-cite` markup inside their assigned source range.
  They cannot add or alter structure boundaries or bibliography entries.
  Citations inside bibliography regions are rejected.
- A populated `ref` or `refs` ID resolves only when it names an accepted local
  bibliography record in the revision; otherwise the aggregate retains an
  unresolved occurrence.
- The server orders and aggregates accepted citation shards, then derives
  revision-scoped occurrence IDs, visible text, source units, offsets, section
  links, resolution state, `citations.json`, and `manifest.json`. Workers submit
  markup fragments, never canonical JSON records.

## Section: identity

A publication is identified by its `publication_id`. External identifiers
(DOI, arXiv, S2, PMID, PMCID, archived legacy ids) are lookup rows in
`publication_identifiers`, unique per scheme and value. There are no aliases,
stubs, readable canonical IDs, or merges. Intake IDs and flexible bibliography
IDs remain workflow-local. A duplicate ingest of the same work is either
skipped or published separately with a `same_work` relation.

## Section: matching

Matching is link-only (`docs/LINKING_DESIGN.md`): it adds `reference →
publication` link rows and never rewrites or creates publications or
references. The server normalizes, blocks, and scores candidates. It decides
auto matches and clear non-matches itself, and offers only the uncertain band
to restricted `matching` worker tasks. Those tasks choose from a frozen,
server-offered candidate set. The coordinator never judges matches. An
unmatched reference has no link. Corrections supersede links, never edit them.

## Section: revisions

Each imported source creates one immutable revision row with its source and
workflow IDs, extractor metadata, page count, `source_complete`, status, and
creation time. Required staged and aggregate work reaching `accepted` or
`accepted_with_warnings` moves the revision to `ready_to_finalize` or
`ready_to_finalize_with_warnings`. Representative selection, revision history
beyond task submissions, and finalization records are deferred.

## Section: integration

`finalize_revision` publishes a ready revision into the separate corpus
database in one transaction, together with its identifiers, matching keys, and
reference links. Before writing, it re-validates the matching decisions against
the current corpus. A self-match to an owned publication blocks it unless
`on_duplicate` says otherwise. Link invariants are checked before commit, and
any failure rolls the transaction back. Finalization always asks the user for
permission. Stub promotion and destructive merges are out of scope. Link
correction and rollback tools are planned.

## Section: cleaning

Corpus scans and controlled repairs are deferred because this slice does not
publish a corpus.

## Section: query

A consumer-facing read-only SQL interface, schema resource, query guard, and
output renderer are deferred. DuckDB is currently a private workflow store.

## Section: data

The workflow store owns source, revision, run, task, task-submission, worker,
bibliography, citation-shard, and aggregate-result state needed by the staged
pipeline. Task submissions are append-only. `tasks.accepted_content` is a
replaceable accepted snapshot and is cleared at bibliography `index` → `enrich`;
accepted artifacts are create-once. The server performs schema setup, task/phase
persistence, attempt accounting, and transaction locking.

Immutable revision artifacts live under `data/artifacts/<revision_id>/`:
`source.pdf`, `raw.txt`, `normalized.txt`, `normalized.structure.txt`,
`structure.records.json`, `normalized.bibliography.indexed.txt`,
`bibliography.indexed.records.json`, `normalized.bibliography.txt`,
`bibliography.records.json`, `normalized.citations.txt`, `citations.json`, and
`manifest.json`. The bibliography enrichment artifacts are written when the
enrichment phase is accepted, including for empty enrichment. Debug traces live
under `data/debug/` when enabled. Neither artifacts nor traces are task-MCP
resources.

## Section: mcp

### Coordinator tools

```text
ingest(debug=True)
ingest_status(run_id=None)
ingest_resume(run_id)
ingest_continue(run_id, worker_outcomes)
record_run_event(run_id, event, payload)
inbox_scan()
task_list_ready()
```

### Task tools

```text
get_task(task_id)
read_task_lines(task_id, start_line, end_line, claim_token)
submit_task(task_id, content, claim_token)
renew_task_lease(task_id, claim_token)
```

The task server has no list, status, scan, arbitrary artifact, database, or SQL
surface. A current unexpired claim token is required after task acquisition.
Reads are scoped to the assigned addressed evidence range and bounded by the
server. Unknown or unavailable task IDs passed to `get_task` return
`task_unavailable`; `renew_task_lease`, `read_task_lines`, and `submit_task`
return `stale_claim` for unknown tasks or invalid claims.

## Section: repository

`server.py` registers both MCP entry points. `service.py` coordinates lifecycle,
leases, staged task acceptance, and aggregation. The structure, bibliography,
citation, markup, and patch modules validate and derive source-preserving
results. `database.py` owns schema setup and transaction locking; `artifacts.py`
owns immutable publication.

## Section: invariants

1. PaperClaw is the sole canonical writer for its workflow database and artifacts.
2. Imported source bytes are immutable, SHA-256 deduplicated, and never passed as
   base64 through normal MCP calls.
3. Task submissions are append-only; `tasks.accepted_content` is a replaceable
   current snapshot cleared at bibliography `index` → `enrich`; artifacts are
   create-once.
4. Workers submit source-grounded incremental fragments; the server validates,
   persists, and derives canonical records and aggregates.
5. Removing accepted `pc-*` markers reconstructs the prior accepted source.
6. Flexible local bibliography IDs use the `bib_*` family and never identify a
   canonical database-paper ID.
7. A task ID selects one revision unit and phase; a live claim token gates scoped
   evidence reads, renewal, and submission.
8. Expired or superseded claims cannot mutate canonical state.
9. Valid accepted fragments survive retries within their task phase. Repeated
   same-family diagnostics can safely reach `accepted_with_warnings`; each task
   phase has at most eight attempts.
10. Run completion means required staged and aggregate work places each revision
    in `ready_to_finalize` or `ready_to_finalize_with_warnings`; it never implies
    publication or corpus integration.

## Section: deferred

Not in the current goal: OCR; aliases, stubs, and stub promotion; representative
revisions; HTTP/remote transport; external identifier lookups (Crossref, OpenAlex, ROR, ORCID; Semantic
Scholar is allowed only as the explicit on-request `s2_fetch` pull, never during
ingestion, matching, finalize or queries); semantic enrichment beyond optional bibliography
enrichment; statistics surfaces; bulk exports; and destructive paper merges.
Planned but not yet implemented: reverse matching (existing corpus references →
a newly ingested paper), link correction/rollback/relink tools, and corpus-wide
cleaning.

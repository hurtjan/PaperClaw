# Architecture

How the code is laid out, how a paper moves through it, and the rules a change must keep.
For what each area currently does in detail, see `CURRENT_STATE.md`; for how to run things, see
the `README.md`.

## The idea in five sentences

A source file becomes a **revision**. The server cuts the work on a revision into **tasks**, one
per stage (or per slice of a long document). A worker agent pulls one task, reads the lines it is
given, and submits an answer in a small line-based format. The server validates the answer
against the source text; an accepted answer is written once as an artifact file and the next
stage becomes ready. When every stage is accepted, the revision is reviewed and **finalized**:
its artifacts are projected into the corpus database, which is what queries read.

## Words used everywhere

| Word | Meaning |
|---|---|
| run | one ingestion job over the inbox (or a maintenance job); table `ingest_runs` |
| source | one input file, identified by its SHA-256 |
| revision | one processing of a source; carries a status (`processing` … `ready_to_finalize`, `not_a_paper`, `removed`, `superseded`, `maintenance`) |
| stage | a kind of work: `front_matter`, `structure`, `bibliography` (index, then enrichment), `citations`, `citation_contexts`, `summaries`, `matching`, `identity_review` |
| task | one stage of one revision for one worker; states `pending`, `retry_required`, `running`, `blocked`, `accepted`, `accepted_with_warnings`, `aborted` |
| shard | a task that covers only part of a long document (line ranges or a subset of items) |
| unit | an addressable line of the source text, written `L1`, `L2`, … (`units.py`) |
| artifact | an accepted stage output, a write-once file under `data/artifacts/<revision>/` |
| claim, lease | `get_task` claims a task with a token for a limited time; the worker renews it; an expired claim is recovered |
| attempt | one submission round of a task; a task that uses up its attempts is settled (degraded or aborted) |
| offer | a ready task shown to the coordinator is marked offered for a short window so it is not handed out twice |
| finalize | publish a revision's accepted artifacts into the corpus |
| target revision | a revision that re-processes an existing publication instead of creating a new one (legacy re-run) |
| host dispatch | the coordinating session starts the worker agents itself; kept for debugging, tests and hosts without server dispatch |
| server dispatch | the coordinator server starts headless workers itself and reports digests |
| autopilot | the standard way to run: a server-dispatched run that continues alone and stops only at a **hold** (one revision needs a person) or a pause; the session can still inspect, steer and debug it |
| isolation waiver | permission, for the synthetic test root only, to run without per-worker isolation |

## Hosts and workers

Claude Code is the host in active use. The Codex and oh-my-pi configurations
(`.codex/`, `.omp/`) are kept in step but are not actively supported at the moment; they may be
again. The worker instructions are identical on all three hosts; only the model differs.

| Worker profile | Claude Code | Codex / oh-my-pi | Used for |
|---|---|---|---|
| `paperclaw-worker-mini` | Haiku, low effort | gpt-6-luna, low | front matter, structure, bibliography, citations |
| `paperclaw-worker-standard` | Haiku, medium effort | gpt-6-luna, medium | citation contexts, summaries, matching, identity review |
| `paperclaw-worker-strong` | Sonnet, low effort | gpt-6-luna, high | the last retry of any task; under autopilot, any task after one content failure |

Which profile a task gets is decided by the server (`task_rules._worker_agent_for`, autopilot
policy), never by the coordinator.

## A paper's way through the system

The step numbers are the ones the coordinator digest prints (`dispatch.STEPS`).

| Step | What happens | Main code |
|---|---|---|
| 1 import | file is read stably, converted to text (PDF in a child process, LaTeX offline), normalized, stored as `normalized.txt`; a revision and its first tasks are created | `service_imports.py`, `pdfconvert.py`, `latex.py`, `service_planning.py` |
| 2 structure | section hierarchy over the text lines; can declare the file not a paper | `structure.py` |
| side: front matter | authors and affiliations; see below | `front_matter.py` |
| 3 bibliography | reference list located and split, then each entry enriched with fields | `bibliography.py` |
| 4 citations | in-text citation occurrences tied to references | `citations.py` |
| 5 enrichment | citation contexts (purpose, stance, claim) and section/document summaries | `citation_contexts.py`, `context_cut.py`, `summaries.py` |
| 6 matching | each reference is offered candidate publications from the corpus; the worker links or declines | `matching.py`, `service_matching.py` |
| 7 finalize | review, then projection into the corpus | `service_finalize.py`, `corpus.py` |
| 8 identity | maintenance runs that re-check suspected duplicate publications | `identity_review.py`, `service_identity.py` |

Each stage module is pure: it takes text and a submission and returns an accepted result or
diagnostics. `stage.py`, `patch.py`, `markup.py`, `units.py` and `diagnostics.py` are the shared
parts. The service decides when a stage runs and stores the outcome.

**Front matter has no step number** because it is beside the chain, not in it. Its task is
created when structure is accepted, runs in parallel with steps 3 to 6, and nothing waits for
it. If it fails or is declined, the revision still completes, with the warning
`front_matter_not_completed`, and finalize falls back to the author names from structure. If it
succeeds, finalize fills `publication_authors` and `publication_affiliations` from its records.
The step numbers are part of the digest format, so they are not renumbered.

### When the paper is already there

| Case | Caught at | What happens |
|---|---|---|
| the same file again | import | skipped silently; its SHA-256 is already in `sources` or in the corpus provenance |
| another file of a publication in the corpus, or of one that exists only as a stub (`s2_stub`, legacy stub) | matching, then finalize | the paper is matched against the corpus like one of its own references (the self match); autopilot holds the revision; finalize refuses with "is a duplicate of" until `on_duplicate` is `skip` (publish nothing) or `separate` (new publication plus a `same_work` relation) |
| duplicates nobody noticed | identity review run | pairs are judged by workers; applying the batch writes `same_work` / `not_same_work` relations |

A stub is never turned into the real publication, and nothing is merged. References that
already point at a stub are not re-pointed when the real paper arrives.

## Module map

### Servers and service

| Module | Role |
|---|---|
| `server.py` | builds the three MCP servers; every tool is a thin wrapper over a service call |
| `service.py` | defines `IngestService`, assembled from the `service_*.py` mixins below |
| `service_common.py` | constants and helpers shared by the service modules (`_traced`, `_capped`, prompts) |
| `service_runs.py` | coordinator entry points: `ingest`, `ingest_resume`, `ingest_continue`, `ingest_status`, `ready_tasks`, `s2_fetch`, `arxiv_fetch` |
| `service_imports.py` | import queue, extraction, normalization, converter thread |
| `service_planning.py` | creating tasks: shards, assignments, prompts |
| `service_tasks.py` | worker side of a task: claim, payload, paging, lease renewal |
| `service_submit.py` | `submit_task`: validate, accept or reject, aggregate shards, complete the revision |
| `service_matching.py` | matching tasks: planning against the corpus, payloads, decisions |
| `service_snapshot.py` | run snapshots, next action, review views |
| `service_finalize.py` | attempts, settling, recovery, `finalize_revision`, auto-finalize |
| `service_identity.py` | identity-review runs |
| `service_legacy.py` | re-running legacy publications as target revisions (temporary) |
| `rerun.py` | re-run one stage of an unfinalized revision |
| `dispatch.py` | server dispatch: launch, watch and reap headless workers; digests |
| `autopilot.py` | autopilot policy, holds, escalation events, status file |
| `runwait.py` | background waiter a session runs to be woken by autopilot events |
| `ingest_store.py` | every SQL statement of the service against the ingestion database |
| `database.py` | ingestion database schema, `locked_connection`, file compaction |
| `service_archive.py` | per-paper state files; finished papers leave the ingestion database |
| `artifacts.py` | write-once artifact files |
| `task_rules.py` | error type and the "task is ready" rule shared by service, dispatcher, autopilot |
| `worker_replies.py`, `diagnostic_fixes.py` | what a worker sees: compact diagnostics with fix instructions, assignment wire form |
| `config.py`, `debug.py`, `synthetic.py` | settings from the environment, trace files, synthetic-root proof |
| `prompts/*.md` | all instructions for workers, the coordinator and the query guide |

### Corpus and matching

| Module | Role |
|---|---|
| `corpus.py` | `CorpusStore`: corpus schema and migrations, finalize projection, links, removal, ranking |
| `matching.py` | pure scoring, offers and decision parsing for reference → publication links |
| `identifiers.py` | pure normalizers for identifiers, names, titles, printed references |
| `identity_review.py`, `identity_review_legacy.py` | duplicate re-verification; the legacy part is temporary |
| `s2.py`, `arxiv.py` | Semantic Scholar and arXiv access, only on explicit request |
| `migration.py`, `transplant.py` | one-off: legacy corpus import and legacy re-run transplant |

### Query

| Module | Role |
|---|---|
| `query.py` | `QueryService`: read-only facade over the corpus |
| `commands.py`, `reading.py`, `grounding.py`, `sessions.py`, `cmdbase.py` | the read commands, each defined once |
| `engine.py`, `chain.py`, `chain_graph.py`, `tablechain.py`, `rows.py` | the small script language of `run`: pipelines, row chains, citation-graph steps |
| `search_index.py` | rebuildable full-text index in its own file |
| `visibility.py` | the one rule for which publications a result may show |
| `guide.py`, `cli.py` | the query guide; `paperclaw index` (search index) and `paperclaw tidy` (ingestion database) |

Dependency direction: `server` → `service*` → stage modules, `ingest_store`, `corpus`. Stage
modules and `matching`/`identifiers` import no database code. `ingest_store` imports only
`task_rules`. The query stack imports `corpus` read paths only and nothing from the service.

## The two databases

| | Ingestion database | Corpus |
|---|---|---|
| File | `data/paperclaw.duckdb` | `data/corpus.duckdb` |
| Holds | runs, revisions, tasks, submissions, match and identity decisions, run policy, comments | publications, sections, references, citations, contexts, summaries, links, texts |
| Written by | every coordinator and task call | finalize, removal, identity apply, S2 writes |
| Read by | the same calls | the query server, the search index build, matching planning |
| SQL lives in | `ingest_store.py` | `corpus.py` |

The ingestion database is working state. The corpus is the product; an autopilot run backs it
up before it is allowed to finalize on its own.

Finalize writes where a paper came from into the corpus, as `publication_revisions.provenance`:
the source file (SHA-256, name, size, extractor, pages), the run, the package version and git
commit, per stage the tasks, attempts, prompt hashes and worker profiles, and the model and
effort of each profile. Import reads the source hashes from the corpus as well, so a file that
was published is not imported again even when the ingestion database is new.

The ingestion database holds only papers that are being worked on. A paper leaves it in two
steps, and its rows are kept as one file in the paper's own folder,
`data/artifacts/<revision_id>/ingestion_state.json.gz`:

1. **At finalize** every row of the revision is written to that file, then the bulky ones are
   cleared (`ingest_store.slim_finalized_revision`): match candidates, assignments and
   decisions, except the self match and forward matches to a revision that is not published
   yet (`rev:` targets), and the text of submissions and accepted task content. A failed
   clean-up is logged and reported as `cleanup_error`; the paper is published regardless.
2. **After its run** the remaining rows are written to the file and deleted
   (`service_archive.archive_finished`). This happens at the start of every new run and with
   `paperclaw tidy`. A revision goes when none of its runs is still working (no open task, no
   queued import, and for an autopilot run the `done` report is out) and it is published, or
   removed, not a paper or superseded. Revisions that wait for a decision stay. Afterwards the
   file is rebuilt when most of it is free space, because DuckDB never shrinks a file.

What stays per archived paper is one row in `archived_revisions` (revision, run, outcome,
publication, source name and hash): import uses the hash, and tools answer "archived, published
as ..." instead of "unknown revision". Run rows (`ingest_runs`, policy, run-level reports) stay
too; they are a few rows per run. `paperclaw tidy --restore <revision_id>` inserts a paper's
rows again from its file.

While a run works, its finalized papers keep their small rows (tasks, comments, worker
records): the run's status, the autopilot's counts and late worker reports read them.

Deleting the ingestion database loses the papers that are not finalized yet (finalize needs
their status, match decisions and artifacts), and the ledger of archived revisions; a removed or
not-a-paper file would then be imported again. Published papers lose nothing.

Papers finalized before provenance existed carry only the revision id (and `origin` for
legacy imports) in the corpus.

### Locks

DuckDB allows one read-write process per file. Each worker has its own task-server process, so
access is serialized like this:

- **Ingestion database.** `database.locked_connection` takes an exclusive file lock, opens the
  database, runs one transaction, closes, unlocks. Time spent inside `with self._database():`
  is time every other worker waits. Compute outside, write inside.
- **Corpus.** Writers take a file lock. Readers open read-only without it and retry briefly if
  a writer has the file. A long read blocks finalize; a long write blocks queries.
- **Order.** Never open the corpus while holding the ingestion-database lock unless the code
  at that point already does (matching planning does). Never the other way round.

## Rules a change must keep

1. A worker submission is never trusted: every accepted line is checked against the source text
   or the offered set.
2. Artifacts are write-once. A corrected result is a new revision or a re-run stage.
3. Matching only adds or declines links. It never merges, aliases or promotes publications.
4. Finalize is the only path from the ingestion database into the corpus.
5. No network access in ingestion or query paths. `s2.py` and `arxiv.py` are imported lazily
   from their two entry points only (`tests/test_s2_isolation.py`).
6. Tool names, table and column names, artifact file names, diagnostic codes and the worker line
   formats are interfaces: prompts, stored data and running workers depend on them.
7. The worker profiles in `.claude/agents`, `.codex/agents` and `.omp/agents` must stay
   identical in text (`tests/test_host_profiles.py`).
8. One-off code (`migration.py`, `transplant.py`, `service_legacy.py`,
   `identity_review_legacy.py`, most of `scripts/`) is kept separate so it can be removed when
   its job is done. Do not build on it.

## Adding things

**A coordinator tool.** Add the method to the fitting `service_*.py` mixin, put its SQL in
`ingest_store.py`, wrap it in `server.py` with a docstring written for the calling agent, and
decide in `.claude/settings.json` whether it is pre-allowed or asks each time.

**A stage.** Write the prompt in `prompts/`, the pure `accept_*` function in its own module, the
task creation in `service_planning.py`, the acceptor in `service_submit.py` (`_acceptor` table),
the artifact names in `service_common._STAGE_ARTIFACTS`, the step number in `dispatch.STAGE_STEP`,
and the projection in `corpus.py`. Add one synthetic end-to-end test before unit tests.

**A query command.** Define it once in `commands.py` (or `reading.py` / `grounding.py`); the MCP
`run` tool and the script engine pick it up from the registry. Document it in
`prompts/query.md`.

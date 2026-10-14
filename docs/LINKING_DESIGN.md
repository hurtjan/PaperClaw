# Reference linking — design (link-only)

> **Status (2026-10-10):** implemented for forward matching, the corpus link
> layer, the legacy backfill, link commit in `finalize_revision`, and the
> `references`/`cited_by` query surface. Reverse matching (cited_by of a newly
> ingested paper by existing corpus references), `link_status`, and repair tools
> are not implemented. Verified on fixtures and on copies of the real corpus and
> workflow root only; no live worker has judged a matching task yet.
> Replaces the 2026-09-30 draft (stubs, aliases, promotion), which is withdrawn.

## Principles

- **Link-only.** Matching inserts link rows (`reference → publication`). It
  never merges, aliases, promotes, or rewrites a `publications` or
  `bibliography_references` row. An unmatched reference has no link; no stub is
  created for it.
- **Server decides the certain cases, workers judge the uncertain band.**
  Candidate generation and scoring run on the server. Only references in the
  review band become worker tasks, and a worker may choose only from the closed
  candidate set the server offered. The coordinator never judges matches.
- **Corrections supersede links;** they never edit or delete them.
- **Two directions.**
  - Forward: one of this paper's references → a corpus publication.
  - Reverse: an existing corpus reference → this paper (not implemented yet).

## Data model

### Workflow DB (`paperclaw.duckdb`, `database.py`)

| Table | Content |
|---|---|
| `match_candidates` | Frozen offers per item: `revision_id, direction, item_id, target_id, score, signals, target, rank`. Retries and resume always see the same set. |
| `match_decisions` | One row per item, `UNIQUE(revision_id, direction, item_id)`: `decision match\|none, target_id, origin auto\|worker\|degraded, confidence exact\|probable\|NULL, score, signals`. |
| `match_assignments` | Fixes which items belong to a matching shard across retries. |
| `finalize_outcomes` | Records `on_duplicate='skip'` finalize outcomes. |

- `direction='forward'`: `item_id` is the revision's `reference_id`.
- `direction='self'`: `item_id='self'`, the ingested paper against the corpus,
  used for duplicate detection.
- `target_id` is a corpus `publication_id` or `rev:<revision_id>` for a same-run
  paper that is not finalized.
- `matches.json` (write-once artifact) holds `{document, summary, decisions[]}`.

### Corpus (`corpus.duckdb`, `corpus.py`, schema v2)

| Table | Purpose |
|---|---|
| `publication_identifiers` | `(publication_id, scheme, value, source, provenance)`, `UNIQUE(scheme, value)`. Schemes: doi, arxiv, s2, pmid, pmcid, legacy_id. Archived legacy ids become `legacy_id` identifiers of their canonical publication. |
| `publication_keys` | One row per publication: `title_key, title_prefix, first_author, year`. Blocking for forward matching. |
| `reference_keys` | One row per reference: `title_key, title_prefix, first_author, year, doi, arxiv`. Blocking for reverse matching. |
| `reference_links` | `(link_id, reference_id, publication_id, method, score, origin, confidence, status accepted\|superseded, supersedes, batch_id, created_at)`. |
| `publication_relations` | `same_work` only, for example a duplicate published separately. A relation, never a merge. |
| `link_batches` | Audit unit: kind `finalize\|legacy_import\|correction\|relink`. |
| view `citation_edges` | occurrence → reference → accepted link → publication. |

- **One accepted link per reference.** `reference_links.accepted_reference_id
  UNIQUE` equals `reference_id` while the link is accepted and is NULL once it is
  superseded. DuckDB ignores NULLs in UNIQUE, so the column acts as a partial
  unique index. `check_link_invariants` / `assert_link_invariants` also check
  identifier uniqueness, link targets, `supersedes` chains, batches, keys, and
  relations.
- Write transactions hold an exclusive lock on `<corpus>.lock`. Read-only opens
  never migrate and retry for up to 3 s on a lock conflict. Migration v1 → v2 is
  version-gated and idempotent. `publications` and `bibliography_references`
  keep their schema.
- **Link methods:** `doi, arxiv, title_author_year, worker_judged,
  legacy_import, manual`.
- **Link origins:** `auto, worker, degraded, legacy_import, manual`.

## Matching

1. **Normalize** (`identifiers.py`).
   - Text: HTML-unescape (Docling writes `&amp;`), NFKC.
   - DOI: strip the resolver prefix and `doi:`, strip trailing punctuation,
     lowercase.
   - arXiv: both id formats, and also `10.48550/arXiv.*` DOIs.
   - `title_key`: ASCII, no stopwords, no spaces or punctuation, so "fi ve"
     equals "five".
   - `title_prefix`: the first five words.
   - First-author last name, in either name order.
   - `parse_reference(printed)` fills missing fields at plan time, and worker
     fields win. Existing write-once artifacts are therefore never rewritten.
2. **Block** with SQL, never by scanning every row.
   - Exact DOI, arXiv or S2 in `publication_identifiers`.
   - Exact `title_key`, or the same `title_prefix`.
   - The same first author with year ±2.
   - Plus same-run revisions whose structure is accepted, as `rev:<id>`
     targets.
3. **Score** with `matching.score_pair`.
   - Identifiers: DOI, S2 and arXiv +4 each.
   - Title similarity +5, +3.5, +2 or +1 at 0.97, 0.90, 0.80 and 0.70. A
     matching title prefix adds +0.75, only when the title score is not strong.
   - Authors: first author +0.5, plus tiers by author overlap; author points
     are capped at 1.5.
   - Year difference of 0, 1 or 2 adds +0.5, +0.3 or +0.1.
   - Gates that drop a candidate: conflicting S2 ids, a year gap over 2 with no
     identifier, or no title and no author agreement.
4. **Bands** on the best score.
   - Auto match: a score of 6.0 or more, or a unique exact DOI/arXiv hit.
   - Worker task: 3.5 up to 6.0, with at most 5 offers of 3.5 or more.
   - Below 3.5: `none`.
   - If several targets share one exact identifier, the item goes to review.
   - The thresholds are constants in `matching.py`.

## Worker protocol

- **Stage and tasks.** The stage is `matching:NNNN`: at most 20 items per task,
  worker tier `paperclaw-worker-standard`, dependent on the bibliography task.
  Tasks exist only for review-band items. If nothing needs judging, the server
  aggregates at once.
- **`get_task` payload.** It returns the references and the frozen candidates
  per item: target id, score, signals, title-similarity band, shared authors,
  year difference, and title, authors, year and DOI.
- **Response lines.** `@@<item>@@ [match] @@<target>@@ [exact|probable]` or
  `@@<item>@@ [no]`. Every assigned item appears exactly once, and a target that
  was not offered for that item is rejected. Retries, leases and resume work as
  in the other stages.
- **Degrade.** After the last attempt, valid worker lines are kept. Each
  remaining item becomes `match` if its stored top score is 6.0 or more, else
  `none`, with origin `degraded`.
- **Locked corpus.** If the corpus is locked at planning time, the revision is
  marked `matching_pending`. `ingest_continue`, `ingest_resume` and `ingest()`
  retry it. A missing corpus, or one still at v1, yields no candidates.
- **Completion.** `_complete_revision` sets `ready_to_finalize*` only when
  `citation_contexts.json`, `summaries.json` and `matches.json` exist.
  `ingest()` re-opens ready revisions that predate the matching stage.
- **Review.** `ingest_status.review` shows decision counts by origin, every
  `probable` match, and the self result.

## Commit in `finalize_revision`

- **Prerequisite.** `matches.json` is required.
- **Re-validation against the current corpus:**
  - A target that no longer exists is dropped and reported under `dropped`.
  - `rev:<B>` becomes `pub_B` if B is finalized, otherwise the link is
    deferred.
  - A `none` item with a now-unique exact DOI/arXiv hit becomes an auto link.
- **One transaction** with the publication writes:
  - `publication_identifiers`; conflicts are reported, never raised.
  - `publication_keys` and `reference_keys`.
  - `reference_links`. The method comes from the signals; a worker decision
    gives `worker_judged`.
  - One `link_batches` row of kind `finalize`.
  - `assert_link_invariants` runs before commit, and any failure rolls the
    whole transaction back.
- **Deferred same-run links.** Corpus finalize reads the workflow
  `match_decisions` read-only. Whichever paper of a pair finalizes second
  inserts the waiting link, so the order does not matter.
- **Duplicates.**
  - A self `match` to an owned publication blocks finalize.
  - `on_duplicate='skip'` writes nothing to the corpus.
  - `on_duplicate='separate'` publishes and adds a `same_work` relation.
  - Owned means having a `publication_revisions` row whose `workflow_status`
    is not `legacy_imported`. A self-match to a legacy publication is not a
    duplicate.
- **Result.** `finalize_revision` returns `links` with these counts and lists:
  `created`, `by_method`, `by_origin`, `deferred`, `resolved_deferred`,
  `deferred_links`, `dropped`, `identifiers`, `identifier_conflicts`,
  `duplicate_of` and `batch_id`. `deferred_links` and `dropped` are omitted when
  empty, and `by_method`/`by_origin` when empty.

## Legacy backfill

`uv run python -c "from pathlib import Path; from paperclaw_mcp.migration import backfill_reference_links; print(backfill_reference_links(Path('PATH'), apply=False))"`
runs `migration.backfill_reference_links` (script removed 2026-10-14). It is a dry run by default; `apply=True` runs
in one transaction and ends with an invariant check.

What it writes:
- Identifiers from the legacy paper columns. arXiv ids found in the DOI column
  are stored as arXiv identifiers.
- `legacy_id` identifiers for archived ids.
- Keys for every publication and every legacy reference.
- One accepted `legacy_import` link per legacy reference, in batch
  `batch_legacy_import`.

It is idempotent: a second `--apply` adds nothing. On a copy of the real corpus
it wrote:
- 38,285 identifiers.
- 40,502 publication keys and 53,628 reference keys.
- 53,628 links.
- The one shared legacy DOI (`10.1016/j.jedc.2026.105313`) is reported as a
  conflict.

The live `data/corpus.duckdb` was backfilled on 2026-10-10 with the same
counts. The backup is in `data/backups/2026-10-10-pre-backfill/`.

## Query surface

- **`citations(publication_id)`.** Each occurrence carries
  `references[].target_publication_id`.
- **`references(publication_id)`.** The bibliography in order, each entry with
  its link, or null.
- **`cited_by(publication_id, limit=200)`.** Citing references through accepted
  links, paginated with `total` and `truncated`.

On a v1 corpus all three return null links or an empty result and create
nothing. The query server tools are named `references` and `cited_by`; the
coordinator mirrors are `corpus_references` and `corpus_cited_by`.

## S2 citer identification

Semantic Scholar citers (`s2_citing`, written only by the explicit `s2_fetch`) are identified
with publications like references are: `s2_citer_links` rows are append-only with method
(`doi`, `s2_id`, `title_author_year`, `stub`), confidence (`exact` for DOI / S2 id, `probable`
for the title rule `works_agree`), status, `supersedes` and a `link_batches` batch; one accepted
row per citer. No match gives an `s2_stub` publication `s2_<s2_id>`; stubs are never edited,
merged or promoted, carry no bibliography or reference links, and are hidden from `search`
while no accepted row points at them. `s2_fetch(mode="rematch")` writes a superseding row only
when a strictly better target (exact over title over stub) appears. `citation_edges` (with a `source` column printed|s2) unions
printed links with S2 edges that have no printed counterpart; no weights.

## Not implemented

- **Reverse matching (`matching_cited_by:NNNN`).** It would match a new paper
  against `reference_keys` of unlinked or legacy-linked corpus references. A
  new link supersedes a legacy one, with an optional `same_work` relation.
- **`link_status(revision_id)`** as a coordinator preview.
- **Repair tools.** `link_correct`, `link_batch_rollback` and `corpus_relink`.
  A legacy-wide fuzzy cleanup also needs corpus-scoped tasks.
- **External lookups.** Crossref and OpenAlex are out of v1. Semantic Scholar is the one exception, and only on explicit request (`s2_fetch` / `scripts/s2_fetch.py`): it stores evidence in `s2_records` / `s2_citing` and may add link-only `reference_links` rows with `origin = 's2'`; ingestion, matching, finalize and queries never call it.
- **Threshold tuning.** 6.0 / 3.5 stay as is until real worker results exist.

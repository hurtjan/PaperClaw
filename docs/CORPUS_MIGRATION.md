# Corpus projection and legacy migration

`data/paperclaw.duckdb` remains the private workflow store.  Corpus publication
uses a separate database, normally `data/corpus.duckdb`, and never changes the
workflow database or an imported legacy database.

The standalone `paperclaw-query` MCP server reads this corpus database. Start it
from the project root with `uv run paperclaw-query`, or use the checked-in
`.mcp.json` registration, which launches the same command over stdio. Install
the project first with `uv sync`.

By default, `Settings.corpus_database` resolves to `data/corpus.duckdb` beneath
`PAPERCLAW_PROJECT_ROOT` (which defaults to the process working directory). To
query an imported or otherwise separate corpus, set
`PAPERCLAW_CORPUS_DATABASE=/absolute/path/to/legacy-corpus.duckdb` in the
environment inherited by the MCP process before starting it. The workflow
database remains `data/paperclaw.duckdb`; changing the corpus path does not
switch that database or publish anything automatically.

Example query flow:

1. Call `guide()`, then `run("search climate --limit 10")` and select a
   returned `id`.
2. Call `run("pub ID")`, `run("citations ID")`, `run("summaries ID")`, or
   `run("analysis ID --kind claim")`.
3. For tabular inspection, run `run("schema")`, then:

   ```sql
   SELECT publication_id, title FROM publications LIMIT 10
   ```

   Pass it as `run("sql \"SELECT publication_id, title FROM publications LIMIT 10\"")`.

The query server provides a bounded local view of the corpus projection. Its
search is BM25 over the sidecar index `data/search.duckdb` (built by
`paperclaw index`; substring fallback without it), and its SQL results are
row-limited and read-only. It does not implement canonical reference-graph
traversal, alias or match resolution, relationship inference, or graph
analytics. Use the preserved projection tables and their provenance fields to
inspect imported and newly published records without treating legacy
relationships as newly verified facts.

| Capability | Legacy production store | New corpus projection |
| --- | --- | --- |
| Paper metadata and bibliography | `papers` plus extraction files | `publications` and `bibliography_references` from accepted artifacts |
| Citation occurrences and context | one `citations` table conflates edges, context, and purpose | occurrence, reference-link, context, and relationship tables are separate |
| Section summaries | `sections.summary`, generally without source anchors | source-grounded new summaries; legacy summaries marked unanchored |
| Matching and aliases | identifiers, aliases, duplicate scripts | deferred; a bibliography handle is never canonical identity |
| Query and graph tools | legacy MCP/query library | standalone local query MCP with bounded search, read-only SQL and record reads; canonical reference-graph tools remain deferred |

The reference's untracked `ingest_next` prototype is useful fixture inspiration,
especially its occurrence and section identifiers, but is not treated as the
production migration source. The source of record is the legacy DuckDB store.

`CorpusStore.finalize_revision()` imports only a workflow revision with status
`ready_to_finalize` or `ready_to_finalize_with_warnings`. It requires the
create-once structure, bibliography, citation, context, summary, and manifest
artifacts; the manifest must declare `citation_contexts` and `summaries`, even
when a paper has no citation contexts. The operation is transactional and
refuses to replace a revision finalized from different artifact bytes.

The legacy migration defaults to a read-only dry run:

```sh
python -m paperclaw_mcp.migration \
  --source /path/to/lit.duckdb --target data/legacy-corpus.duckdb
```

The production copy was completed and verified on 2026-09-22 with:

```sh
.venv/bin/python -m paperclaw_mcp.migration \
  --source /Users/jhurt/Documents/claw_testing/PaperClaw/data/db/lit.duckdb \
  --target data/legacy-corpus-20260922-migrated.duckdb --apply
```

Its source SHA-256 is
`b67985ab9194f0c5b2df58376ba21207980f67b00d829655b47d0458810286f7`.
All 15 base tables and 348,639 rows were preserved exactly: a bidirectional
`EXCEPT ALL` comparison between every source table and its replica returned no
differences. The query projection contains 40,502 publications and 75,260
citation occurrences. It contains 11,105 of 11,262 section rows and 22,489 of
22,921 claim/keyword/topic/methodology/question rows because the omitted rows
refer to paper IDs absent from `papers`; all 589 such orphan rows remain intact
and queryable in the type-preserving replicas.

Add `--apply` only with a fresh target path.  The migrator opens the source
DuckDB read-only, copies every base table into a type-preserving `legacy_<table>`
replica, records the original table catalog and source SHA-256, and builds a
queryable projection. `legacy_rows` is retained as an unused compatibility
table for earlier small-import layouts; the replicas are the preservation layer.
Legacy citation source anchors, context boundaries, and relationship semantics
are unavailable in the old schema, so imported rows explicitly use
`legacy_unanchored` / `legacy_unverified`; no anchors or relationships are
invented.  The migration report gives source table counts before any write.
It checks the source SHA-256 again before committing. All legacy base-table
rows are retained in those replicas; section summaries, citation quote/purpose/
explanation fields, and claims/keywords/topics/methodology/questions also have
queryable projections. Citation quotes are retained as legacy context text,
with a null source range.

The new projection covers source-preserving bibliography references, citation
occurrences, optional citation contexts, document/section summaries, and
generic analysis records. The query MCP provides bounded access to this
projection, but it does not yet provide canonical identity, candidate
matching, deduplication, stub promotion, full-text/embedding search,
legacy-compatible graph analytics, or semantic relationship inference. The
old production schema conflated edge, context, and purpose rows, so these remain
clearly labeled legacy data instead of being reclassified as newly verified
facts.

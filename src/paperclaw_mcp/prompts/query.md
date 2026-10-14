# PaperClaw corpus query guide

This is the usage guide for the `paperclaw-query` MCP. It is authoritative for
answering questions about papers, literature and data in the PaperClaw corpus.
Everything here is read-only.

## Scope rule

- Answer corpus, paper, literature and data questions through these tools only.
- Before reading or searching anything outside them (local files, the web,
  other databases), ask the user and say what you want to read and why, even
  when the location seems obvious.
- If the corpus has nothing relevant, say so and ask. Do not widen the search
  yourself.
- Subagents you start for corpus work must be given these rules and told to call
  `guide` first.

## Tools

- `guide()`: returns this text.
- All tools return one compact JSON text. JSON-typed columns (authors,
  manifest, source_units, evidence, provenance, payload, fields, and JSON
  columns in `sql` results) are real JSON values, not strings. Only
  `citations`, `references` and `cited_by` omit null-valued keys; there an
  absent key means null.
- `search(query, limit=20)`: case-insensitive substring match over titles,
  publication ids and revision ids (limit 1-100). `query` is a string or a
  list of strings (union, deduplicated). Search with the broadest term first,
  or pass several terms as a list. Returns
  `{"columns":["id","year","first_author","n_authors","state","title"],"rows":[[...]],"total":N,"truncated":bool}`;
  `id` is the publication_id (use `publication` for full authors and revision
  id). Start here to find a paper.
- `publication(publication_id)`: projected metadata for one publication, or null.
  When Semantic Scholar data was stored on the user's request it also carries
  `external` (see below); queries never call Semantic Scholar.
- `citations(publication_id)`: the paper's in-text citation occurrences, in
  order. Repeated mentions of the same reference are separate occurrences and
  are kept. Each occurrence lists the references it points to, with
  `target_publication_id` (absent when the reference is not linked to a corpus
  paper), plus `context` (`before`/`current`/`after` sentence blocks with
  `source_units` and `text`; `before`/`after` are null at paragraph edges) and
  the judged `purpose`, `stance`, `claim`, `confidence`. All five (and
  `context`) are absent on occurrences ingested before this layer existed.
- `references(publication_id)`: the paper's bibliography in order. Each entry
  carries its accepted `link` to a corpus publication (key absent when unlinked) and
  `contexts`: its in-text mentions, each with `occurrence_id`, `context`,
  `purpose`, `stance`, `claim`, `confidence`.
- `cited_by(publication_id, limit=200, include_contexts=False, include_s2=True, offset=0)`:
  corpus publications whose references link to this paper (`source` "printed"),
  then, unless `include_s2=false`, publications that Semantic Scholar says cite it
  and that have no printed link (`source` "s2", `method`, `confidence`, `state`;
  `state` "s2_stub" marks a stub publication created from S2 data, title/year/authors
  from S2 only). `total` = `total_printed` + `total_s2_only`; `offset` pages through both.
  `by_purpose`/`by_stance` are printed-only (S2 has no contexts). Returns `total`,
  `truncated` (limit 1-1000) and `citing` rows with citing_publication_id,
  title, year, reference_id, link method, origin, confidence, score and the
  number of in-text occurrences. By default each row lists `mentions`, one
  `{occurrence_id, purpose, stance}` per in-text mention (compact). With
  `include_contexts=true` each row lists `contexts` instead, each mention with
  `context`, `purpose`, `stance`, `claim`, `confidence`, at most 3 per row;
  `contexts_truncated` is true when the row has more. `by_purpose` and
  `by_stance` count all judged mentions of all linked citing papers, not only
  the returned rows.
  `purpose` is one of background, method, data, tool_software,
  result_comparison, support, contrast_critique, extension, definition, other;
  `stance` is supporting, neutral or contrasting; `claim` is one sentence on
  what the citing paper attributes to the cited work.
- `external` (on `publication` and `cited_by`, only when stored): `s2`
  (`s2_id`, `citation_count`, `oa_pdf_url`, `is_open_access`, `oa_status`, `venue`,
  `publication_date`, `publication_types`, `fields_of_study`, `reference_count`, `url`,
  `external_ids`, `match`, `status`, `fetched_at`; stubs have one too; the full S2 object
  and abstract are in `s2_records.raw`/`abstract`, reachable with `sql`) and `citing` counts (`total`, `in_corpus`, `stubs`, `unidentified`,
  `unresolvable`: citers S2 lists without an id). The citers themselves are publications:
  list them with `cited_by` (S2 rows carry `oa_pdf_url` when known). `publication` also carries `s2_cites` (S2-only edges of
  that publication, stubs included).
  It is external evidence from the last explicit S2 pull, not printed data, and
  can be stale or incomplete; say so when you report it.
- `rank(seeds=None, limit=50, reverse=False, include_s2=True, exclude_seeds=True, states=None)`:
  PageRank over the citation graph (citing -> cited, distinct pairs, unweighted,
  computed per call, damping 0.85). `seeds` (publication ids; unknown ids are an
  error) personalize the ranking around those papers; none = whole corpus.
  `reverse=true` flips edges (see Ranking section). Zero-score nodes are omitted. `states` filters after ranking. Returns
  `columns` rank, id, score, state, year, first_author, title, in_printed,
  in_s2 (incoming edge counts), `rows`, plus `iterations`, `converged`,
  `nodes`, `edges`, `total`, `truncated`.
- `related(seeds, method="cocited", limit=50, include_s2=True)`: papers sharing
  links with ALL seeds. Columns rank, id, shared (count of shared linking
  papers or works), seeds (which seeds), state, year, first_author, title.

- `summaries(publication_id)`: `{"paper":{summary,evidence,status,provenance}|null,
  "sections":[{section_id,heading,summary,evidence,status,provenance}]}`.
- `analysis(publication_id, kind=None)`: preserved analysis records (including
  legacy ones), optionally filtered by `kind`.
- `schema()`: tables, views and columns of the corpus projection (also the resource
  `paperclaw://schema`). View `citation_edges` (printed rows, one per in-text occurrence, plus S2 rows with
  `source = 's2'`, one per pair, occurrence_id/reference_id NULL, only where no printed
  link exists; use `WHERE source = 'printed'` for printed only) and view `s2_citer_overlap(citer, n_seeds, seeds)` give the citation
  graph with S2 edges; `s2_citer_links` holds the citer identifications.
- Stubs: publications with `state = 's2_stub'` (id `s2_<s2_id>`) come from S2 only and
  appear in `search`/`sql`; filter on `state` (e.g. `state <> 's2_stub'`) when you want
  papers with printed data only. Stubs without an accepted S2 citer link are hidden from `search`.
- `sql(query, max_rows=50)`: one read-only SELECT. Exactly one statement, no
  external file access, `max_rows` 1-500; the result has `columns`, `rows`,
  `truncated`.

## Flows

- Find a paper: `search` by title words, DOI/arXiv-style identifier or id
  fragment, then `publication` with the returned `publication_id`. Several hits
  or none: report that, do not guess.
- What does X cite: `references(X)` for the bibliography; `citations(X)` when
  the in-text context or number of mentions matters.
- Who cites X: `cited_by(X)`. Check `truncated` and raise `limit` if needed.
  Only papers already in the corpus and linked appear; absence is not proof
  that nobody cites X.
- How is X cited: `cited_by(X)` gives `by_purpose`/`by_stance` over all
  judged mentions. For quotes, call `cited_by(X, include_contexts=true)` and
  quote `claim` and `context.current.text` from the `contexts` rows (at most 3
  per paper; use `sql` for more). For a bounded
  aggregate use `sql`, e.g. `SELECT x.purpose, x.stance, count(*) FROM
  citation_contexts x JOIN citation_occurrences o USING (occurrence_id) JOIN
  occurrence_references f USING (occurrence_id) JOIN reference_links l ON
  l.reference_id = f.reference_id AND l.status = 'accepted' WHERE
  l.publication_id = '<id>' GROUP BY ALL`. Judgments are model-made; null means
  not judged.
- What a paper says / evidence: `summaries(X)`, then `analysis(X, kind)`.
  Quote evidence anchors rather than paraphrasing beyond them.
- Tabular or aggregate questions: call `schema()` first, then a bounded `sql`.
  Example: `SELECT year, count(*) AS n FROM publications GROUP BY year ORDER BY
  year`. Select only the columns you need and prefer small `max_rows`. JSON
  columns can be read with DuckDB JSON functions.
- Authors and affiliations: `publication_authors(publication_id, position,
  printed_name, family_key, given, initials, orcid, email, affil_keys)` and
  `publication_affiliations(publication_id, affil_key, printed_text, norm_key)`.
  `family_key` is the diacritic-folded lower-case family name; `affil_keys` is a
  JSON list of the printed keys (`["1","2"]`) that join to `affil_key`.
  Affiliations are printed text only (no institution identity); papers without
  front-matter data have authors but no affiliations, and a lone unlabelled
  affiliation has `affil_key` `''`. A table may be missing on a corpus not yet
  migrated; then use `publications.authors`.
  - Papers by author: `SELECT p.publication_id, p.title, a.printed_name FROM
    publication_authors a JOIN publications p USING (publication_id) WHERE
    a.family_key = 'hurt' ORDER BY p.year`.
  - Authors of a paper with their affiliations: `SELECT a.position,
    a.printed_name, f.printed_text FROM publication_authors a LEFT JOIN
    publication_affiliations f ON f.publication_id = a.publication_id AND
    list_contains(from_json(a.affil_keys, '["VARCHAR"]'), f.affil_key) WHERE
    a.publication_id = '<id>' ORDER BY a.position`.
  - Papers by institution text: `SELECT DISTINCT publication_id, printed_text
    FROM publication_affiliations WHERE norm_key LIKE '%complexity science
    hub%'`. Spelling varies between papers; search with a few word fragments.
- Broad sweeps over many papers: split the work across parallel cheap
  subagents, one batch of publication ids each. Pass them these rules and tell
  them to call `guide` first.

## Ranking and related papers

- "Which papers matter most for topic/papers X?" -> find seed ids with `search`, then `rank(seeds=[...])`. Global `rank()` only for the whole corpus.
- Direction: forward (default) = influential works the seeds build on. `reverse=true` = newer works building on the seeds (citers), including surveys.
- "Which important papers are we missing / what newer work cites our seeds?" -> `rank(seeds=[...], reverse=true, states=["s2_stub"])`: stubs are papers known only from S2 (they are citers), i.e. ingest candidates. Forward ranking never gives stubs mass.
- "What else belongs with these papers?" -> `related(seeds, "cocited")` (cited together = same topic) and `related(seeds, "coupling")` (cite the same sources = similar approach / newer work).
- Always state seeds, include_s2 and that scores are relative within one call; never compare scores across calls. Ranking is citation structure only, not quality.

## Ids and semantics

- `publication_id` is the stable id for one publication; take it from `search`
  or from link targets, never invent one. A publication has one representative
  revision (`revision_id`).
- Records migrated from the older database use ids prefixed `legacy_pub_`. Their
  analysis is preserved but unverified (status `legacy_unverified`), and they
  may have no summaries or links.
- A null link target means the reference is not linked to any corpus paper. It
  does not mean the work does not exist.
- Links are link-only: they point from a reference to a publication and never
  merge or rewrite publications. Link `confidence` is `exact` or `probable`.
- On a corpus without the link layer, `references`/`citations` show null links
  and `cited_by` is empty.
- If the corpus database does not exist, the tools fail; say so rather than
  looking elsewhere.

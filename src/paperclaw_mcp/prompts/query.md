# PaperClaw corpus query guide
Job: answer corpus, paper and literature questions, read-only, from the corpus only. Ask the user before reading anything
outside it (files, web, other DBs), saying what and why. If nothing is relevant, say so; do not widen the search.
Subagents get these rules and this key, and call `guide` first.
Tools: `guide(topic)`, `run(script | [scripts], key=, input=)`, `start(label)` (new key). One key per research task, passed to subagents.
Terminal: `paperclaw run --key K '...'`, or `paperclaw <command>` for non-session commands.
Cheat sheet (`guide("commands")` has every flag and column):
- `search TERMS [--limit N --no-stubs]` papers by BM25; `passages Q [--in IDS|-] [--top N --by-pub --count]` full text -> id, src, snippet
- `read SRC` (`PUB`, `PUB:L12-L30`, `PUB:S<section_id>` from `outline`, `PUB:abstract`), `context PUB:L12 -n 5`, `section PUB SEC`, `outline PUB`
- `pub IDS|-`, `summaries ID`, `analysis ID [--kind K]`, `citations ID`
- `refs ID [--contexts]` what it cites; `cited-by ID [--printed-only --contexts]` who cites it
- `rank SEEDS [--reverse]` PageRank (reverse = newer work); `related SEEDS [--method cocited|coupling]`
- `sql "SELECT ..."` and `schema` (agent views first; `schema NAME...` gives columns); session: `unread PUB`, `progress`, `searches`; grounding: `cite SRC|-`, `check`
Stages (pipe tables): `where 'year > 2020'`, `sort -k2nr`, `cols a,b`, `unique c`, `count_by c`, `head N`, `tail N`, `py 'chain'`,
`ids`, `body`, `out N` (rest of a capped reply); text tools grep sed awk cut uniq wc tr. `-` as id = ids of the piped table.
`head N` gives N rows, `head -N` counts the header; awk/grep see the header line (use `where`, or `body | awk`).
No redirects, `$()`, variables or loops. Output is TSV, 60 lines max, then `-> out K`.
Recipes:
1. Topic to papers: `run("search 'carbon budget' --no-stubs --limit 20 | cols id,year,title")`
2. Claim to quote: `run("passages 'carbon budget' --top 5 | ids src | read -")` then `run("passages 'carbon budget' --top 3 | cite -")`
3. Graph, who builds on X: `run("search carbon | head 5 | cited-by - --printed-only | count_by citing_id | sort -k2nr | head 10")`
   seeds `run("rank PUB --reverse --limit 10")`, `run("related PUB --method cocited --limit 10")`
4. One paper: `run(["pub PUB", "summaries PUB", "outline PUB"])`
5. Counts: `run("sql \"SELECT year, count(*) AS n FROM papers GROUP BY year ORDER BY year\"")`
Cite rule: tag every claim `{src:<pub>:L<a>-L<b> "quote"}` (from `cite`; abstract claims `{src:<pub>:abstract "quote"}` after
`read PUB:abstract`); before reporting run `run("check", input=<draft>)` and fix each tag that is not ok. Subagent reports carry
tags; the main session checks them.
Views for `sql`: `papers`(publication_id, work_id, year, first_author, authors, n_authors, title, venue, abstract, doi, state,
source, representative_revision_id),
`lines`(publication_id, revision_id, line_no, text), `refs`(publication_id, reference_id, target_id, method, printed_text),
`cites`(citing_id, cited_id, source, n_occurrences), `summaries_all`(publication_id, scope, section_id, level, heading, summary).
Topics (`guide("<topic>")`): commands, graph, text, sql, chains, ids, session, cite.

## topic: commands
Every command, generated from the registry. `-` among the positionals reads ids from the previous stage (first id-like column:
id, publication_id, citing_id, target_id; `ids COL` or `--ids-from COL` pick another). Locators: `PUB:L12-L30`, `PUB:S<section_id>`.
`run(script)` takes up to 4 scripts as a list (sections `## [i/n]`). Commands chain with `|`, `;`, `&&`, `||` or newlines (max 16).
`paperclaw <cmd>` is the same as `<cmd>`; `--json` and `--py` exist only on the CLI.

{{COMMANDS}}

## topic: graph
Literature and topic questions run graph steps, not title search alone:
1. Seeds: `search` with several broad terms; take papers that fit and have printed data (state not `s2_stub` or `legacy_stub`;
   a paper with empty refs is a weak seed). `run("search stranded assets --no-stubs --limit 30")`
2. Expand: `refs SEED` (builds on) and `cited-by SEED --printed-only` (built on it). Papers that title search missed but
   several seeds share are the key finds: `run("search carbon | head 30 | cited-by - --printed-only | count_by citing_id | where 'n >= 2' | sort -k2nr | head 20")`
   Shared foundations: `run("search carbon | head 30 | refs - | where 'target_id' | count_by target_id | sort -k2nr | head 20")`
3. Widen: `related A B --method cocited` (cited together = same topic) or `coupling` (cite the same sources = similar approach);
   `rank A B` (forward = foundations the seeds build on), `rank A B --reverse` (newer work citing them, incl. surveys).
   Missing papers: `run("rank PUB --reverse --limit 50 | where 'state == \"s2_stub\"' | cols id,year,title")`: stubs are known from S2 only,
   i.e. ingest candidates. Forward ranking never gives stubs mass.
4. Debate: `cited-by X --contexts` rows carry purpose, stance, claim, text; quote `claim`/`text`: `run("cited-by PUB --contexts --with-contexts-only | where 'stance == \"contrasting\"' | cols citing_id,claim,text")`.
   Judgments are model-made and blank on legacy rows (then grep `text`). purpose: background, method, data, tool_software,
   result_comparison, support, contrast_critique, extension, definition, other; stance: supporting, neutral, contrasting.
5. Content: `summaries`, `analysis` for the papers you report.
Limits to state: links exist only for papers with printed data (stubs are targets only); S2 edges have no contexts; the graph
is unweighted; scores are relative within one call, never compare across calls; ranking is structure, not quality; state
seeds and options. Unlinked refs: `run("refs PUB | where 'not target_id' | cols reference_id,printed_text")` (null target = not in corpus, not nonexistent).
External S2 data (`pub` column `external`) is from the last explicit pull, can be stale; say so.

## topic: text
Find: `passages 'query' [--in IDS|-] [--top N] [--by-pub] [--count]` (BM25 over text lines; falls back to substring when the
index is stale or missing, noted as `# index ...`). Columns include `id`, `src` (`PUB:L12`), `section`, `snippet`, `score`.
Read: `read SRC` (window, ends with `# next: read ...`), `read PUB:L12-L30`, `read PUB:S<section_id>` (a section; ids from `outline`), `context PUB:L12 -n 5`,
`section PUB SEC`, `text PUB --lines 'L29-L46, L103'` (whole text, 200 lines per reply), `outline PUB` (sections with L-ranges).
Abstract: `read PUB:abstract` prints the whole abstract in parts (cells are cut at 300 chars in `sql`); also the way in for papers without full text.
Pipe hits into reading: `run("passages 'carbon budget' --top 5 | ids src | read -")`. Exact substring: `sql` on `lines`
(`WHERE text ILIKE '%term%'`). Reading is logged per key (`unread`, `progress`); stay on the key.
Revisions: only a paper's representative revision is shown; `refs`, `citations`, `summaries`, `outline` take `--revision R` to audit an older one (e.g. `legacy:<id>`).

## topic: sql
One read-only SELECT per `sql`, no files. Views: `papers` (one row per work, pipeline and legacy together), `lines`, `refs`,
`cites`, `summaries_all`; `schema` lists the agent views first, then other views and tables (kind, name, n_cols, columns);
`schema NAME...` gives the columns of the named ones (kind, table, column, type). A binder error lists close names and columns.
Examples: `run("sql \"SELECT first_author, count(*) AS n FROM papers GROUP BY 1 ORDER BY n DESC LIMIT 10\"")`;
`run("sql \"SELECT c.cited_id, count(*) AS n FROM cites c GROUP BY 1 ORDER BY n DESC LIMIT 10\"")`.
Authors: `publication_authors(publication_id, position, printed_name, family_key, given, initials, orcid, email, affil_keys)` and
`publication_affiliations(publication_id, affil_key, printed_text, norm_key)` (printed text only; a table may be missing on an
unmigrated corpus, then use `papers.authors`). Prefer commands over sql when one exists; select only needed columns.

## topic: chains
`py 'CHAIN'` runs a read-only row chain over the piped table; `r.<col>` or `r[1]` (1-based), None is empty. Steps joined by
dots, the first may be bare: `[a:b]` `head(n)` `tail(n)` `grep(re,i=True,v=True,col=)` `where(expr)` `sort("col"|"-col")`
`unique(col)` `count_by(col)` `cols(...)` `width(n)` `count()`. Expressions: `r.x`, comparisons, and/or/not, in, + - * /,
`num() len() lower() upper()`; no other calls, imports or lambdas. Graph steps (max 3 per chain, 50 ids, narrow with `[:30]`):
`refs("id")`, `cited_by("id","printed")`, `related("id")`, `rank("id","reverse")`, `pub("col")`.
Example: `run("search carbon | py '[:30].cited_by(\"id\",\"printed\").count_by(\"citing_id\").where(r.n >= 2).sort(-r.n)[:20]'")`.
Too slow or over a cap: narrow first. Prefer plain stages (`where`, `count_by`) where they suffice.

## topic: ids
- `publication_id` is the stable id for a publication: take it from `search` or link targets, never invent one. `legacy_pub_*`
  are migrated records: analysis preserved but unverified (`legacy_unverified`), maybe no summaries or links. `s2_<id>` are stubs.
- A null link target = the reference is not linked to a corpus paper (it may exist). Links are link-only and never merge
  publications; confidence is `exact` or `probable`.
- Absence in `cited-by` is not proof nobody cites X: only linked corpus papers appear.
- If the corpus database does not exist, tools fail; say so rather than looking elsewhere.

## topic: session
`start [--label T]` (MCP `start(label)`) returns a key; pass `key=` to `run`, and give it to subagents. `read`, `section`, `context`
log reads and `search`, `passages` log searches per key. `unread PUB` (line ranges not yet read), `progress [PUB...|-]`
(n_lines, n_read, pct, last_read), `searches [--last N]` (queries already run). Without a key one default per server applies.
`run(script, key=, input=)`: `input` text goes to the first command only (cap 200k); output over 60 lines is cut, `out K` shows the rest.

## topic: cite
Tag: `{src:<pub>:L<a>[-L<b>] "quote"}` (quote optional, at most 300 chars, `'` inside); for the abstract `{src:<pub>:abstract "quote"}`
(after `read PUB:abstract`; `check` matches the quote against the abstract). `cite -` also works on `read`/`context`/`section` output (locators from its lines). `cite SRC...|-` gives
`src tag` rows with the quote taken from the cited lines: `run("passages 'carbon budget' --top 5 | cite -")`.
`check` reads the draft as `run("check", input=<text>)` (CLI `run --input FILE check`) and returns `tag ok problem`: unknown
publication, line out of range, quote not found, quote found outside the range, malformed tags, plus `no tag` rows for untagged
paragraphs of 80+ chars. Fix every problem before reporting; the main session runs it on subagent reports too.

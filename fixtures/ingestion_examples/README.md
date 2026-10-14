# Draft whole-ingestion examples

These four fictional, compact source documents are human-readable examples for
the complete staged ingestion path: structure, bibliography indexing and
enrichment, citation aggregation, citation-context derivation, and a future
grounded summary. Each `expected/*.md` file records the exact intended
interpretation without prescribing a JSON schema or a task-submission format.

This is a compact synthetic specification suite with an executable
fixture-answer/service-level simulation: run
`uv run python scripts/run_synthetic_ingestion.py`. The runner uses trusted
fixture answers through ordinary service claims, reads, lease renewals, and
submissions, then finalizes to an isolated temporary corpus database and checks
readback. It is neither a model-quality evaluation nor proof of live
restricted-worker dispatch. For a reproducible Markdown run with real host workers,
see [the live-ingestion E2E guide](../../docs/LIVE_INGESTION_E2E.md).

## What is covered

| Input | Citation style and sharp case | Expected citation occurrences | Bibliography entries |
| --- | --- | ---: | ---: |
| `01_author_year_trial.txt` | author-year, semicolon cluster, repeated citation, uncited work | 2 (all resolved) | 3 |
| `02_numeric_warning.txt` | numeric multi-reference, single reference, unknown numeric label | 3 (2 resolved, 1 unresolved) | 3 |
| `03_ambiguous_author_year.txt` | duplicate author-year keys and a citation that must remain ambiguous | 2 (1 resolved, 1 unresolved) | 3 |
| `04_institutional_report.txt` | institutional report, adjacent author-year spans, unresolved missing reference | 3 (2 resolved, 1 unresolved) | 2 |

## Harness contract

1. Import an input as extracted plain text; preserve its source lines.
2. Submit source-preserving structure, bibliography, and citation annotations.
3. Compare the resulting records, counts, unresolved states, and cited text
   with the corresponding expected file.
4. Derive summary and citation-context artifacts from accepted source text,
   then compare their substantive contents with the stated expectations.

The expected summary is a claim-level target: it must preserve stated design,
denominators, results, and limitations. It must not convert associations,
administrative counts, or a model proposition into causal or behavioral facts.
Citation contexts use the complete sentence containing the span, plus the
immediately preceding and following source sentence when present. A final
context serializer may choose another representation, but it must retain those
boundaries and source locations.

The runner additionally creates a tiny in-memory bibliography-only case to
exercise an accepted empty citation stage. It deliberately submits one malformed
structured response and requires the server to return `retry_required` before
submitting the valid fixture answer.

All people, places, studies, and references in this directory are fictional.

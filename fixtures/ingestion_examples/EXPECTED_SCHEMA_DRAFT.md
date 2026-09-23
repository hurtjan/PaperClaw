# Draft machine-readable expectation interface

Each `expected/*.json` file is a fixture-side answer for a future service-level
harness. It deliberately uses logical `reference_key` values, rather than a
server-generated `bib_*` handle, because canonical local handles are a runtime
output. A harness may map each logical key to the resulting bibliography
record, then compare the expected occurrence map.

```json
{
  "schema_version": "draft-1",
  "execution_scope": {
    "service_simulation": "expected after source-preserving staged service processing",
    "live_restricted_worker_dispatch": "not_proven"
  },
  "document": {"title": "...", "authors": ["..."], "year": 2026,
               "sections": [{"name": "Methods", "line": 12}]},
  "bibliography": {
    "style": "author_year",
    "entries": [{"reference_key": "...", "cited": true}]
  },
  "citations": {
    "occurrence_count": 1,
    "resolved_count": 1,
    "unresolved_count": 0,
    "occurrences": [{
      "source_line": 1,
      "visible_text": "...", "source_sentence": "...",
      "reference_keys": ["..."],
      "resolution": "resolved",
      "context": {"previous": {"line": 1, "text": "..."},
                  "current": {"line": 2, "text": "..."},
                  "next": null}
    }]
  },
  "summaries": {"whole_paper": {"summary": "...", "evidence": [{"line": 1, "text": "..."}]},
                "sections": [{"section": "Methods", "summary": "...", "evidence": []}]}
}
```

`context` retains the immediately previous, current, and next sentence at its
source line. It is an anchored boundary contract, not a demand for a particular
context-artifact serialization. A null value means that no previous or next
sentence exists in the document. Citation rows are in source order and are
never deduplicated by sentence or section. `summaries` defines both a
whole-paper answer and section answers, each grounded by exact source text.
These outputs describe simulated service processing only: they provide no
evidence that an isolated live worker can execute the same work.

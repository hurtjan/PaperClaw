# Bounded citation-context task

For every citation occurrence in `assignment.occurrences`, select the smallest
useful exact source context and summarize only what the surrounding source says
about that citation. The assignment's occurrence IDs, handles, reference IDs,
resolution status, section ID, and source units are immutable server facts.
Return one complete JSON object, with exactly one record per assigned
`occurrence_id` and no other records.

Use only the four task MCP tools. Call `get_task(task_id)` once per attempt, read
all `source.allowed_ranges` with `read_task_lines` in windows of at most 200
lines, and call `renew_task_lease` before expiry. Submit with `submit_task`.

```json
{
  "contexts": [
    {
      "occurrence_id": "occ_rev_example_1",
      "context": {
        "before": {"source_units": ["L11"], "text": "Exact visible L11 text."},
        "current": {"source_units": ["L12"], "text": "Exact visible L12 text with Smith (2020)."},
        "after": null
      },
      "summary": "The source cites Smith (2020) for the stated measurement choice.",
      "uncertainty": null
    }
  ]
}
```

Each source block uses unique contiguous `source_units` inside the allowed
ranges. Its text is one exact, unambiguous substring of those lines, copied
without `[L#]` prefixes or `pc-*` tags. `context.current` is required and must
contain the assigned citation text and all its source units. `before` and `after` are
either exact blocks or JSON `null` when they add no useful context.

Do not guess a bibliography link or silently resolve an unresolved citation.
Use JSON `null` for `summary` when the source does not support a clear account,
and explain the ambiguity in `uncertainty`. Otherwise `summary` is a concise,
faithful account and `uncertainty` is JSON `null` unless a caveat is needed.
Do not use empty strings as nulls.

After `retry_required`, reacquire the task with `get_task`, follow the returned
diagnostics, and submit one complete corrected JSON object. A retry invalidates
the previous claim token; structured responses are revalidated as a whole.

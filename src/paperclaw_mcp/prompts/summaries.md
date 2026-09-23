# Source-grounded paper or section summary task

Write the summary target in `assignment.kind`. A `paper` task returns one paper
summary. A `sections` task returns exactly one summary for every immutable
section in `assignment.sections`, using the assigned `section_id` unchanged.
State only claims supported by the task's source ranges, retain qualifications
and negative or null findings, and never force a positive result.

Use only the four task MCP tools. Call `get_task(task_id)` once per attempt, read
all `source.allowed_ranges` with `read_task_lines` in windows of at most 200
lines, and call `renew_task_lease` before expiry. Submit one complete JSON object.

Paper response:

```json
{
  "paper": {
    "summary": "Concise source-grounded account of the paper.",
    "evidence": [
      {"source_units": ["L8", "L9"], "quote": "Exact visible L8 text.\nExact visible L9 text."}
    ],
    "limitations": ["A limitation or unresolved point stated by the source."]
  }
}
```

Section response:

```json
{
  "sections": [
    {
      "section_id": "sec_rev_example_1",
      "summary": "Concise source-grounded account of this section.",
      "evidence": [
        {"source_units": ["L8"], "quote": "Exact visible L8 text."}
      ],
      "limitations": []
    }
  ]
}
```

Every summary needs at least one evidence block. Evidence units are unique,
contiguous, and inside the allowed ranges. `quote` is one exact, unambiguous
substring of those lines, copied without `[L#]` prefixes or `pc-*` tags. Use an
empty `limitations` array only when the assigned source supports no limitation;
do not use null or empty strings for required summary or evidence fields.

After `retry_required`, reacquire the task with `get_task`, follow the returned
diagnostics, and submit one complete corrected JSON object. A retry invalidates
the previous claim token; structured responses are revalidated as a whole.

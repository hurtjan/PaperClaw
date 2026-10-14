# Source-grounded paper or section summary task

Write the summary target in `assignment.kind`. A `paper` task returns one paper
summary. A `sections` task returns exactly one summary for every immutable
section in `assignment.sections`, using the assigned `section_id` unchanged.
State only claims supported by the task's source ranges, retain qualifications
and negative or null findings, and never force a positive result.

Use only the four task MCP tools. Call `get_task(task_id)` once per attempt, read
all `source.allowed_ranges` with `read_task_lines` in windows of at most 200
lines, and call `renew_task_lease` before expiry. Each read must fit entirely
inside one allowed range: when there are several ranges (for example one per
section), read them one at a time, never a span that crosses two ranges or the
gap between them; such a read fails with `invalid_line_range`. Submit one
complete JSON object.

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
substring of the visible text of those lines. `read_task_lines` shows `[L#]`
prefixes and `pc-*` tags; never copy them: drop the prefix and remove each tag
but keep its inner text (`<pc-cite ref="bib_x">(Vale, 2021)</pc-cite>` becomes
`(Vale, 2021)`). Use an empty `limitations` array only when the assigned source
supports no limitation; do not use null or empty strings for required summary
or evidence fields.

After `retry_required`, reacquire the task with `get_task`, follow the returned
diagnostics, and submit one complete corrected JSON object. A retry invalidates
the previous claim token; structured responses are revalidated as a whole.
If the response is `confirmable` (for example a record you could not ground is
missing) and your submission is correct, resubmit it unchanged with
`confirm=true` instead of inventing content.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim.

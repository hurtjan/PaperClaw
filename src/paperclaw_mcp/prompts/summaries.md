# Source-grounded paper or section summary task

Write the summary target in `assignment.kind`. A `paper` task returns one paper
summary. A `sections` task returns exactly one summary for every immutable
section in `assignment.secs` (a table: `cols` names the columns, each row is one
section: `section_id`, `heading`, `role`, `lines` as `a-b`; older tasks list
`assignment.sections` objects with `source_units` instead), using the assigned
`section_id` unchanged.
State only claims supported by the task's source ranges, retain qualifications
and negative or null findings, and never force a positive result.

Use only the four task MCP tools. Call `get_task(task_id)` once per attempt, read
the `source.allowed_ranges` with `read_task_lines`, and call `renew_task_lease` before
expiry. The ranges are merged: usually one or two reads cover every section.
Submit one complete JSON object.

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
substring of the visible text of those lines. `read_task_lines` shows `L#<TAB>`
prefixes and `pc-*` tags; never copy them: drop the prefix and remove each tag
but keep its inner text (`<pc-cite ref="bib_x">(Vale, 2021)</pc-cite>` becomes
`(Vale, 2021)`). Use an empty `limitations` array only when the assigned source
supports no limitation; do not use null or empty strings for required summary
or evidence fields.

After `retry_required`, keep the same `claim_token` (no `get_task`), follow the returned
diagnostics, and send only `{"patch":[{"section_id":"...", "evidence":[...]}]}` with the corrected blocks (kind paper: `{"patch":{"evidence":[...]}}`); the server merges it into your last submission and revalidates the whole. Do not resend the full JSON. The claim token stays valid.
If the response is `confirmable` (for example a record you could not ground is
missing) and your submission is correct, resubmit it unchanged with
`confirm=true` instead of inventing content.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Response size cap: every task-tool reply is capped (about 16000 characters). If
`get_task` returns `assignment.paged`, the assignment is not inline: follow the
PAGED ASSIGNMENT rule in `instructions` and read each listed page with
`read_task_lines` (page 1 is in `first_read`). Never submit before every page is covered.

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

Context reading: you may read surrounding lines outside `source.allowed_ranges` (headings, footnotes, bibliography) with `read_task_lines`; they come back flagged `context-only`. Mark or submit only inside `source.allowed_ranges`. If `bibliography.paged` is set (or `assignment.paged`), fetch every listed region/page with `read_task_lines` calls in ONE turn (at most 4 in parallel).

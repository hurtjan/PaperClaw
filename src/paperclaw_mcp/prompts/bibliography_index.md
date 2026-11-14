# Bibliography entry-indexing task

The structure stage has already marked each bibliography region and classified
its likely type. Read every `source.allowed_ranges` range; these are the only
paper ranges available to this task. Locate every complete printed bibliography
entry and wrap it with one `<pc-bib>` element. Do not mark metadata fields yet.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the allowed ranges with `read_task_lines`, and renew the lease
before it expires.

**Never repeat markers already present in the source.** The lines you read may
already carry structure markers such as `<pc-bibliography ...>`,
`</pc-bibliography>`, or `<pc-heading>`. Add only `<pc-bib>` markers, and close
`</pc-bib>` right after the entry's last printed character. If the last entry
of a region ends with an existing `</pc-bibliography>` in the source, end your
fragment at `</pc-bib>` and leave that tag out; the server keeps it.

For a numeric bibliography:

```text
@@ [L33] @@
<pc-bib id="bib_1">- [1] Smith, J. 2020. Useful Evidence.</pc-bib>
```

For an author-year bibliography:

```text
@@ [L53] @@
<pc-bib id="bib_smith_2020">- [Smith, J. (2020). Useful Evidence.](https://example.org)</pc-bib>
```

For a multi-line entry, address its complete range and preserve every physical
line break:

```text
@@ [L61:L63] @@
<pc-bib id="bib_hale_2023">- Hale and Orr. 2023. Forecast
Preparation. Journal of Evidence.
https://example.org</pc-bib>
```

ID guidance:
- Always use the `bib_` prefix.
- Numeric labels use `bib_1`, `bib_2`, and so on.
- Alphanumeric labels use forms such as `bib_abc20`.
- Author-year entries use the first printed author and year, such as
  `bib_smith_2020`.
- Author-led entries may use `bib_smith`.
- Title-led entries may use a short title slug.
- The server normalizes malformed or duplicate IDs without rejecting otherwise
  valid source boundaries.

Rules:
- Copy the complete entry exactly, including Markdown bullets, brackets, links,
  URLs, labels, and punctuation.
- `<pc-bib>` must precede the first printed character, including `- `.
- `</pc-bib>` must follow the final printed character.
- Never copy an existing `pc-*` marker from the source into your fragment; add
  only `<pc-bib>` and `</pc-bib>`.
- Mark every complete entry in every allowed range.
- Add no author, year, title, venue, or citation markers during this phase.
- Valid fragments are retained between attempts. On `retry_required` keep the same
  `claim_token` (do not call `get_task`, do not re-read lines you already have) and
  resubmit only the corrected fragments. Submit only changed lines/fragments, never
  echo the whole range or the `</pc-bibliography>` wrapper.
- Never rewrite, correct, join, split, or omit source text.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

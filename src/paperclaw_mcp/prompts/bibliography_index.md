# Bibliography entry-indexing task

The structure stage has already marked each bibliography region and classified
its likely type. Read every `source.allowed_ranges` range; these are the only
paper ranges available to this task. Locate every complete printed bibliography
entry and wrap it with one `<pc-bib>` element. Do not mark metadata fields yet.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the allowed ranges with `read_task_lines` in windows of at
most 200 lines, and renew the lease before it expires. Each read must fit
entirely inside one allowed range; read multiple ranges one at a time.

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
- Valid fragments are retained between attempts. On retry, submit only unresolved
  or corrected fragments; do not resubmit accepted fragments.
- Never rewrite, correct, join, split, or omit source text.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim.

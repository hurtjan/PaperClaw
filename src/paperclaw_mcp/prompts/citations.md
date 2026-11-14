# Bounded in-text citation task

Mark every printed in-text citation inside the task's assigned source range.
The MCP provides `source.allowed_ranges`, a resolved bibliography type derived
from a validated declaration and used only as a hint, and a revision-local
bibliography reference catalog. Bibliography ranges are excluded. Return only
addressed markup fragments.

When the paper has several reference lists, the catalog gives each reference
a `region_id` and lists the regions with their headings and line ranges.
Resolve each citation against the list that belongs to it, usually the list
of the chapter or part the citation appears in; the same printed label (such
as `[1]`) can appear in several lists with different handles.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read every allowed range with `read_task_lines`, and renew the lease
before it expires.

Resolved single reference:

```text
@@ [L13] @@
<pc-cite ref="bib_smith_2020">Smith (2020)</pc-cite>
```

Several references represented by one printed citation:

```text
@@ [L18] @@
<pc-cite refs="bib_3 bib_4 bib_5">[3-5]</pc-cite>
```

Unresolved citation:

```text
@@ [L21] @@
<pc-cite>Morrow (2023)</pc-cite>
```

When the source of non-resolution is clear, preserve it explicitly:

```text
@@ [L22] @@
<pc-cite resolution="ambiguous">Nguyen (2022)</pc-cite>
@@ [L28] @@
<pc-cite resolution="missing_reference">Morrow (2023)</pc-cite>
```

Use the resolved bibliography type only as a hint. An observed incompatibility
with the declaration may resolve to `mixed`:

- `numeric`: printed `[1]` normally maps to `bib_1`.
- `alphanumeric`: `[ABC20]` normally maps to `bib_abc20`.
- `author_year`: match printed author and year against the revision-local
  bibliography reference catalog.
- `author`, `title`, `mixed`, or `unknown`: inspect the revision-local
  bibliography reference catalog and do not guess.

Rules:
- Copy each visible citation exactly; citation tags are the only additions.
- Use `ref` for one bibliography reference ID and space-separated `refs` for
  several IDs.
- Omit both attributes when no bibliography reference link is supported.
- For an unresolved citation, optionally use `resolution="ambiguous"` when two
  or more catalog entries plausibly match, `resolution="missing_reference"`
  when the printed work has no catalog entry, or `resolution="unresolved"`
  when the reason is unclear. Do not use a resolution attribute with `ref` or
  `refs`, and do not guess between plausible entries.
- Preserve citation punctuation.
- Do not mark ordinary years, percentages, equations, table or figure
  references, or question numbers.
- Never add or modify structure or bibliography markers, and never repeat a
  `pc-*` marker that is already in the source (such as `<pc-heading>`); add only
  `<pc-cite>` and `</pc-cite>`.
- When one source line contains separated citations, submit each complete
  `<pc-cite>...</pc-cite>` element on its own response line under the same
  address header. The MCP anchors and stitches them independently.
- Valid fragments are retained between attempts. On `retry_required` keep the same
  `claim_token` (do not call `get_task`, do not re-read lines you already have) and
  resubmit only the corrected fragments. Submit only changed lines/fragments, never
  echo the whole range.
- An empty submission is valid when the assigned range has no citations.
- Never rewrite, correct, join, split, or omit source text inside a marked span.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

Context reading: you may read surrounding lines outside `source.allowed_ranges` (headings, footnotes, bibliography) with `read_task_lines`; they come back flagged `context-only`. Mark or submit only inside `source.allowed_ranges`. If `bibliography.paged` is set (or `assignment.paged`), fetch every listed region/page with `read_task_lines` calls in ONE turn (at most 4 in parallel).

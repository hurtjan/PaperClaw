# Structure and bibliography-boundary task

Mark the printed document title, optional document authors and year, every
section heading, and the exact outer boundaries of each reference list region.
Return only addressed markup fragments.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the assigned source ranges with `read_task_lines`, and renew the lease
before it expires.

Use paired XML-like PaperClaw markers:

```text
@@ [L1] @@
<pc-title>Printed title</pc-title>
@@ [L2] @@
<pc-author>Printed Author</pc-author>
@@ [L3] @@
<pc-year>2024</pc-year>
@@ [L20] @@
<pc-bibliography type="author_year"><pc-heading>## References</pc-heading>
@@ [L80] @@
Final printed reference.</pc-bibliography>
```

The bibliography opening and closing fragments mark one continuous region; do
not copy the intervening lines into the response.

A reference list is the printed list of works the paper cites or recommends,
whatever its heading says: "References", "Bibliography", "Works cited",
"Literature", "Further reading", "Sources", "Notes and references", or a
heading in another language. Decide by content (a run of bibliographic
entries), not by the heading wording.

- Put `<pc-bibliography>` immediately before the list's printed heading and
  mark that heading with a nested `<pc-heading>` inside the region, as the
  first thing in the region.
- If the list has no printed heading, open the region immediately before its
  first entry. Do not invent a heading.
- Put `</pc-bibliography>` immediately after the final printed character of
  the list's final entry.
- If the paper has several separate lists (for example one per chapter, or
  notes followed by references), mark each one as its own region. Do not
  merge them, and do not include body text between them.
- Footnotes or endnotes that are mostly commentary are not a reference list.

Bibliography `type` is a hint for downstream workers. Use one of:

- `numeric` for printed labels such as `[1]`
- `alphanumeric` for labels such as `[ABC20]`
- `author_year` for author-and-year entries
- `author` for author-led entries without a stable year key
- `title` for anonymous or title-led entries
- `mixed` when multiple styles occur
- `unknown` when classification is uncertain

Rules:
- Copy visible source text exactly. Tags are the only additions.
- Mark exactly one printed document title.
- Document author and year markers are optional when unclear.
- Mark at most one printed four-digit document year.
- Mark every printed section heading with paired `<pc-heading>` tags.
- Add `level="N"` (1-6) to `<pc-heading>` when the hierarchy is clear from
  numbering, typography or content (e.g. subsections under Methods printed at
  the same Markdown level); omit it otherwise.
- Mark every reference list region, including its heading and all entries.
- Do not add bibliography-item, bibliography-field, or citation markers.
- After `retry_required`, resubmit with the same `claim_token` (no `get_task`) and correct the reported structure.
- If the paper has no reference list, mark none. The server will ask you to
  confirm; if the paper really has none, resubmit unchanged with `confirm=true`.
- Never rewrite, correct, join, split, or omit source text.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting. Codes: `cannot_complete` (any
task) and, on the structure task only, `not_a_paper` (the source is not a
scholarly paper, for example a bare list of IDs). A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

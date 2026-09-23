# Structure and bibliography-boundary task

Mark the printed document title, optional document authors and year, every
section heading, and the exact outer boundaries of each References or
Bibliography region. Return only addressed markup fragments.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the assigned source ranges with `read_task_lines` in windows
of at most 200 lines, and renew the lease before it expires.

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
not copy the intervening lines into the response. Put `<pc-bibliography>`
immediately before its printed heading and `</pc-bibliography>` immediately
after the final printed bibliography character.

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
- Mark every bibliography region, including its heading and all entries.
- Do not add bibliography-item, bibliography-field, or citation markers.
- After `retry_required`, reacquire the task and correct the reported structure.
- Never rewrite, correct, join, split, or omit source text.

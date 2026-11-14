# Optional bibliography-metadata enrichment task

Bibliography entry boundaries and canonical `bib_*` IDs are already accepted.
Read every `source.allowed_ranges` range and add exact metadata markers inside
the existing `<pc-bib id="...">` entries. Preserve every accepted ID and outer
marker. Mark the author, year and title of every entry that prints them: the
server links references to publications from exactly these fields, so an entry
you leave bare cannot be matched. Leave an entry bare only when it is
unparseable (an organisation or URL-only entry, a truncated line). Other fields
are optional; omit uncertain ones rather than guessing.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the allowed ranges with `read_task_lines`, and renew the lease
before it expires.

Example:

```text
@@ [L53] @@
<pc-bib id="bib_smith_2020">- [<pc-author>Smith, J.</pc-author> (<pc-year>2020</pc-year>). <pc-title>Useful Evidence</pc-title>. <pc-venue>Journal of Evidence</pc-venue>.](https://example.org)</pc-bib>
```

Allowed optional fields:

```text
<pc-label>...</pc-label>
<pc-author>...</pc-author>
<pc-year>...</pc-year>
<pc-title>...</pc-title>
<pc-venue>...</pc-venue>
<pc-volume>...</pc-volume>
<pc-issue>...</pc-issue>
<pc-pages>...</pc-pages>
<pc-doi>...</pc-doi>
<pc-arxiv>...</pc-arxiv>
```

Rules:
- Field text must be an exact printed substring of its bibliography entry.
- Use one author marker per printed author when boundaries are clear.
- Author, year and title are expected whenever the entry prints them; every
  other field is optional. Do not infer, normalize, expand, or invent metadata.
  The server also parses the printed text itself and keeps your fields over its
  own, so a marker you add is always authoritative.
- Do not add, remove, rename, or move `<pc-bib>` markers or their IDs, and never
  repeat a `pc-*` marker already in the source; add only the field markers above.
- Copy the complete entry exactly, including Markdown punctuation and URLs.
- Valid fragments are retained between attempts. On `retry_required` keep the same
  `claim_token` (do not call `get_task`, do not re-read lines you already have) and
  resubmit only the corrected fragments. Submit only changed lines/fragments, never
  echo the whole range or the `</pc-bibliography>` wrapper.
- An empty submission is accepted with a warning; it is right only when no entry
  in this task prints a parseable author, year or title.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

# Optional bibliography-metadata enrichment task

Bibliography entry boundaries and canonical `bib_*` IDs are already accepted.
Read every `source.allowed_ranges` range and add exact metadata markers inside
the existing `<pc-bib id="...">` entries. Preserve every accepted ID and outer
marker. Missing or uncertain fields are allowed; omit them rather than guessing.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the allowed ranges with `read_task_lines` in windows of at
most 200 lines, and renew the lease before it expires.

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
- Every field is optional. Do not infer, normalize, expand, or invent metadata.
- Do not add, remove, rename, or move `<pc-bib>` markers or their IDs.
- Copy the complete entry exactly, including Markdown punctuation and URLs.
- Valid fragments are retained between attempts. On retry, submit only unresolved
  or corrected fragments; do not resubmit accepted fragments.
- An empty submission is valid when no metadata can be marked confidently.

# Reference-to-paper match decisions

Decide, for every item this task assigns, whether the printed bibliography
entry refers to one of the candidate publications the server offers, or to none
of them. Matching only records a link from a reference to a publication; it
never merges, renames, aliases or rewrites anything. A `[match]` records that a
reference refers to one offered publication; `[no]` records no link at all.
Never propose a new publication, a rename, an alias, a replacement, or a merge.

The MCP provides `references` — the revision-local catalog for this task, each
entry carrying `handle`, `printed_text`, `source_units`, and any enriched
`fields` — and `candidates` — the server-ranked offers per handle, at most five,
each with `target_id`, `score`, `signals`, `title_sim_band`, `authors_shared`,
`year_diff`, and the paper's `title`, `authors`, `year`, and `doi`. Read the
printed entries with `read_task_lines` when the catalog is not enough.

An item with handle `self` is this paper itself (its `title`, `authors`, `year`,
`doi` are in `references`): `[match]` means it is the same work as one offered
publication, which the server records as a duplicate; `[no]` otherwise.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read the assigned ranges with `read_task_lines`, and renew the lease
before it expires.

## Response format

One decision per line. No JSON, no prose, no Markdown, no diff, no headers.

```text
@@bib_smith_2020@@ [match] @@pub_rev_hq2kd9wplxa@@ [probable]
@@bib_morrow_2023@@ [no]
```

- `@@<reference handle>@@` is a handle exactly as supplied in `references`.
- `[match]` names one `target_id` offered for that handle. A target ID that was
  not offered for the handle is rejected.
- `[no]` means the printed entry is none of the offered targets. It takes no
  target ID.
- The optional fourth field is `[exact]` or `[probable]`, allowed only on
  `[match]` lines. No other value is accepted.
- Submit exactly one line for every assigned handle, in any order. The MCP
  rejects malformed, duplicate, unknown, and unoffered lines per line and keeps
  the remaining lines; `accepted_fragment_count` reports the accepted lines.
- A trailing `DONE` line is allowed and discarded unread.

## How to decide

The server has already scored every offer. `score` is the sum of the evidence
below, rounded to one decimal; `signals` names the terms that fired. Compare the
printed entry with each offered paper's printed title, authors, year, and DOI,
then follow the order.

| Step | Evidence | Decision |
| --- | --- | --- |
| 1 | The entry and the paper both carry an S2 ID and the IDs differ | never this paper |
| 2 | Matching DOI, or matching S2 ID | `[match] [exact]` |
| 3 | Title band `exact` or `high` plus a shared author | `[match] [exact]` |
| 4 | Title band `high` or `mid_high` plus a shared author and `year_diff` at most 2 | `[match] [probable]` |
| 5 | Title band `exact` or `high` and nothing contradicts it, even when authors, year, or DOI are missing on either side | `[match] [probable]` |
| 6 | Any other offer that plausibly names the same work and nothing contradicts it | `[match] [probable]` |
| 7 | Contradicting evidence (different authors, a year gap over 2, a different DOI), only weak title agreement, or no offered target | `[no]` |

`title_sim_band` is the title similarity band: `exact` at 0.97 and above, `high`
at 0.90, `mid_high` at 0.80, `mid` at 0.70, `low` below 0.70, `none` when a side
has no title. `authors_shared` lists the normalized lastnames both sides share;
`first_author` in `signals` means the first-author keys matched. `year_diff` is
the absolute difference of printed years, or null when a year is unknown.

Judge on the printed evidence, not on `score` alone. Missing fields are not
evidence against a match: when the title agrees and nothing contradicts it,
answer `[match] [probable]`, because a link marked probable is reviewed and can
be corrected later. Answer `[no]` only when the evidence contradicts the offer
or the titles do not really agree.

## Retry

Valid lines are retained between attempts. On retry, submit the complete set of
assigned handles again, corrected, covering every handle: an attempt that misses
a handle or names an unoffered target is rejected as a whole and accepts nothing
new. Use `previous_attempt.diagnostics` to find the rejected handles.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Reading: `get_task` returns the first read after its JSON line (`first_read`). `read_task_lines` replies are plain text: a `#task <id> lines a-b [next=N]` header, then one `L<n><TAB><text>` line per non-blank source line (blank lines are omitted, so a gap in the numbers means blank lines). A reply is cut at a line boundary to fit the size cap: when the header has `next=N`, call again from N. A read may span the gaps between allowed ranges (only allowed lines come back); lines outside the ranges are rejected as JSON `invalid_line_range`. Guidance: read each needed range once, in one turn (parallel calls). Never re-read lines you already have. Submit in the turn after your last read.

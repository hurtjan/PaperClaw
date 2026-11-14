# Bounded citation-context task

The server has already cut the text context of every citation occurrence and
sends it as tables in `assignment`:

- `occ`: `{cols, rows}`, one row per occurrence. `id` is the occurrence id
  without the prefix `occ_prefix` (the short id), `line` its source line(s),
  `cited` the visible citation text, `refs` the cited references (`n` values of
  `refs`, comma separated; empty means unresolved), optional `unres` (handles
  that could not be resolved) and `why`. `cur`, `bef`, `aft` are row indexes
  (0-based) into `ctx`: the sentence(s) holding the citation, and the
  neighbouring sentences in the same paragraph (`null` at a paragraph or
  section edge). Several occurrences may share one `ctx` row.
- `ctx`: `{cols: [lines, text], rows}`, the context texts.
- `refs`: `{cols: [n, handle, printed], rows}`, the cited bibliography entries
  (`printed` is shortened); `ref_prefix` completes the full reference id.

Occurrence ids, handles, reference ids, resolution and source units are
immutable server facts: you do not copy, quote or edit any source text. You
judge only how the citing paper uses each citation. In your answer give each
`occurrence_id` as the `id` column value (for example `"12"`); the full
`occ_prefix`+`id` form is also accepted. For a paged task each read returns
the `occ`/`ctx`/`refs` tables of that page as one JSON line.

Return one complete JSON object with exactly one record per assigned
`occurrence_id` and no other records:

```json
{
  "contexts": [
    {
      "occurrence_id": "1",
      "purpose": "method",
      "stance": "supporting",
      "claim": "The authors adopt Smith's sampling procedure for their survey.",
      "confidence": "high",
      "uncertainty": null
    }
  ]
}
```

Fields per record (no others):

- `purpose`, one of: `background` (general context or prior work), `method`
  (a method or protocol is used or adapted), `data` (a dataset is used),
  `tool_software` (a tool, software or instrument is used), `result_comparison`
  (results are compared with the cited result), `support` (the cited work backs a
  claim made here), `contrast_critique` (the cited work is disputed, criticised or
  contrasted), `extension` (the paper builds on or extends the cited work),
  `definition` (a term or concept is taken from the cited work), `other`.
- `stance`, one of: `supporting` (agrees with or relies on the cited work),
  `neutral` (mentions without evaluating), `contrasting` (disagrees with or
  differs from the cited work).
- `claim`: one short sentence, at most 300 characters, in your own words, saying
  what the citing paper attributes to or does with the cited work at this
  occurrence. Not a quote and not a summary of the whole paper.
- `confidence`: `high`, `medium` or `low`.
- `uncertainty`: optional caveat as text, or `null`. Use it (with a `low`
  confidence) when the context is too thin, the citation is unresolved or the
  use is ambiguous. Never use empty strings as nulls.

Do not guess a bibliography link or silently resolve an unresolved citation. When
several references share one occurrence, describe the use of the group.

Use only the four task MCP tools. Call `get_task(task_id)` once per attempt and
read the assignment; reading source lines with `read_task_lines` is optional and
only needed if a context is unclear. Call `renew_task_lease` before expiry. Submit with
`submit_task`.

After `retry_required`, keep the same `claim_token` (no `get_task`), follow the returned
diagnostics (each names the occurrence and the invalid or missing field) and
submit one complete corrected JSON object. The claim token stays valid. If the response is `confirmable` (for example a coverage gap you cannot
fill) and your submission is correct, resubmit it unchanged with `confirm=true`
instead of inventing content.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim and is only for giving up: never send content together with a decline (that call is an error; send either one).

Response size cap: every task-tool reply is capped (about 16000 characters). If
`get_task` returns `assignment.paged`, the assignment is not inline: follow the
PAGED ASSIGNMENT rule in `instructions` and read each listed page with
`read_task_lines` (page 1 is already in `first_read`). Never submit before every
page is covered. `read_task_lines` replies are a `#task <id> lines a-b [next=N]`
header, the page's assignment JSON line, then `L<n><TAB><text>` paper lines
(optional context); `next=N` means the reply was cut at a line boundary: call
again from N up to the same end line. Guidance: read each needed page once, in one
turn (parallel calls). Never re-read lines you already have. Submit in the turn
after your last read.

Context reading: you may read surrounding lines outside `source.allowed_ranges` (headings, footnotes, bibliography) with `read_task_lines`; they come back flagged `context-only`. Mark or submit only inside `source.allowed_ranges`. If `bibliography.paged` is set (or `assignment.paged`), fetch every listed region/page with `read_task_lines` calls in ONE turn (at most 4 in parallel).

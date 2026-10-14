# Bounded citation-context task

The server has already cut the text context of every citation occurrence: for each
entry in `assignment.occurrences`, `context.current` is the sentence(s) holding the
citation, `context.before` and `context.after` are the neighbouring sentences in the
same paragraph (`null` at a paragraph or section edge). `assignment.references`
lists the cited bibliography entries (`reference_id`, `handle`, `printed_text`).
Occurrence IDs, handles, reference IDs, resolution status, section ID, source units
and contexts are immutable server facts: you do not copy, quote or edit any source
text. You judge only how the citing paper uses each citation.

Return one complete JSON object with exactly one record per assigned
`occurrence_id` and no other records:

```json
{
  "contexts": [
    {
      "occurrence_id": "occ_rev_example_1",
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
only needed if a context is unclear (each read must fit inside one allowed range,
at most 200 lines). Call `renew_task_lease` before expiry. Submit with
`submit_task`.

After `retry_required`, reacquire the task with `get_task`, follow the returned
diagnostics (each names the occurrence and the invalid or missing field) and
submit one complete corrected JSON object. A retry invalidates the previous claim
token. If the response is `confirmable` (for example a coverage gap you cannot
fill) and your submission is correct, resubmit it unchanged with `confirm=true`
instead of inventing content.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim.

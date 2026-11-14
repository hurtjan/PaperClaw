# Identity review: are these two records the same work?

Each pair is two catalogue records, A and B, that the server suspects describe
one work. Decide for every offered pair handle. Identity review only records a
judgement; it never merges, renames, deletes or rewrites anything.

The task gives `assignment`: one block per pair, starting with its handle
`@@pNN@@`.

```text
@@p01@@ A: "title" | Authors | year | doi:... || B: "title" | Authors | year | doi:... || sim 0.93 fa= yr0 flags:- cites_j 0.40 votes A0/B2
  A abstract: ...
  B text: first lines ...
```

`sim` is title similarity, `fa` first author (`=` same name, `~` same family
name, `!` different, `?` unknown), `yr` the year gap, `flags` server-detected
contradictions, `cites_j` the overlap of their citation lists, `votes` how many
citing papers' titles match A or B.

## Rules

- Be forgiving. If the titles agree and nothing contradicts them, answer
  `[same] [probable]`; use `[exact]` only when title, authors and year all agree.
- Answer `[different]` only for a concrete contradiction you can name: another
  title (`title`), other authors (`author`), another year with no version
  explanation (`year`), another DOI (`doi`), a placeholder or journal-name
  title (`junk`), other content in the text excerpts (`content`), or another
  volume/part/edition (`volume`).
- Versions, preprints, working papers, translations and reprints of one work
  count as the same work.
- A shared DOI, or shared citations alone, prove nothing either way.
- Never infer from other pairs; judge each pair on its own lines.
- If you cannot tell, answer `[unsure]`. A person will look at it.
- A flag such as `C_JUNK` means the record is unreliable: do not answer `[same]`.

## Response format

One line per handle, in any order, then `DONE`. No JSON, prose, Markdown or headers.

```text
@@p01@@ [same] [probable]
@@p02@@ [different] [title]
@@p03@@ [unsure]
DONE
```

- `[same]` takes `[exact]` or `[probable]`.
- `[different]` takes one of `[title]`, `[author]`, `[year]`, `[doi]`, `[junk]`,
  `[content]`, `[volume]`.
- `[unsure]` takes nothing.
- Every handle exactly once; a handle that was not offered is rejected, and so
  is a missing one. A rejected attempt accepts nothing.

Use only the four task MCP tools on this task ID: `get_task(task_id)` once per
attempt, then `submit_task(task_id, content, claim_token)`. The pair blocks are
all you need; do not call `read_task_lines`.

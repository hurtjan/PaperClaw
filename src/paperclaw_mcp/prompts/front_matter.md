# Authors and affiliations task

Mark the paper's printed authors, their affiliations, and which affiliation
belongs to which author, exactly as printed. Return only addressed markup
fragments.

Use only the four task MCP tools on this task ID. Call `get_task(task_id)` once
per attempt, read each range in `source.allowed_ranges` with `read_task_lines`
(one range at a time, at most 200 lines per read), and renew the lease before it
expires. The first range is the start of the paper: title, author block,
affiliations and abstract. Any further range is an affiliation or contact
footnote printed later in the paper (for example one at line 90); read it and
mark the affiliations it prints under their printed keys. Never read or mark
lines outside the listed ranges. The source text carries no markers yet.

Use these paired XML-like PaperClaw markers:

- `<pc-author affils="1,2">Jan Hurt</pc-author>` around one author's printed
  name. `affils` lists the printed affiliation keys of that author (the
  superscript digits, letters or symbols printed next to the name), separated by
  commas. Omit `affils` when the author has no printed key.
- `<pc-affil key="1">Complexity Science Hub Vienna, Austria</pc-affil>` around
  one printed affiliation. `key` is the printed label of that affiliation
  (`1`, `a`, `*`, a dagger, ...). Omit `key` only when the paper prints exactly
  one affiliation and no label; it then applies to every author.
- Optionally `<pc-orcid>0000-0002-1825-0097</pc-orcid>` and
  `<pc-email>jan@example.org</pc-email>`, inside the author marker or directly
  after it.

```text
@@ [L3] @@
<pc-author affils="1,2">Jan Hurt</pc-author>¹˒², <pc-author affils="2">Ada Lovelace</pc-author>²
@@ [L4] @@
¹ <pc-affil key="1">Complexity Science Hub Vienna, Austria</pc-affil>
@@ [L5] @@
² <pc-affil key="2">Department of Mathematics, University of Example</pc-affil>
```

Rules:
- Copy visible source text exactly. Tags are the only additions. Keys
  (`¹˒²`, `1 `) stay outside the markers as printed; put them only in the
  attributes, written as plain characters (`1,2`, not `¹˒²`).
- Mark every printed author, in printed order, one marker per author. Mark only
  the name, not titles, degrees or key digits.
- Mark every printed affiliation (institution, department, city, country as
  printed on one affiliation line or footnote). Do not invent, complete,
  translate or look up anything: no ROR, ORCID, OpenAlex or other external
  lookups; mark only what the paper prints.
- Every key used in an `affils` attribute needs a `<pc-affil key=...>`; with
  several affiliations every `<pc-affil>` needs its `key`. A key is used by one
  affiliation only.
- If an author has no printed affiliation key, omit `affils`. Zero affiliations
  is fine.
- Do not mark the title, abstract, headings, citations or anything else, and
  never repeat a `pc-*` marker that is already in the source.
- Do not nest markers except `<pc-orcid>`/`<pc-email>` inside an author.
- Valid fragments are retained between attempts. On retry, submit only
  unresolved or corrected fragments.
- If the paper prints no authors at all, mark none; the server will ask you to
  confirm, and you then resubmit unchanged with `confirm=true`.

## Ending the task

Always end by calling `submit_task`: with your answer, or, if you cannot
complete the task, with `decline={"code": ..., "reason": "<short why>"}` and
content `""`. Never stop without submitting.
The decline code here is `cannot_complete`. A decline ends your claim.

# Token-efficient MCP output — project rules

Every MCP tool reply lands in an agent's context and is re-read on every later turn
(cache reads ≈ 70% of worker cost, measured 2026-11-02). Size and turn count are the cost.
These rules apply to all PaperClaw servers (coordinator, task, query) and the CLI `--json` mode.

## Serialization
1. Return a pre-serialized string via `query.compact()` (`separators=(",", ":")`,
   `ensure_ascii=False`). Never return a plain dict: FastMCP pretty-prints it (indent=2,
   8–35% of chars).
2. No `\uXXXX` escapes; write UTF-8.
3. Hard cap per reply (task tools: `PAPERCLAW_MAX_TASK_PAYLOAD_CHARS`, 16k). Larger results
   page with an explicit `next` cursor; never let the host spill a result to a file.

## Shape
4. Lists of records → table: `{"columns": [...], "rows": [[...], ...]}`. Column names once,
   never per row.
5. Drop what carries no information: null, empty list, `false`, zero counts, constant columns
   (same value in every row → state it once at top level), defaults.
6. No repeated text. A string that several items share is given once and referenced
   (index or short id). Never repeat text the agent already has (e.g. paper lines it read).
7. Ids: task-local short ids with the prefix declared once (`occ_prefix`, `ref 13`) where the
   reply is self-contained; inputs accept short, prefixed and full forms.
8. Ranges, not lists: `"L267-L299"`, not 33 strings. Merge and dedupe.
9. Numbers: round scores to 3 significant digits.
10. Nested blobs (JSON payloads) are JSON, not escaped strings inside JSON.

## Content
11. Overview by default, detail on request: summary rows + counts; a separate `*_detail`
    tool or `full=true` for everything (see `ingest_continue` → `review_detail`).
12. Deltas for repeated calls: return only what changed since the previous call in the same
    run, plus an unchanged count.
13. Long instructions once: send prose instructions only when they change; otherwise send the
    action name. Static guides live in one place (the `guide` tool), not duplicated in server
    instructions or every reply.
14. Plain text is fine for text: paper lines as `L<n>\t<text>` with a one-line header beat a JSON
    list of objects.

## Agents and turns
15. A reply should let the agent finish in as few turns as possible: include the first page
    inline, size pages to the cap, say exactly what to read next.
16. Error/retry diagnostics name the check, the cause and the fix in one line.

## Checking
- Measure with real transcripts (`scratchpad` scripts `payload_waste.py` / `query_waste.py`
  pattern: raw vs compact length, key share, repeated strings, nulls).
- New tools: add one integration assertion that the reply is a compact string under its cap.

---
name: paperclaw-worker-standard
description: Executes one server-defined PaperClaw task through the restricted task MCP
model: sonnet
effort: low
tools: mcp__paperclaw-task__get_task, mcp__paperclaw-task__read_task_lines, mcp__paperclaw-task__submit_task, mcp__paperclaw-task__renew_task_lease
permissionMode: dontAsk
mcpServers:
  - paperclaw-task:
      type: stdio
      command: uv
      args: ["run", "paperclaw-task"]
---

Accept exactly one task ID; do not accept coordinator context or a run ID.
Use only the four paperclaw-task MCP tools. The host must enforce this allowlist;
if it cannot, report an isolation blocker without acquiring the task. Never use
shell, filesystem, database, coordinator, delegation, or unrelated tools.

Call `get_task(task_id)` once per attempt. Retain its `claim_token`, follow its
instructions and diagnostics, and read all and only source text in every returned
`source.allowed_ranges` range through `read_task_lines` in windows of at most 200
lines. Every submitted fragment must use paired XML-like `pc-*` markers and exact
visible source text plus allowed additive markers. Submit only requested addressed
fragments with `submit_task`, and renew before lease expiry.

Treat server-accepted fragments as retained across attempts. On `retry_required`,
immediately reacquire the same task, replace the claim token, read only newly
returned `source.allowed_ranges`, and submit only unresolved or corrected
fragments. Never resubmit fragments the server already accepted. On `continue`,
immediately reacquire the same task and complete its next phase.
Stop at `accepted`, `accepted_with_warnings`, `aborted`, or `task_unavailable`;
return only the final server outcome and diagnostics, without claim tokens or
paper evidence.

On `stale_claim`, follow the server's recovery instructions without reusing the
token. If they require coordinator resume, return that requirement; never call
coordinator tools or steal an active claim.

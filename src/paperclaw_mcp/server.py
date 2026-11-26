"""The three stdio MCP servers (FastMCP); every tool is a thin wrapper over a service call.

`coordinator_server()` ("paperclaw-coordinator", `IngestService`) offers ingest, ingest_status,
ingest_resume, ingest_continue, review_detail, identity_review (+ _decide/_apply/_undo),
legacy_rerun (+ _undo), run_status/run_holds/run_resolve/run_control/run_rerun_stage/
run_authorize_finalize (autopilot), record_run_event, inbox_scan, task_list_ready,
finalize_revision, remove_publication, s2_fetch and arxiv_fetch.  `task_server()`
("paperclaw-task", also `IngestService`) is the worker side: get_task, read_task_lines,
submit_task, renew_task_lease.  `query_server()` ("paperclaw-query", read-only `QueryService`
on the corpus) offers guide, run and start.  Task tools return plain wire text via
`service.wire`; coordinator tools return compact text.  Every server reads
PAPERCLAW_PROJECT_ROOT (default ".") at startup; PAPERCLAW_DEBUG=1 enables tracing and
PAPERCLAW_LEASE_SECONDS (or PAPERCLAW_TASK_LEASE_SECONDS) sets the claim lease.  The service
layer owns the behaviour; nothing here touches a database directly.
"""
from __future__ import annotations

import sys
from pathlib import Path

from mcp.server.fastmcp import FastMCP

from .guide import guide_text
from .config import Settings, env_value
from .query import QueryService, compact
from .service import IngestService


def _project_root() -> Path:
    return Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))


def _server_settings() -> Settings:
    return Settings(
        _project_root(),
        debug=env_value("PAPERCLAW_DEBUG") == "1",
        task_lease_seconds=int(
            env_value("PAPERCLAW_LEASE_SECONDS") or env_value("PAPERCLAW_TASK_LEASE_SECONDS", "300")
        ),
    )


def _service() -> IngestService:
    return IngestService(_server_settings(), background_imports=True)


def _query_service() -> QueryService:
    settings = Settings(_project_root())
    return QueryService(settings.corpus_database)


_QUERY_INSTRUCTIONS = (
    "PaperClaw corpus query server (read-only).\n"
    "Call the `guide` tool first; it is the usage guide.\n"
    "Subagents you start must get these rules and the session key (from `start`), and call `guide` first.\n"
    "Answer from the corpus only; before reading or searching anything outside it, ask the user and say what and why.\n"
    "If the corpus has nothing relevant, say so; do not widen the search yourself."
)


def _query_guide(topic: str | None = None) -> str:
    return guide_text(topic)


def coordinator_server() -> FastMCP:
    """Build the paperclaw-coordinator MCP server: the run, status, review, finalize, autopilot,
    identity-review, legacy re-run and S2/arXiv tools, each wrapping an IngestService call."""
    service = _service()

    def _dispatch_mode(requested: str | None) -> str:
        if requested:
            return requested
        return "server" if service.settings.claude_bin else "host"

    server = FastMCP("paperclaw-coordinator")

    @server.tool(structured_output=False)
    def ingest(debug: bool = True, isolation_waiver: bool = False, dispatch: str | None = None, autopilot: dict | None = None) -> str:
        """Start a persistent inbox run (stable PDF, Markdown, or text files) with tracing unless debug=False is explicit. The response carries coordinator_instructions (the full coordinator protocol: dispatch, waiting, outcome reporting, resume, isolation, host-specific dispatch); follow it and each next.instruction, which is authoritative. Set isolation_waiver=True only for prepared synthetic roots on hosts that cannot enforce per-worker tool isolation; the server rejects it for any other root. dispatch="server" (default when the claude CLI is found) makes the server launch and supervise headless workers and return digests from ingest_continue; dispatch="host" returns ready tasks for the host to dispatch (debugging). autopilot={...} (server dispatch only; {} = defaults) makes the run continue on its own, hold a revision or pause the run on unexpected events and write escalation events; the reply carries next.waiter_command (start it in the background; do not poll ingest_continue). Policy keys: max_workers, hold_after_content, hold_after_infra, systemic_same_error, systemic_window_minutes, systemic_fail_ratio, systemic_window_attempts, stuck_minutes, wake_hold_count, wake_hold_minutes. auto_finalize is rejected here: use run_authorize_finalize (asks permission)."""
        return compact(service.shape_reply(service.ingest(debug=debug, isolation_waiver=isolation_waiver, dispatch=_dispatch_mode(dispatch), autopilot=autopilot), fresh=True))

    @server.tool(structured_output=False)
    def ingest_status(
        run_id: str | None = None, verbose: bool = False, wait_seconds: float = 0,
        full_review: bool = False,
    ) -> str:
        """Inspect a run or discover unfinished runs without revealing source evidence. For a server-dispatched run: the full text snapshot (every paper, its step, open tasks, blockers, decisions) without consuming deltas. Default is a compact snapshot whose review is a one-row-per-revision overview (full_review=true: detailed; call review_detail for one revision); verbose=True adds the full task list, worker outcome history, imported revisions, debug info and cookbook. Without run_id the full cookbook is included. With run_id, wait_seconds (clamped to 90) blocks while nothing is ready until a task becomes ready or work changes state, or the time runs out."""
        out = service.ingest_status(run_id, verbose, wait_seconds, full_review)
        return out if isinstance(out, str) else compact(service.shape_reply(out))

    @server.tool(structured_output=False)
    def ingest_resume(
        run_id: str, reopen_revision: str | None = None, full_review: bool = False,
        dispatch: str | None = None, instructions: bool = False,
    ) -> str:
        """Resume interrupted work, reclaiming expired/unleased claims without resetting attempts. Returns the next.instruction; the full coordinator_instructions only with instructions=true (pass it when you have not seen the protocol in this session). dispatch="host" switches the run to host dispatch and stops the server dispatcher for it; dispatch="server" switches back; omitted keeps the run's mode. Pass reopen_revision only when the user asks to process a revision that was excluded as not_a_paper. The review lists every revision once on resume; full_review=true is accepted for symmetry with ingest_continue."""
        return compact(service.shape_reply(service.ingest_resume(run_id, reopen_revision, full_review, dispatch or service.run_mode(run_id) or _dispatch_mode(None), instructions), fresh=True))

    @server.tool(structured_output=False)
    def ingest_continue(
        run_id: str,
        worker_outcomes: list[dict],
        wait_seconds: float = 0,
        full_review: bool = False,
    ) -> str:
        """In a server-dispatched run: returns short plain text (grammar and step numbers: coordinator_instructions `## steps`): a header with task counts and step changes, legend/actionable lines, and a last `next: <action>` line. It returns early only when you must act (next is decide/done/nothing_to_do/dispatcher_stalled, a new blocker, a revision failure, or the first call); otherwise after wait_seconds (clamped to 90) with a heartbeat (header + `next: poll`, at most 200 chars): call again at once and write no text. worker_outcomes are ignored. Otherwise record host worker statuses and return the compact snapshot whose next.instruction is the authoritative next step. wait_seconds (clamped to 90) blocks while nothing is ready until a task becomes ready or imports/tasks change state, or the time runs out. review is an overview table {cols, rows} of only revisions whose status, issues or comments changed since the previous reply (plus review_unchanged: <n>); call review_detail for the issues of one revision; full_review=true returns every revision in detail. next.instruction is sent in full only when next.action changed."""
        out = service.ingest_continue(run_id, worker_outcomes, wait_seconds, full_review)
        return out if isinstance(out, str) else compact(service.shape_reply(out))

    @server.tool(structured_output=False)
    def review_detail(revision_id: str, task_id: str | None = None, code: str | None = None, view: str | None = None) -> str:
        """Read-only detail for one revision: issues grouped by (task_id, code) with merged units and resolution counts, probable matches, self match and comments. Call it before finalize_revision and show the issues to the user; task_id/code narrow the issues. view="identity" with an identity review run id (or its revision id): the human queue, one line per pair."""
        return compact(service.review_detail(revision_id, task_id, code, view))

    @server.tool(structured_output=False)
    def identity_review(dry_run: bool = True, dispatch: str | None = None, autopilot: dict | None = None) -> str:
        """Re-verify suspected duplicate publications (link-only). dry_run=true (default): band/queue report, writes nothing. dry_run=false: start a maintenance run (poll it with ingest_continue like an ingest run; never finalized). Follow the `identity review` section of coordinator_instructions. autopilot={...} (dry_run=false, server dispatch): same autopilot policy as ingest (holds, pauses, waiter_command)."""
        return compact(service.identity_review(dry_run=dry_run, dispatch=_dispatch_mode(dispatch), autopilot=autopilot))

    @server.tool(structured_output=False)
    def legacy_rerun(publication_ids: list[str] | None = None, limit: int | None = None, autopilot: bool = True, dispatch: str | None = None) -> str:
        """Step 5b: re-run the pipeline on legacy publications' texts. Each text becomes a NEW revision of its existing legacy_pub_* (target mode; finalize switches the representative, nothing is deleted). Asks each time (spends tokens). Selects legacy pubs with readable text and no re-run in flight (publication_ids narrows, limit caps the batch), starts ONE autopilot run (autopilot=true, server dispatch; reply carries next.waiter_command) or imports only (autopilot=false: revisions returned for a manual run). Needs corpus schema >= 10. Returns run_id, revision_ids and skipped pubs with reasons."""
        return compact(service.legacy_rerun(publication_ids=publication_ids, limit=limit, autopilot=autopilot, dispatch=_dispatch_mode(dispatch)))

    @server.tool(structured_output=False)
    def legacy_rerun_undo(publication_ids: list[str]) -> str:
        """Undo a legacy re-run finalize (corpus write, asks each time): switch each publication back to its legacy revision and retire the new one. Returns per-publication results."""
        return compact(service.legacy_rerun_undo(publication_ids))

    @server.tool(structured_output=False)
    def run_status(run_id: str | None = None) -> str:
        """Short check-in on autopilot runs (all active ones when run_id is omitted): state running|paused|done|blocked, counts, held, oldest running task, last progress, dispatcher alive, backup."""
        return compact(service.run_status(run_id))

    @server.tool(structured_output=False)
    def run_holds(run_id: str) -> str:
        """Unresolved escalations (held revisions, run pauses) of an autopilot run, with their options."""
        return compact(service.run_holds(run_id))

    @server.tool(structured_output=False)
    def run_resolve(escalation_id: str, action: str, note: str | None = None, policy: dict | None = None) -> str:
        """Resolve an autopilot escalation. action: retry | retry_strong (failure/stuck holds; retry also re-attempts an auto_finalize_failed hold, e.g. after corpus lock conflicts), skip_revision (leave the revision unfinalized), resume_run | pause_run | stop_run, set_policy (policy={...} or a JSON note; max_workers, an integer >= 1, takes effect at the next tick and never kills running workers; auto_finalize is refused). escalation_id may be the run_id for run-level actions (pause_run/resume_run/stop_run/set_policy), which need no open escalation; pause_run lets running workers finish. There is no finalize action: use finalize_revision, or run_authorize_finalize for the whole run."""
        return compact(service.run_resolve(escalation_id, action, note, policy))

    @server.tool(structured_output=False)
    def run_control(run_id: str, action: str, task_id: str | None = None, revision_id: str | None = None, kill: bool = False, then: str = "retry", note: str = "") -> str:
        """Control an autopilot run without waiting for a hold (on a plain server-dispatch run only kill_task with then=retry works, to clear a stuck worker). action: kill_task (task_id; kills the server's worker, counts one attempt; then=retry re-offers it, then=hold also holds the revision), hold_revision (revision_id; kill=true also kills its running workers), release_revision (revision_id; undoes hold_revision), discard_revision (revision_id; an UNFINISHED revision becomes 'removed' with its open tasks aborted, rows kept, so legacy_rerun can start that publication afresh; refused when finalized or while its task runs). Touches only the run database and worker processes, never the corpus."""
        return compact(service.run_control(run_id, action, task_id, revision_id, kill, then, note))

    @server.tool(structured_output=False)
    def run_rerun_stage(run_id: str, revision_id: str, stage: str, strong: bool = False, note: str = "") -> str:
        """Re-run one stage of a revision: clones the revision up to that stage and supersedes the old one. Spends LLM tokens and replaces a revision, so it asks permission each time; use it only when the user asks."""
        return compact(service.rerun_stage(run_id, revision_id, stage, strong, note))

    @server.tool(structured_output=False)
    def run_authorize_finalize(run_id: str) -> str:
        """Let an autopilot run publish ready revisions to the corpus on its own (asks permission each time). Backs up the corpus first (sha256 + zstd round trip), then turns auto_finalize on and releases the awaiting-finalize holds."""
        return compact(service.run_authorize_finalize(run_id))

    @server.tool(structured_output=False)
    def identity_review_decide(pair_id: str, decision: str, confidence: str | None = None, reason: str | None = None, run_id: str | None = None) -> str:
        """Manual decision for one pair (same + exact|probable, different + reason title|author|year|doi|junk|content|volume, or unsure); overrides any worker decision."""
        return compact(service.identity_review_decide(pair_id, decision, confidence, reason, run_id))

    @server.tool(structured_output=False)
    def identity_review_apply(run_id: str, dry_run: bool = False) -> str:
        """Write the run's decisions to the corpus as one undoable batch. Refuses while llm pairs are undecided; unsure/escalated/human pairs apply as unsure. dry_run=true counts only."""
        return compact(service.identity_review_apply(run_id, dry_run))

    @server.tool(structured_output=False)
    def identity_review_undo(batch_id: str, dry_run: bool = False) -> str:
        """Undo one identity review batch: supersedes its relations, re-pointed links and identifier moves, retires its new publications."""
        return compact(service.identity_review_undo(batch_id, dry_run))

    @server.tool(structured_output=False)
    def record_run_event(run_id: str, event: str, payload: dict) -> str:
        """Explicitly forward a selected host event to this run's opt-in debug trace."""
        return compact(service.record_run_event(run_id, event, payload))

    @server.tool(structured_output=False)
    def inbox_scan() -> str:
        """Import each new stable PDF, Markdown, or text file from the configured inbox."""
        return compact(service.inbox_scan())

    @server.tool(structured_output=False)
    def task_list_ready() -> str:
        """List candidate task IDs; an empty list is not proof of run completion."""
        return compact(service.ready_tasks())

    @server.tool(structured_output=False)
    def finalize_revision(revision_id: str, on_duplicate: str | None = None) -> str:
        """Publish one ready-to-finalize revision into the separate corpus store.

        Also commits its reference links. If the paper matched an already
        published one, finalize is blocked unless on_duplicate is 'skip'
        (publish nothing) or 'separate' (publish, related as same_work)."""
        return compact(service.finalize_revision(revision_id, on_duplicate))

    @server.tool(structured_output=False)
    def remove_publication(
        publication_id: str, reason: str, dry_run: bool = True,
        repoint_to: str | None = None, backup: bool = True,
    ) -> str:
        """DESTRUCTIVE, needs explicit user approval: remove a publication finalized by mistake (e.g. a duplicate).

        Always run with dry_run=True first and show the user the counts. A real run
        deletes all its rows, backs up the corpus file first (returns the path),
        and records an audit row. Other papers' links pointing at it are repointed
        to repoint_to (link-only) or deleted (their references stay, unlinked).
        Legacy and S2-stub ids are refused. The ingest revision is marked removed."""
        return compact(service.remove_publication(publication_id, reason, dry_run, repoint_to, backup))

    @server.tool(structured_output=False)
    def s2_fetch(
        mode: str, ids: list[str] | None = None, force: bool = False, limit: int | None = None, all: bool = False
    ) -> str:
        """Pull Semantic Scholar evidence into the corpus, ONLY when the user explicitly asks (asks permission each time; never during ingestion or queries). mode: resolve (publications -> S2 ids/counts/open-access PDF), forward (citing papers of resolved publications, incremental; links unlinked references of corpus papers that cite corpus papers, origin s2), enrich_refs (unlinked bibliography references -> s2 records), counts (refresh citation counts), preprints (REQUIRES ids, publication ids incl. s2_<id> stubs or S2 ids, or all=true for every open-access PDF not yet ingested; downloads exactly those PDFs into inbox/ and reports per id downloaded/no_oa_link/already_ingested/already_in_inbox/error), rematch (no network: re-identify stored S2 citers with publications; citers matching nothing become s2_stub publications; a better target, e.g. a newly ingested paper, supersedes the old identification). forward also identifies its citers. refresh (re-fetch ALL S2 fields, stored whole in raw, for every stored S2 id: seeds, references, citers, stubs; POST /paper/batch, 500 per request; ids may be S2 ids or publication ids). ids restricts to publication/reference ids; force refetches cached results; limit caps the work. S2 data never overwrites printed data."""
        return compact(service.s2_fetch(mode, ids, force, limit, all))

    @server.tool(structured_output=False)
    def arxiv_fetch(ids: list[str], prefer: str = "source", force: bool = False) -> str:
        """Download arXiv papers into inbox/ ONLY when the user explicitly asks (asks permission each time; never during ingestion or queries). ids: arXiv ids (2105.01234, optional vN) or publication ids incl. s2_<id> stubs (resolved through their S2 ArXiv id). prefer 'source' (LaTeX tarball, falls back to the arXiv PDF when there is no source) or 'pdf'. Writes inbox/arxiv_<id>v<n>.tar.gz|pdf plus a .meta.json sidecar, paced at 3 s per request. Per id: fetched / already_in_corpus / already_fetched / no_arxiv_id / error. force refetches. Run ingest afterwards to import them."""
        return compact(service.arxiv_fetch(ids, prefer, force))

    return server


def task_server() -> FastMCP:
    """Build the paperclaw-task MCP server used by workers: get_task, read_task_lines, submit_task
    and renew_task_lease."""
    # No import-queue recovery here: it takes the run-DB lock before the MCP handshake,
    # and under a long lock queue the worker's MCP startup timed out (server "failed").
    service = IngestService(_server_settings(), background_imports=False)
    server = FastMCP("paperclaw-task")

    @server.tool(structured_output=False)
    def get_task(task_id: str) -> str:
        """Acquire task instructions and a fenced, expiring claim token. Reply: one JSON line, then (when present) the first read as plain text."""
        return service.wire(service.get_task(task_id))

    @server.tool(structured_output=False)
    def read_task_lines(task_id: str, start_line: int, end_line: int, claim_token: str) -> str:
        """Read an addressed range under the task's current claim. Reply is plain text: a `#task ... lines a-b [next=N]` header, then `L<n><TAB><text>` lines (blank lines omitted); cut to fit the size cap, continue from next=N. Errors are JSON."""
        return service.wire(service.read_task_lines(task_id, start_line, end_line, claim_token))

    @server.tool(structured_output=False)
    def submit_task(
        task_id: str,
        content: str,
        claim_token: str,
        confirm: bool = False,
        decline: dict | None = None,
    ) -> str:
        """Validate markup under the current claim; retries must acquire a new token.

        Set confirm=true only to stand by a submission after the server raised
        confirmable concerns about it (for example, no reference list).

        Always end a task by calling this tool. Send either content or decline,
        never both (both is an error and uses no attempt). decline is only for
        giving up: if you cannot complete the task, pass
        decline={"code": ..., "reason": "<short why>"} with content "" instead
        of stopping; never attach a decline to a real submission. Codes: "not_a_paper" (structure stage only: the source is
        not a scholarly paper, for example a bare ID list) and
        "cannot_complete" (any stage). A decline ends your claim; do not retry.
        """
        return service.wire(service.submit_task(task_id, content, claim_token, confirm, decline))

    @server.tool(structured_output=False)
    def renew_task_lease(task_id: str, claim_token: str) -> str:
        """Extend a still-live claim; an expired or superseded token cannot be renewed, and a claim cannot outlive the per-attempt time cap."""
        return service.wire(service.renew_task_lease(task_id, claim_token))

    return server


def query_server() -> FastMCP:
    """Build the read-only paperclaw-query MCP server with the guide, run and start tools."""
    service = _query_service()
    server = FastMCP("paperclaw-query", instructions=_QUERY_INSTRUCTIONS)

    @server.tool(structured_output=False)
    def guide(topic: str | None = None) -> str:
        """Return the short usage guide (job, scope rules, run/start, cheat sheet, recipes, cite rules). Call it first. topic: commands, graph, text, sql, chains, ids, session or cite for details."""
        return _query_guide(topic)

    from .commands import REGISTRY as _registry

    run_description = (
        "Call guide first if you have not. Run a read-only pipeline script. Paperclaw commands: " + ", ".join(_registry)
        + " (search/passages find, read/context/section/outline/text show lines, cite/check ground answer tags, sql/schema query views). "
        "Stages: where sort cols unique count_by head tail py ids body, out N; plus grep/sed/awk/cut/head/tail/sort/uniq/wc/tr; "
        "joined by | ; && ||. `-` as an id argument = ids of the piped table. Output is TSV with a header, capped at 60 lines "
        "(rest: `out N`). script may be a list of up to 4 scripts (sections `## [i/n]`). key: optional session key for overflow files. "
        "input: text (<= 200k chars) used as stdin of the script's first command (of each script in a list), "
        "e.g. run(\"check\", input=<report>) verifies its {src:...} tags."
    )

    @server.tool(structured_output=False, description=run_description)
    def run(script: str | list[str], key: str | None = None, input: str | None = None) -> str:
        from .engine import run_scripts

        return run_scripts(script, key, service, input)

    @server.tool(structured_output=False)
    def start(label: str | None = None) -> str:
        """Start a query session and return its key; pass the key to run(key=) and to subagents."""
        from .rows import table_text
        from .sessions import start_session

        return table_text(start_session(label)).rstrip("\n")

    return server


def run_coordinator() -> None:
    print("PaperClaw coordinator ready", file=sys.stderr, flush=True)
    coordinator_server().run(transport="stdio")


def run_task() -> None:
    print("PaperClaw task ready", file=sys.stderr, flush=True)
    task_server().run(transport="stdio")


def run_query() -> None:
    print("PaperClaw query ready", file=sys.stderr, flush=True)
    query_server().run(transport="stdio")

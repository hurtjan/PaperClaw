from __future__ import annotations

import json
import sys
from functools import lru_cache
from importlib.resources import files
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP

from .config import Settings, env_value
from .query import QueryService, compact
from .service import IngestService


def _project_root() -> Path:
    return Path(env_value("PAPERCLAW_PROJECT_ROOT", "."))


def _server_settings() -> Settings:
    return Settings(
        _project_root(),
        debug=env_value("PAPERCLAW_DEBUG") == "1",
        task_lease_seconds=int(env_value("PAPERCLAW_TASK_LEASE_SECONDS", "900")),
    )


def _service() -> IngestService:
    return IngestService(_server_settings(), background_imports=True)


def _query_service() -> QueryService:
    settings = Settings(_project_root())
    return QueryService(settings.corpus_database)


@lru_cache(maxsize=1)
def _query_guide() -> str:
    return files("paperclaw_mcp").joinpath("prompts", "query.md").read_text(encoding="utf-8")


def coordinator_server() -> FastMCP:
    service = _service()
    server = FastMCP("paperclaw-coordinator")

    @server.tool()
    def ingest(debug: bool = True, isolation_waiver: bool = False) -> dict:
        """Start a persistent inbox run (stable PDF, Markdown, or text files) with tracing unless debug=False is explicit. The response carries coordinator_instructions (the full coordinator protocol: dispatch, waiting, outcome reporting, resume, isolation, host-specific dispatch); follow it and each next.instruction, which is authoritative. Set isolation_waiver=True only for prepared synthetic roots on hosts that cannot enforce per-worker tool isolation; the server rejects it for any other root."""
        return service.ingest(debug=debug, isolation_waiver=isolation_waiver)

    @server.tool()
    def ingest_status(
        run_id: str | None = None, verbose: bool = False, wait_seconds: float = 0
    ) -> dict:
        """Inspect a run or discover unfinished runs without revealing source evidence. Default is a compact snapshot; verbose=True adds the full task list, worker outcome history, imported revisions, debug info and cookbook. Without run_id the full cookbook is included. With run_id, wait_seconds (clamped to 90) blocks while nothing is ready until a task becomes ready or work changes state, or the time runs out."""
        return service.ingest_status(run_id, verbose, wait_seconds)

    @server.tool()
    def ingest_resume(run_id: str, reopen_revision: str | None = None) -> dict:
        """Resume interrupted work, reclaiming expired/unleased claims without resetting attempts. Returns coordinator_instructions; follow it and next.instruction. Pass reopen_revision only when the user asks to process a revision that was excluded as not_a_paper."""
        return service.ingest_resume(run_id, reopen_revision)

    @server.tool()
    def ingest_continue(
        run_id: str, worker_outcomes: list[dict], wait_seconds: float = 0
    ) -> dict:
        """Record host worker statuses and return the compact snapshot whose next.instruction is the authoritative next step. wait_seconds (clamped to 90) blocks while nothing is ready until a task becomes ready or imports/tasks change state, or the time runs out."""
        return service.ingest_continue(run_id, worker_outcomes, wait_seconds)

    @server.tool()
    def record_run_event(run_id: str, event: str, payload: dict) -> dict:
        """Explicitly forward a selected host event to this run's opt-in debug trace."""
        return service.record_run_event(run_id, event, payload)

    @server.tool()
    def inbox_scan() -> list[dict[str, str]]:
        """Import each new stable PDF, Markdown, or text file from the configured inbox."""
        return service.inbox_scan()

    @server.tool()
    def task_list_ready() -> list[dict[str, str]]:
        """List candidate task IDs; an empty list is not proof of run completion."""
        return service.ready_tasks()

    @server.tool()
    def finalize_revision(revision_id: str, on_duplicate: str | None = None) -> dict:
        """Publish one ready-to-finalize revision into the separate corpus store.

        Also commits its reference links. If the paper matched an already
        published one, finalize is blocked unless on_duplicate is 'skip'
        (publish nothing) or 'separate' (publish, related as same_work)."""
        return service.finalize_revision(revision_id, on_duplicate)

    @server.tool()
    def s2_fetch(
        mode: str, ids: list[str] | None = None, force: bool = False, limit: int | None = None, all: bool = False
    ) -> dict:
        """Pull Semantic Scholar evidence into the corpus, ONLY when the user explicitly asks (asks permission each time; never during ingestion or queries). mode: resolve (publications -> S2 ids/counts/open-access PDF), forward (citing papers of resolved publications, incremental; links unlinked references of corpus papers that cite corpus papers, origin s2), enrich_refs (unlinked bibliography references -> s2 records), counts (refresh citation counts), preprints (REQUIRES ids, publication ids incl. s2_<id> stubs or S2 ids, or all=true for every open-access PDF not yet ingested; downloads exactly those PDFs into inbox/ and reports per id downloaded/no_oa_link/already_ingested/already_in_inbox/error), rematch (no network: re-identify stored S2 citers with publications; citers matching nothing become s2_stub publications; a better target, e.g. a newly ingested paper, supersedes the old identification). forward also identifies its citers. refresh (re-fetch ALL S2 fields, stored whole in raw, for every stored S2 id: seeds, references, citers, stubs; POST /paper/batch, 500 per request; ids may be S2 ids or publication ids). ids restricts to publication/reference ids; force refetches cached results; limit caps the work. S2 data never overwrites printed data."""
        return service.s2_fetch(mode, ids, force, limit, all)

    @server.tool(structured_output=False)
    def corpus_publication(publication_id: str) -> str:
        """Read metadata for one finalized corpus publication. See the paperclaw-query guide tool for usage rules."""
        return compact(service.corpus_publication(publication_id))

    @server.tool(structured_output=False)
    def corpus_citations(publication_id: str) -> str:
        """Read citation occurrences without collapsing repeated mentions. See the paperclaw-query guide tool for usage rules."""
        return compact(service.corpus_citations(publication_id))

    @server.tool(structured_output=False)
    def corpus_references(publication_id: str) -> str:
        """Read a publication's bibliography with each reference's accepted link target (absent when unlinked). See the paperclaw-query guide tool for usage rules."""
        query = _query_service()
        return compact(query.references(publication_id) if query.path.is_file() else [])

    @server.tool(structured_output=False)
    def corpus_cited_by(publication_id: str, limit: int = 200, include_contexts: bool = False, include_s2: bool = True, offset: int = 0) -> str:
        """List publications whose references link to this publication (read-only). Rows carry per-mention purpose/stance; include_contexts=True adds up to 3 text contexts per row. See the paperclaw-query guide tool for usage rules."""
        query = _query_service()
        if not query.path.is_file():
            return compact({"publication_id": publication_id, "total": 0, "truncated": False, "citing": []})
        return compact(query.cited_by(publication_id, limit=limit, include_contexts=include_contexts, include_s2=include_s2, offset=offset))

    @server.tool(structured_output=False)
    def corpus_summaries(publication_id: str) -> str:
        """Read finalized paper and section summaries with evidence. See the paperclaw-query guide tool for usage rules."""
        return compact(service.corpus_summaries(publication_id))

    @server.tool(structured_output=False)
    def corpus_analysis(
        publication_id: str,
        kind: str | None = None,
    ) -> str:
        """Read preserved analysis or legacy claims, optionally filtered by kind. See the paperclaw-query guide tool for usage rules."""
        return compact(service.corpus_analysis(publication_id, kind))

    @server.tool(structured_output=False)
    def corpus_search(query: str | list[str], limit: int = 20) -> str:
        """Find publications by title or publication/revision identifier. See the paperclaw-query guide tool for usage rules."""
        return compact(service.corpus_search(query, limit))

    return server


def task_server() -> FastMCP:
    service = _service()
    server = FastMCP("paperclaw-task")

    @server.tool()
    def get_task(task_id: str) -> dict:
        """Acquire task instructions and a fenced, expiring claim token."""
        return service.get_task(task_id)

    @server.tool()
    def read_task_lines(task_id: str, start_line: int, end_line: int, claim_token: str) -> dict:
        """Read one bounded addressed range using the task's current unexpired claim."""
        return service.read_task_lines(task_id, start_line, end_line, claim_token)

    @server.tool()
    def submit_task(
        task_id: str,
        content: str,
        claim_token: str,
        confirm: bool = False,
        decline: dict | None = None,
    ) -> dict:
        """Validate markup under the current claim; retries must acquire a new token.

        Set confirm=true only to stand by a submission after the server raised
        confirmable concerns about it (for example, no reference list).

        Always end a task by calling this tool. If you cannot complete it, pass
        decline={"code": ..., "reason": "<short why>"} with content "" instead
        of stopping. Codes: "not_a_paper" (structure stage only: the source is
        not a scholarly paper, for example a bare ID list) and
        "cannot_complete" (any stage). A decline ends your claim; do not retry.
        """
        return service.submit_task(task_id, content, claim_token, confirm, decline)

    @server.tool()
    def renew_task_lease(task_id: str, claim_token: str) -> dict:
        """Extend a still-live claim; an expired or superseded token cannot be renewed, and a claim cannot outlive the per-attempt time cap."""
        return service.renew_task_lease(task_id, claim_token)

    return server


def query_server() -> FastMCP:
    service = _query_service()
    server = FastMCP("paperclaw-query", instructions=_query_guide())

    @server.tool()
    def guide() -> str:
        """Return the full usage guide for this corpus: scope rules, tools, flows, id semantics. Call it first."""
        return _query_guide()

    @server.tool(structured_output=False)
    def schema() -> str:
        """Call guide first if you have not. Describe the available corpus projection tables and columns."""
        return compact(service.schema())

    @server.tool(structured_output=False)
    def sql(query: str, max_rows: int = 50) -> str:
        """Call guide first if you have not. Run a bounded, read-only SQL query against the corpus projection."""
        return compact(service.sql(query, max_rows=max_rows))

    @server.tool(structured_output=False)
    def search(query: str | list[str], limit: int = 20) -> str:
        """Call guide first if you have not. Search publication titles and identifiers in the corpus projection."""
        return compact(service.search(query, limit=limit))

    @server.tool(structured_output=False)
    def publication(publication_id: str) -> str:
        """Call guide first if you have not. Read one publication's projected metadata."""
        return compact(service.publication(publication_id))

    @server.tool(structured_output=False)
    def citations(publication_id: str) -> str:
        """Call guide first if you have not. Read citation occurrences (repeated mentions preserved) with each reference's linked target publication or null, plus sentence context and the judged purpose/stance/claim (null if not judged)."""
        return compact(service.citations(publication_id))

    @server.tool(structured_output=False)
    def references(publication_id: str) -> str:
        """Call guide first if you have not. Read a publication's bibliography with each reference's accepted link target (absent if unlinked)."""
        return compact(service.references(publication_id))

    @server.tool(structured_output=False)
    def cited_by(publication_id: str, limit: int = 200, include_contexts: bool = False, include_s2: bool = True, offset: int = 0) -> str:
        """Call guide first if you have not. List publications whose references link to this publication, with method and confidence, then (include_s2, default) S2-only citers with source "s2"; offset pages through both; total_printed/total_s2_only split the total. Each row lists its mentions' purpose/stance; include_contexts=True replaces that with up to 3 contexts per row (text, purpose, stance, claim, confidence; contexts_truncated flags the rest). by_purpose/by_stance count all judged linked mentions."""
        return compact(service.cited_by(publication_id, limit=limit, include_contexts=include_contexts, include_s2=include_s2, offset=offset))

    @server.tool(structured_output=False)
    def rank(seeds: list[str] | None = None, limit: int = 50, reverse: bool = False, include_s2: bool = True,
             exclude_seeds: bool = True, states: list[str] | None = None) -> str:
        """Call guide first if you have not. PageRank over the citation graph (citing -> cited, unweighted, computed per call). seeds (publication ids) = personalized ranking around those papers; none = whole corpus. Forward (default) = influential works the seeds build on; reverse=True = newer works building on the seeds (incl. s2_stub = not yet ingested; also surveys). Zero-score nodes are omitted. states filters after ranking (e.g. rank(seeds, reverse=True, states=["s2_stub"]) = newer citing papers not ingested yet). Columnar rows: rank, id, score, state, year, first_author, title, in_printed, in_s2 (incoming edge counts); also iterations, converged, nodes, edges. Scores are relative within one call."""
        return compact(service.rank(seeds=seeds, limit=limit, reverse=reverse, include_s2=include_s2, exclude_seeds=exclude_seeds, states=states))

    @server.tool(structured_output=False)
    def related(seeds: list[str], method: str = "cocited", limit: int = 50, include_s2: bool = True) -> str:
        """Call guide first if you have not. Papers related to ALL seeds by shared links: method "cocited" = cited by the same papers that cite a seed; "coupling" = cite the same works a seed cites. Columnar rows: rank, id, shared (count), seeds (which seeds it relates to), state, year, first_author, title."""
        return compact(service.related(seeds, method=method, limit=limit, include_s2=include_s2))

    @server.tool(structured_output=False)
    def summaries(publication_id: str) -> str:
        """Call guide first if you have not. Read paper and section summaries with available evidence anchors."""
        return compact(service.summaries(publication_id))

    @server.tool(structured_output=False)
    def analysis(publication_id: str, kind: str | None = None) -> str:
        """Call guide first if you have not. Read projected analysis records, optionally filtered by kind."""
        return compact(service.analysis(publication_id, kind=kind))

    @server.resource("paperclaw://schema", mime_type="application/json")
    def schema_resource() -> str:
        """Expose the corpus projection schema as an MCP resource."""
        return json.dumps(service.schema(), indent=2, default=str)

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

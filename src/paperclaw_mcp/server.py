from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP

from .config import Settings
from .query import QueryService
from .service import IngestService


def _service() -> IngestService:
    return IngestService(Settings(
        Path(os.environ.get("PAPERCLAW_PROJECT_ROOT", ".")),
        debug=os.environ.get("PAPERCLAW_DEBUG") == "1",
        task_lease_seconds=int(os.environ.get("PAPERCLAW_TASK_LEASE_SECONDS", "900")),
    ))


def _query_service() -> QueryService:
    settings = Settings(Path(os.environ.get("PAPERCLAW_PROJECT_ROOT", ".")))
    return QueryService(settings.corpus_database)


def coordinator_server() -> FastMCP:
    service = _service()
    server = FastMCP("paperclaw-coordinator")

    @server.tool()
    def ingest(debug: bool = True) -> dict:
        """Start a persistent inbox run with tracing unless debug=False is explicit."""
        return service.ingest(debug=debug)

    @server.tool()
    def ingest_status(run_id: str | None = None) -> dict:
        """Inspect a run or discover unfinished runs without revealing source evidence."""
        return service.ingest_status(run_id)

    @server.tool()
    def ingest_resume(run_id: str) -> dict:
        """Resume interrupted work, reclaiming expired/unleased claims without resetting attempts."""
        return service.ingest_resume(run_id)

    @server.tool()
    def ingest_continue(run_id: str, worker_outcomes: list[dict]) -> dict:
        """Record host worker statuses and return the authoritative next cookbook step."""
        return service.ingest_continue(run_id, worker_outcomes)

    @server.tool()
    def record_run_event(run_id: str, event: str, payload: dict) -> dict:
        """Explicitly forward a selected host event to this run's opt-in debug trace."""
        return service.record_run_event(run_id, event, payload)

    @server.tool()
    def inbox_scan() -> list[dict[str, str]]:
        """Import each new stable PDF from the configured inbox."""
        return service.inbox_scan()

    @server.tool()
    def task_list_ready() -> list[dict[str, str]]:
        """List candidate task IDs; an empty list is not proof of run completion."""
        return service.ready_tasks()

    @server.tool()
    def finalize_revision(revision_id: str) -> dict:
        """Publish one ready-to-finalize revision into the separate corpus store."""
        return service.finalize_revision(revision_id)

    @server.tool()
    def corpus_publication(publication_id: str) -> dict | None:
        """Read metadata for one finalized corpus publication."""
        return service.corpus_publication(publication_id)

    @server.tool()
    def corpus_citations(publication_id: str) -> list[dict]:
        """Read citation occurrences without collapsing repeated mentions."""
        return service.corpus_citations(publication_id)

    @server.tool()
    def corpus_summaries(publication_id: str) -> dict:
        """Read finalized paper and section summaries with evidence."""
        return service.corpus_summaries(publication_id)

    @server.tool()
    def corpus_analysis(
        publication_id: str,
        kind: str | None = None,
    ) -> list[dict]:
        """Read preserved analysis or legacy claims, optionally filtered by kind."""
        return service.corpus_analysis(publication_id, kind)

    @server.tool()
    def corpus_search(query: str, limit: int = 20) -> list[dict]:
        """Find publications by title or publication/revision identifier."""
        return service.corpus_search(query, limit)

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
    def submit_task(task_id: str, content: str, claim_token: str) -> dict:
        """Validate markup under the current claim; retries must acquire a new token."""
        return service.submit_task(task_id, content, claim_token)

    @server.tool()
    def renew_task_lease(task_id: str, claim_token: str) -> dict:
        """Extend a still-live claim; an expired or superseded token cannot be renewed."""
        return service.renew_task_lease(task_id, claim_token)

    return server


def query_server() -> FastMCP:
    service = _query_service()
    server = FastMCP("paperclaw-query")

    @server.tool()
    def schema() -> dict[str, Any]:
        """Describe the available corpus projection tables and columns."""
        return service.schema()

    @server.tool()
    def sql(query: str, max_rows: int = 50) -> dict[str, Any]:
        """Run a bounded, read-only SQL query against the corpus projection."""
        return service.sql(query, max_rows=max_rows)

    @server.tool()
    def search(query: str, limit: int = 20) -> list[dict]:
        """Search publication titles and identifiers in the corpus projection."""
        return service.search(query, limit=limit)

    @server.tool()
    def publication(publication_id: str) -> dict | None:
        """Read one publication's projected metadata."""
        return service.publication(publication_id)

    @server.tool()
    def citations(publication_id: str) -> list[dict]:
        """Read citation occurrences while preserving repeated mentions."""
        return service.citations(publication_id)

    @server.tool()
    def summaries(publication_id: str) -> dict:
        """Read paper and section summaries with available evidence anchors."""
        return service.summaries(publication_id)

    @server.tool()
    def analysis(publication_id: str, kind: str | None = None) -> list[dict]:
        """Read projected analysis records, optionally filtered by kind."""
        return service.analysis(publication_id, kind=kind)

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

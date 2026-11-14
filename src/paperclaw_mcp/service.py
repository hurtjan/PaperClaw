"""`IngestService`: the ingestion service behind the coordinator and task MCP servers.

This file only defines the class (state, `_database`, id helpers, tool tracing in `_execute`);
the behaviour comes from mixins, one file each:
  service_runs.py      coordinator entry points: ingest, resume, continue, status, ready tasks
  service_imports.py   source import: extraction, normalization, the converter thread
  service_planning.py  creating a revision's tasks: shards, assignments, prompts
  service_snapshot.py  run snapshots and the review views built from them
  service_finalize.py  attempts, settling, recovery, finalize and auto-finalize
  service_tasks.py     worker side: claims, task payloads, paging, lease renewal
  service_submit.py    worker submissions: validation, acceptance, aggregation
  service_matching.py  matching tasks: planning, payloads, decisions
  service_identity.py  identity review runs over corpus targets
  service_legacy.py    re-running legacy publications as target revisions
  service_archive.py   per-paper state files; finished papers leave the ingestion database
  dispatch.py (ServerModeMixin) and rerun.py (RerunMixin): server-side worker dispatch and
  stage re-runs.
Shared constants and helpers live in service_common.py; all ingestion-database SQL lives in
ingest_store.py.  The rule: service code decides, ingest_store holds the SQL, and every
database access goes through `self._database()` (an exclusive file lock plus one transaction).
"""
from __future__ import annotations

import os
import threading
from typing import Any, Callable


from .artifacts import ArtifactStore
from .config import Settings
from . import ingest_store
from .corpus import CorpusStore
from .database import lock_trace_reset, lock_trace_take, locked_connection
from .debug import append_trace
from .dispatch import ServerModeMixin
from .rerun import RerunMixin
from .service_common import (
    _LOG,
    _MATCHING_RETRY_SECONDS,
    _random_id,
)
from .service_runs import RunFlowMixin
from .service_imports import ImportMixin
from .service_planning import TaskPlanningMixin
from .service_snapshot import SnapshotMixin
from .service_finalize import FinalizeMixin
from .service_tasks import TaskServingMixin
from .service_submit import SubmitMixin
from .service_matching import MatchingMixin
from .service_identity import IdentityReviewMixin
from .service_legacy import LegacyRerunMixin
from .service_archive import ArchiveMixin
from .service_common import ExtractedPdf, _coordinator_section, _coordinator_sections  # noqa: F401
from .task_rules import ValidationError  # noqa: F401
from .worker_replies import _worker_diagnostics  # noqa: F401


class IngestService(RunFlowMixin, ImportMixin, TaskPlanningMixin, SnapshotMixin, FinalizeMixin, TaskServingMixin, SubmitMixin, MatchingMixin, IdentityReviewMixin, LegacyRerunMixin, ArchiveMixin, ServerModeMixin, RerunMixin):
    """The ingestion service: state, setup and tracing here, behaviour in the mixin classes."""

    def __init__(
        self, settings: Settings, background_imports: bool = False
    ) -> None:
        self.settings = settings
        self._server_init()
        settings.prepare()
        self.store = ArtifactStore(settings.artifacts)
        # background_imports=False drains the import queue inside ingest() and
        # ingest_resume(); True converts one file at a time on a daemon thread.
        self._background_imports = background_imports
        self._thread_lock = threading.Lock()
        # Wire format given to NEW structured tasks; existing tasks keep theirs.
        self.task_format = int(os.environ.get("PAPERCLAW_TASK_FORMAT", "2"))
        self._converter_thread: threading.Thread | None = None
        self._import_changed = threading.Event()
        self._owner = f"{os.getpid()}:{id(self):x}"
        self._converter_backoff = 0.5
        self.offer_seconds = settings.offer_seconds
        # A deferred matching (corpus locked) is retried by ingest_continue at
        # most this often per revision; ingest and ingest_resume retry at once.
        self.matching_retry_seconds = _MATCHING_RETRY_SECONDS
        self._matching_attempts: dict[str, float] = {}
        if background_imports:
            try:
                with self._database() as database:
                    self._reset_stale_imports(database, None)
                    queued = ingest_store.count_queued_imports(database)
                if queued:
                    self._ensure_converter()
            except Exception:
                _LOG.exception("import queue recovery failed")

    def _database(self):
        return locked_connection(self.settings.database)

    @staticmethod
    def _format_of(database: Any, task_id: str) -> int:
        row = ingest_store.task_format_row(database, task_id)
        return int(row[0]) if row and row[0] else 1

    def _corpus(self) -> CorpusStore:
        return CorpusStore(self.settings.corpus_database)

    @staticmethod
    def _identifier(prefix: str) -> str:
        return prefix + "_" + _random_id(12)

    def _task_id(self, database: Any) -> str:
        while True:
            task_id = "t_" + _random_id(6)
            if not ingest_store.task_exists(database, task_id):
                return task_id

    def _trace_targets(self, arguments: dict[str, Any]) -> list[tuple[str | None, Any]]:
        with self._database() as database:
            if arguments.get("run_id") is not None:
                rows = ingest_store.trace_run_by_id(database, arguments["run_id"])
            elif "task_id" in arguments:
                rows = ingest_store.trace_runs_of_task(database, arguments["task_id"])
            else:
                rows = ingest_store.trace_runs_open(database)
        targets = [
            (run_id, self.settings.run_debug_trace(run_id))
            for run_id, enabled in rows
            if enabled
        ]
        if not targets and self.settings.debug_trace is not None:
            targets.append((None, self.settings.debug_trace))
        return targets

    @staticmethod
    def _execute(
        tool: str,
        arguments: dict[str, Any],
        targets: list[tuple[str | None, Any]],
        operation: Callable[[], Any],
    ) -> Any:
        """Run a tool operation and write its request, result or error to each trace file in targets."""
        request_id = IngestService._identifier("req")
        for run_id, path in targets:
            append_trace(
                path,
                "tool.request",
                {"tool": tool, "arguments": arguments},
                run_id=run_id,
                request_id=request_id,
            )
        lock_trace_reset()
        try:
            result = operation()
        except BaseException as exc:
            for run_id, path in targets:
                append_trace(
                    path,
                    "tool.error",
                    {
                        "db_lock": lock_trace_take(),
                        "tool": tool,
                        "error": {"type": type(exc).__name__, "message": str(exc)},
                    },
                    run_id=run_id,
                    request_id=request_id,
                )
            raise
        for run_id, path in targets:
            append_trace(
                path,
                "tool.result",
                {"tool": tool, "result": result, "db_lock": lock_trace_take()},
                run_id=run_id,
                request_id=request_id,
            )
        return result

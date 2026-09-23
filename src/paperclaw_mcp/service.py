from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import wraps
from importlib.metadata import version
from importlib.resources import files
from inspect import signature
from io import BytesIO
import json
import secrets
from typing import Any, Callable

from docling.datamodel.base_models import DocumentStream, InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.document_converter import DocumentConverter, PdfFormatOption

from .artifacts import ArtifactStore, sha256
from .bibliography import (
    accept_bibliography_enrichment,
    accept_bibliography_index,
)
from .citations import accept_citation_contexts, accept_citations
from .config import Settings
from .corpus import CorpusStore
from .database import locked_connection
from .debug import append_trace
from .diagnostics import ProposalValidationError
from .patch import (
    addressed_units,
    addressed_view,
    fragment_range,
    split_fragments,
)
from .structure import accept_structure
from .summaries import accept_summaries


class ValidationError(ValueError):
    pass


_STAGE_ARTIFACTS = {
    "structure": ("normalized.txt", "normalized.structure.txt"),
    "bibliography": (
        "normalized.structure.txt",
        "normalized.bibliography.txt",
    ),
    "citations": (
        "normalized.bibliography.txt",
        "normalized.citations.txt",
    ),
    "citation_contexts": ("normalized.citations.txt", "citation_contexts.json"),
    "summaries": ("normalized.citations.txt", "summaries.json"),
}
_MAX_TASK_LINE_READ = 200
_MAX_ATTEMPTS = 8
_SAME_ERROR_FALLBACK = 2
_CITATION_SHARD_LINES = 200
_SUMMARY_BATCH_LINES = 400
_TASK_STATES = (
    "pending",
    "retry_required",
    "running",
    "blocked",
    "accepted",
    "accepted_with_warnings",
    "aborted",
)
_WORKER_OUTCOMES = {
    "completed",
    "failed",
    "interrupted",
    "lost",
    "capability_unavailable",
}
_REQUIRED_TOOLS = [
    "get_task",
    "read_task_lines",
    "submit_task",
    "renew_task_lease",
]
_COOKBOOK = {
    "runnable": "Verify the named worker profile exists and its effective runtime tool surface is task-only. Dispatch each ready task once to its returned worker_agent, passing only that ready_tasks entry's worker_instruction string. Collect host outcomes and call ingest_continue.",
    "waiting": "Live leases still own work. Wait for workers, then call ingest_continue with their outcomes. If the host session was interrupted, call ingest_resume; it will not revoke live leases.",
    "blocked": "Read blockers and follow next.action. Resume reclaims only expired or legacy-unleased claims. Repair unavailable worker capability before resuming.",
    "completed": "Report that structure, bibliography, citations, citation contexts, and source-grounded summaries were accepted and aggregated. Completion is ready-to-finalize, not corpus publication.",
    "retry_required": "The worker must reacquire the task, inspect diagnostics, and submit only unresolved markup fragments, or one complete corrected JSON object for a structured task. Valid markup fragments are retained by the server.",
    "stale_claim": "Stop using the old token. A coordinator resumes expired or interrupted work; a worker may then call get_task(task_id). Never bypass fencing.",
    "host_debug": "Only MCP requests/results/errors are captured automatically. Forward selected host messages, tool grants, dispatch attempts and worker outcomes explicitly with record_run_event.",
}
_DIAGNOSTIC_FIXES = {
    "artifact_already_exists": "Do not replace an existing canonical artifact.",
    "bibliography_boundary_without_heading": "Place the bibliography boundary around its References or Bibliography heading and entries.",
    "bibliography_entry_outside_region": "Mark entries only inside <pc-bibliography>.",
    "bibliography_entry_outside_scope": "Keep each entry inside one marked bibliography range.",
    "ambiguous_same_line_bibliography_entries": "Use one source unit per title or unknown-style bibliography entry.",
    "incomplete_bibliography_entry": "Wrap one complete bibliography entry in its declared style.",
    "citation_inside_bibliography": "Remove citation markers from the bibliography region.",
    "conflicting_citation_references": "Use either ref or refs, not both.",
    "empty_bibliography_region": "Include bibliography content after the marked heading.",
    "empty_citation_span": "Include printed citation text inside <pc-cite>.",
    "empty_fragment": "Include visible source text with the markup.",
    "empty_fragment_response": "Submit the required addressed markup fragments.",
    "field_outside_bibliography": "Move metadata fields directly inside their <pc-bib> entry.",
    "fragment_outside_task_scope": "Use only source ranges assigned to this task.",
    "invalid_bibliography_type": "Use numeric, alphanumeric, author_year, author, title, mixed, or unknown.",
    "invalid_citation_reference": "Use syntactically valid canonical bib_* IDs.",
    "invalid_citation_resolution": "Use only ambiguous, missing_reference, or unresolved as the resolution reason.",
    "conflicting_citation_resolution": "Use bibliography handles or an unresolved resolution reason, never both.",
    "invalid_pc_attribute": "Remove unsupported marker attributes.",
    "invalid_title_count": "Mark exactly one printed title.",
    "invalid_unit_range": "Use a source line range assigned to this task.",
    "invalid_year": "Mark the exact printed four-digit year.",
    "invalid_year_count": "Mark at most one printed year.",
    "malformed_fragment_header": "Use an addressed header such as @@ [L4] @@.",
    "malformed_pc_marker": "Use supported paired pc-* markers and quoted attributes.",
    "marker_not_allowed_in_bibliography_enrichment": "Add only optional bibliography metadata fields.",
    "marker_not_allowed_in_bibliography_index": "Add only <pc-bib> entry markers.",
    "marker_not_allowed_in_citations": "Add only <pc-cite> markers.",
    "marker_not_allowed_in_structure": "Add only structure and bibliography-boundary markers.",
    "mismatched_pc_marker": "Correct the opening and closing pc-* marker pair.",
    "missing_bibliography_boundary": "Mark the complete bibliography region from its heading through its final entry.",
    "overlapping_fragments": "Submit non-overlapping markup fragments.",
    "source_anchor_ambiguous": "Narrow the addressed range or include enough visible text to match once.",
    "source_anchor_missing": "Copy the exact contiguous source text, including Markdown punctuation and URLs.",
    "source_text_rewritten": "Restore the exact printed source text and add tags only.",
    "unclosed_pc_marker": "Add the matching closing pc-* marker.",
    "unknown_bibliography_id": "Preserve the canonical bibliography ID supplied by the indexing phase.",
    "unit_count_changed": "Preserve every physical source line boundary.",
    "unmarked_bibliography_text": "Wrap this nonblank bibliography text in a complete <pc-bib> entry.",
    "upstream_marker_changed": "Preserve every marker accepted by the earlier stage.",
    "citation_context_coverage_mismatch": "Return one record for every assigned occurrence_id and no extra records.",
    "citation_missing_from_current_context": "Include the assigned citation source units in context.current.",
    "invalid_json_response": "Return one complete JSON object matching the task response schema.",
    "source_evidence_mismatch": "Copy the complete visible text of every cited source unit exactly.",
    "source_evidence_outside_task_scope": "Use only source units in the task's allowed ranges.",
    "summary_section_coverage_mismatch": "Return one record for every assigned section_id and no extra records.",
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _timestamp(value: datetime | None) -> str | None:
    return value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None


def _worker_diagnostics(
    diagnostics: list[dict[str, Any]],
    source_lines: list[str],
    *,
    can_retry: bool,
) -> list[dict[str, Any]]:
    items: dict[str | None, dict[str, Any]] = {}
    fixes: dict[str | None, list[str]] = {}
    for diagnostic in diagnostics:
        fix = _DIAGNOSTIC_FIXES.get(
            diagnostic.get("code"),
            "Correct the submitted markup.",
        )
        units = diagnostic.get("units") or [None]
        for unit in units:
            item = items.setdefault(unit, {})
            if unit is not None:
                item["line"] = unit
                if (
                    isinstance(unit, str)
                    and unit.startswith("L")
                    and unit[1:].isdigit()
                ):
                    index = int(unit[1:]) - 1
                    if 0 <= index < len(source_lines):
                        item["source_line"] = source_lines[index]
            line_fixes = fixes.setdefault(unit, [])
            if fix not in line_fixes:
                line_fixes.append(fix)

    result = []
    for unit, item in items.items():
        suffix = (
            "Correct only unresolved fragments; accepted fragments are retained."
            if can_retry
            else "The server preserved the safest valid result; do not retry."
        )
        item["instruction"] = " ".join([*fixes[unit], suffix])
        result.append(item)
    return result


def _traced(method: Callable[..., Any]) -> Callable[..., Any]:
    method_signature = signature(method)

    @wraps(method)
    def call(self: IngestService, *args: Any, **kwargs: Any) -> Any:
        arguments = dict(method_signature.bind(self, *args, **kwargs).arguments)
        arguments.pop("self")
        targets = self._trace_targets(arguments)
        return self._execute(
            method.__name__, arguments, targets, lambda: method(self, *args, **kwargs)
        )

    return call


@dataclass(frozen=True)
class ExtractedPdf:
    text: str
    page_count: int
    extractor: str
    extractor_version: str


class IngestService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        settings.prepare()
        self.store = ArtifactStore(settings.artifacts)
        self._docling_converter: DocumentConverter | None = None

    def _database(self):
        return locked_connection(self.settings.database)

    def _corpus(self) -> CorpusStore:
        return CorpusStore(self.settings.corpus_database)

    @staticmethod
    def _identifier(prefix: str) -> str:
        alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
        return prefix + "_" + "".join(secrets.choice(alphabet) for _ in range(12))

    def _task_id(self, database: Any) -> str:
        while True:
            task_id = "t_" + "".join(
                secrets.choice(
                    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
                )
                for _ in range(6)
            )
            if (
                database.execute(
                    "SELECT 1 FROM tasks WHERE task_id = ?", [task_id]
                ).fetchone()
                is None
            ):
                return task_id


    def _trace_targets(self, arguments: dict[str, Any]) -> list[tuple[str | None, Any]]:
        with self._database() as database:
            if arguments.get("run_id") is not None:
                rows = database.execute(
                    "SELECT run_id, debug FROM ingest_runs WHERE run_id = ?",
                    [arguments["run_id"]],
                ).fetchall()
            elif "task_id" in arguments:
                rows = database.execute(
                    "SELECT r.run_id, r.debug FROM ingest_runs r JOIN run_tasks rt ON rt.run_id = r.run_id WHERE rt.task_id = ?",
                    [arguments["task_id"]],
                ).fetchall()
            else:
                rows = database.execute(
                    "SELECT run_id, debug FROM ingest_runs WHERE state <> 'completed'"
                ).fetchall()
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
        request_id = IngestService._identifier("req")
        for run_id, path in targets:
            append_trace(
                path,
                "tool.request",
                {"tool": tool, "arguments": arguments},
                run_id=run_id,
                request_id=request_id,
            )
        try:
            result = operation()
        except BaseException as exc:
            for run_id, path in targets:
                append_trace(
                    path,
                    "tool.error",
                    {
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
                {"tool": tool, "result": result},
                run_id=run_id,
                request_id=request_id,
            )
        return result

    @staticmethod
    def _normalize(raw: str) -> str:
        normalized = raw.replace("\r\n", "\n").replace("\r", "\n")
        normalized = "\n".join(line.rstrip() for line in normalized.split("\n"))
        return normalized.rstrip("\n") + "\n"

    def _extract_pdf(self, content: bytes) -> ExtractedPdf:
        if self._docling_converter is None:
            options = PdfPipelineOptions()
            options.do_ocr = False
            options.do_table_structure = True
            self._docling_converter = DocumentConverter(
                format_options={
                    InputFormat.PDF: PdfFormatOption(pipeline_options=options)
                }
            )
        try:
            result = self._docling_converter.convert(
                DocumentStream(name="source.pdf", stream=BytesIO(content))
            )
            text = result.document.export_to_markdown()
        except Exception as exc:
            raise ValidationError("source is not a readable PDF") from exc
        if not text.strip():
            raise ValidationError("PDF has no extractable text; OCR is deferred")
        return ExtractedPdf(
            text=text,
            page_count=len(result.document.pages),
            extractor="Docling",
            extractor_version=version("docling"),
        )

    @staticmethod
    def _stage_kind(stage: str) -> str:
        return stage.split(":", 1)[0]

    @staticmethod
    def _prompt(stage: str, phase: str = "main") -> str:
        kind = IngestService._stage_kind(stage)
        name = (
            f"bibliography_{phase}"
            if kind == "bibliography"
            else kind
        )
        return (
            files("paperclaw_mcp")
            .joinpath("prompts", f"{name}.md")
            .read_text(encoding="utf-8")
        )

    def _create_bibliography_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
    ) -> str:
        records = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        ranges = [
            {
                "start": int(region["content_start"][1:]),
                "end": int(region["content_end"][1:]),
            }
            for region in records["bibliographies"]
        ]
        task_id = self._task_id(database)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, 'bibliography', 'pending', ?, ?, 'index', ?, ?, CAST(? AS JSON),
                   'normalized.structure.txt', 'normalized.bibliography.txt', ?
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                min(item["start"] for item in ranges),
                max(item["end"] for item in ranges),
                json.dumps(ranges),
                sha256(self._prompt("bibliography", "index").encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        return task_id

    def _create_citation_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> list[str]:
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        line_count = len(
            addressed_units(
                self.store.read_text(revision_id, "normalized.bibliography.txt")
            )
        )
        excluded: set[int] = set()
        for region in structure["bibliographies"]:
            first = int(region["heading_unit"][1:])
            last = int(region["content_end"][1:])
            excluded.update(range(first, last + 1))

        ranges: list[tuple[int, int]] = []
        start: int | None = None
        for line in range(1, line_count + 2):
            available = line <= line_count and line not in excluded
            if available and start is None:
                start = line
            if start is not None and (
                not available or line - start >= _CITATION_SHARD_LINES
            ):
                end = line - 1
                ranges.append((start, end))
                start = line if available else None

        task_ids: list[str] = []
        for ordinal, (first, last) in enumerate(ranges, 1):
            task_id = self._task_id(database)
            stage = f"citations:{ordinal:04d}"
            database.execute(
                """INSERT INTO tasks(
                       task_id, revision_id, stage, state, dependency_task_id,
                       max_attempts, phase, scope_start, scope_end, scope_ranges,
                       input_artifact, output_artifact, prompt_sha256
                   ) VALUES (
                       ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                       'normalized.bibliography.txt', 'normalized.citations.txt', ?
                   )""",
                [
                    task_id,
                    revision_id,
                    stage,
                    bibliography_task_id,
                    _MAX_ATTEMPTS,
                    first,
                    last,
                    json.dumps([{"start": first, "end": last}]),
                    sha256(self._prompt("citations").encode()),
                ],
            )
            database.execute(
                "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
                [run_id, task_id],
            )
            task_ids.append(task_id)
        return task_ids

    @staticmethod
    def _decode_ranges(value: Any) -> list[dict[str, int]]:
        ranges = json.loads(value) if isinstance(value, str) else value
        return list(ranges or [])

    @staticmethod
    def _unit_line(unit: str) -> int:
        return int(unit[1:])

    @classmethod
    def _record_in_ranges(
        cls,
        record: dict[str, Any],
        ranges: list[dict[str, int]],
    ) -> bool:
        lines = [cls._unit_line(unit) for unit in record["source_units"]]
        return bool(lines) and any(
            item["start"] <= min(lines) and max(lines) <= item["end"]
            for item in ranges
        )

    def _create_structured_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        *,
        stage: str,
        dependency_task_id: str,
        ranges: list[dict[str, int]],
        output_artifact: str,
    ) -> str:
        task_id = self._task_id(database)
        kind = self._stage_kind(stage)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                   'normalized.citations.txt', ?, ?
               )""",
            [
                task_id,
                revision_id,
                stage,
                dependency_task_id,
                _MAX_ATTEMPTS,
                min(item["start"] for item in ranges),
                max(item["end"] for item in ranges),
                json.dumps(ranges),
                output_artifact,
                sha256(self._prompt(kind).encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        return task_id

    def _create_enrichment_tasks(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        dependency_task_id: str,
        citations: dict[str, Any],
    ) -> list[str]:
        created: list[str] = []
        citation_rows = database.execute(
            """SELECT task_id, scope_ranges
               FROM tasks
               WHERE revision_id = ? AND stage LIKE 'citations:%'
               ORDER BY scope_start, stage""",
            [revision_id],
        ).fetchall()
        all_ranges: list[dict[str, int]] = []
        context_ordinal = 0
        for citation_task_id, scope_value in citation_rows:
            ranges = self._decode_ranges(scope_value)
            all_ranges.extend(ranges)
            assigned = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            if not assigned:
                continue
            context_ordinal += 1
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"citation_contexts:{context_ordinal:04d}",
                    dependency_task_id=citation_task_id,
                    ranges=ranges,
                    output_artifact="citation_contexts.json",
                )
            )

        if not all_ranges:
            line_count = len(
                addressed_units(
                    self.store.read_text(revision_id, "normalized.citations.txt")
                )
            )
            all_ranges = [{"start": 1, "end": line_count}]

        created.append(
            self._create_structured_task(
                database,
                run_id,
                revision_id,
                stage="summaries:paper",
                dependency_task_id=dependency_task_id,
                ranges=all_ranges,
                output_artifact="summaries.json",
            )
        )

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        sections = [
            section
            for section in structure["sections"]
            if section.get("role") not in {"references", "bibliography"}
            and section.get("source_units")
        ]
        batches: list[list[dict[str, Any]]] = []
        current: list[dict[str, Any]] = []
        current_size = 0
        for section in sections:
            section_size = len(section["source_units"])
            if current and current_size + section_size > _SUMMARY_BATCH_LINES:
                batches.append(current)
                current, current_size = [], 0
            current.append(section)
            current_size += section_size
        if current:
            batches.append(current)

        for ordinal, batch in enumerate(batches, 1):
            ranges = [
                {
                    "start": self._unit_line(section["source_units"][0]),
                    "end": self._unit_line(section["source_units"][-1]),
                }
                for section in batch
            ]
            created.append(
                self._create_structured_task(
                    database,
                    run_id,
                    revision_id,
                    stage=f"summaries:sections:{ordinal:04d}",
                    dependency_task_id=dependency_task_id,
                    ranges=ranges,
                    output_artifact="summaries.json",
                )
            )
        return created

    def _structured_assignment(
        self,
        revision_id: str,
        stage: str,
        ranges: list[dict[str, int]],
    ) -> dict[str, Any]:
        kind = self._stage_kind(stage)
        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        if kind == "citation_contexts":
            citations = json.loads(
                self.store.read_text(revision_id, "citations.json")
            )
            return {
                "kind": "citation_contexts",
                "occurrences": [
                    occurrence
                    for occurrence in citations["occurrences"]
                    if self._record_in_ranges(occurrence, ranges)
                ],
            }
        if kind == "summaries":
            assignment_kind = "paper" if stage == "summaries:paper" else "sections"
            sections = [
                section
                for section in structure["sections"]
                if section.get("role") not in {"references", "bibliography"}
                and self._record_in_ranges(section, ranges)
            ]
            return {
                "kind": assignment_kind,
                "revision_id": revision_id,
                "sections": sections,
            }
        raise ValidationError(f"unsupported structured task stage: {stage}")

    def _scan(self, run_id: str) -> list[dict[str, str]]:
        imported: list[dict[str, str]] = []
        # Each source commits independently so a later bad PDF cannot erase work.
        for source in sorted(self.settings.inbox.iterdir()):
            if (
                source.suffix.lower() != ".pdf"
                or source.is_symlink()
                or not source.is_file()
            ):
                continue
            with self._database() as database:
                before = source.stat()
                content = source.read_bytes()
                after = source.stat()
                if (before.st_size, before.st_mtime_ns) != (
                    after.st_size,
                    after.st_mtime_ns,
                ):
                    raise ValidationError(
                        f"source changed while importing: {source.name}"
                    )
                digest = sha256(content)
                if (
                    database.execute(
                        "SELECT source_id FROM sources WHERE sha256 = ?", [digest]
                    ).fetchone()
                    is not None
                ):
                    continue
                extracted = self._extract_pdf(content)
                source_id, ingest_id, revision_id = (
                    self._identifier("src"),
                    self._identifier("ing"),
                    self._identifier("rev"),
                )
                normalized = addressed_view(self._normalize(extracted.text))
                self.store.write_once_bytes(revision_id, "source.pdf", content)
                self.store.write_once_text(revision_id, "raw.txt", extracted.text)
                self.store.write_once_text(revision_id, "normalized.txt", normalized)
                database.execute(
                    "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
                    [source_id, digest, source.name, len(content)],
                )
                database.execute(
                    "INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version, page_count, source_complete, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        revision_id,
                        source_id,
                        ingest_id,
                        extracted.extractor,
                        extracted.extractor_version,
                        extracted.page_count,
                        True,
                        "processing",
                    ],
                )
                structure_task = self._task_id(database)
                database.execute(
                    """INSERT INTO tasks(
                           task_id, revision_id, stage, state, max_attempts,
                           phase, input_artifact, output_artifact,
                           input_sha256, prompt_sha256
                       ) VALUES (
                           ?, ?, 'structure', 'pending', ?, 'main',
                           'normalized.txt', 'normalized.structure.txt', ?, ?
                       )""",
                    [
                        structure_task,
                        revision_id,
                        _MAX_ATTEMPTS,
                        sha256(normalized.encode()),
                        sha256(self._prompt("structure").encode()),
                    ],
                )
                database.execute(
                    "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
                    [run_id, structure_task],
                )
                imported.append(
                    {
                        "source_id": source_id,
                        "ingest_id": ingest_id,
                        "revision_id": revision_id,
                    }
                )
        with self._database() as database:
            database.execute(
                "UPDATE ingest_runs SET scan_complete = true, last_error = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )
        return imported

    def ingest(self, debug: bool = True) -> dict[str, Any]:
        run_id = self._identifier("run")
        enabled = debug or self.settings.debug
        targets = [(run_id, self.settings.run_debug_trace(run_id))] if enabled else []

        def start() -> dict[str, Any]:
            with self._database() as database:
                database.execute(
                    "INSERT INTO ingest_runs(run_id, debug) VALUES (?, ?)",
                    [run_id, enabled],
                )
            try:
                self._scan(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
            with self._database() as database:
                return self._snapshot(database, run_id)

        return self._execute("ingest", {"debug": debug}, targets, start)

    def _record_run_error(self, run_id: str, error: Exception) -> None:
        with self._database() as database:
            database.execute(
                "UPDATE ingest_runs SET state = 'blocked', last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
                [type(error).__name__, run_id],
            )

    @_traced
    def inbox_scan(self) -> list[dict[str, str]]:
        """Compatibility import entry point; each scan still creates a resumable run."""
        return self.ingest()["imported"]

    @staticmethod
    def _require_run(database: Any, run_id: str) -> tuple[Any, ...]:
        row = database.execute(
            "SELECT state, debug, scan_complete, blocked_reason, last_error, created_at FROM ingest_runs WHERE run_id = ?",
            [run_id],
        ).fetchone()
        if row is None:
            raise ValidationError("unknown run_id")
        return row

    def _snapshot(self, database: Any, run_id: str) -> dict[str, Any]:
        run = self._require_run(database, run_id)
        rows = database.execute(
            """SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts,
                      t.max_attempts, t.lease_expires_at,
                      t.claim_token IS NOT NULL, parent.state, t.phase,
                      t.scope_start, t.scope_end, t.warning_count
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
               WHERE rt.run_id = ? ORDER BY t.created_at, t.task_id""",
            [run_id],
        ).fetchall()
        counts = dict.fromkeys(_TASK_STATES, 0)
        ready: list[dict[str, str]] = []
        tasks: list[dict[str, Any]] = []
        recoverable: list[str] = []
        now = _utcnow()
        for (
            task_id,
            revision_id,
            stage,
            state,
            attempts,
            maximum,
            expires,
            claimed,
            dependency,
            phase,
            scope_start,
            scope_end,
            warning_count,
        ) in rows:
            counts[state] = counts.get(state, 0) + 1
            kind = self._stage_kind(stage)
            task = {
                "task_id": task_id,
                "revision_id": revision_id,
                "stage": kind,
                "phase": phase,
                "state": state,
                "attempts": attempts,
                "max_attempts": maximum,
                "warning_count": warning_count,
                "lease_expires_at": _timestamp(expires),
            }
            if scope_start is not None:
                task["scope"] = {
                    "start_line": scope_start,
                    "end_line": scope_end,
                }
            tasks.append(task)
            if (
                state in {"pending", "retry_required"}
                and attempts < maximum
                and dependency in {
                    None,
                    "accepted",
                    "accepted_with_warnings",
                }
            ):
                ready.append(
                    {
                        "task_id": task_id,
                        "revision_id": revision_id,
                        "stage": kind,
                        "phase": phase,
                        "worker_agent": (
                            "paperclaw-worker-standard"
                            if kind in {"citation_contexts", "summaries"}
                            else "paperclaw-worker-mini"
                        ),
                        "worker_instruction": self._worker_instruction(task_id),
                    }
                )
            if state == "running" and (
                not claimed or expires is None or expires <= now
            ):
                recoverable.append(task_id)
        revisions = database.execute(
            """SELECT DISTINCT r.source_id, r.ingest_id, r.revision_id, r.status
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions r ON r.revision_id = t.revision_id WHERE rt.run_id = ?
               ORDER BY r.revision_id""",
            [run_id],
        ).fetchall()
        fully_accepted = all(
            status in {"ready_to_finalize", "ready_to_finalize_with_warnings"}
            for _, _, _, status in revisions
        )
        blockers: list[dict[str, Any]] = []
        if not run[2]:
            blockers.append({"code": "scan_incomplete", "error_type": run[4]})
        if run[3]:
            blockers.append({"code": run[3]})
        if recoverable:
            blockers.append(
                {"code": "expired_or_unleased_tasks", "task_ids": recoverable}
            )
        successful = {"accepted", "accepted_with_warnings"}
        exhausted = [
            row[0]
            for row in rows
            if row[3] == "aborted"
            or (row[3] not in successful and row[4] >= row[5])
        ]
        if exhausted:
            blockers.append({"code": "attempts_exhausted", "task_ids": exhausted})
        accepted_count = counts["accepted"] + counts["accepted_with_warnings"]
        if not run[2]:
            state = "blocked"
        elif accepted_count == len(rows) and fully_accepted:
            state = "completed"
        elif run[3]:
            state = "blocked"
        elif ready:
            state = "runnable"
        elif recoverable:
            state = "blocked"
        elif counts["running"]:
            state = "waiting"
        else:
            state = "blocked"
            if not blockers:
                blockers.append({"code": "unsatisfied_dependencies_or_missing_stages"})
        if state != run[0]:
            database.execute(
                "UPDATE ingest_runs SET state = ?, updated_at = current_timestamp, finished_at = CASE WHEN ? = 'completed' THEN current_timestamp ELSE NULL END WHERE run_id = ?",
                [state, state, run_id],
            )
        policy = {
            "worker_agent": "Use each ready_tasks entry's worker_agent.",
            "one_task_per_worker": True,
            "worker_input": "Pass only that entry's worker_instruction string, with no inherited coordinator context or evidence.",
            "max_parallel_workers": 32,
            "required_tools": _REQUIRED_TOOLS,
            "task_only_tool_surface_required": True,
            "coordinator_must_not_call_task_tools": True,
            "capability_preflight": "Inspect the effective runtime profile/tool grants before dispatch. If isolation is unsupported or any required tool is missing, report capability_unavailable via ingest_continue; never substitute an unrestricted worker or read evidence in the coordinator.",
        }
        next_call: dict[str, Any] | None = {
            "tool": "ingest_continue",
            "arguments": {"run_id": run_id, "worker_outcomes": []},
        }
        action = "delegate_ready_tasks" if state == "runnable" else "wait_for_workers"
        if state == "completed":
            action, next_call = "report_completed", None
        elif state == "blocked":
            if run[3] == "worker_capability_unavailable":
                action = "repair_worker_capability"
            elif not run[2] or recoverable:
                action = "resume_run"
            else:
                action = "operator_intervention"
            next_call = (
                {"tool": "ingest_resume", "arguments": {"run_id": run_id}}
                if action != "operator_intervention"
                else None
            )
        worker_rows = database.execute(
            "SELECT task_id, worker_id, outcome FROM run_workers WHERE run_id = ? ORDER BY created_at, association_id",
            [run_id],
        ).fetchall()
        return {
            "run_id": run_id,
            "state": state,
            "scan_complete": run[2],
            "created_at": _timestamp(run[5]),
            "imported": [
                {"source_id": row[0], "ingest_id": row[1], "revision_id": row[2]}
                for row in revisions
            ],
            "ready_tasks": ready,
            "tasks": tasks,
            "task_counts": counts,
            "worker_outcomes": [
                {"task_id": row[0], "worker_id": row[1], "outcome": row[2]}
                for row in worker_rows
            ],
            "blockers": blockers,
            "debug": {
                "enabled": run[1],
                "trace_path": str(self.settings.run_debug_trace(run_id))
                if run[1]
                else None,
                "host_events": "explicit record_run_event only",
            },
            "next": {
                "action": action,
                "next_call": next_call,
                "dispatch_policy": policy,
                "terminal": state == "completed",
                "terminal_meaning": (
                    "Structure, bibliography, citations, citation contexts, and source-grounded summaries were aggregated; ready to finalize, with warnings when reported."
                    if state == "completed" and rows
                    else "Inbox scan completed with no new work in this run; other unfinished runs may exist."
                    if state == "completed"
                    else "Not complete: required structure, bibliography, citation, context, or summary work remains."
                ),
                "worker_outcomes_rule": "Replace worker_outcomes with observed host statuses; database acceptance is authoritative, never a worker's completion claim.",
            },
            "cookbook": _COOKBOOK,
        }

    @_traced
    def ingest_status(self, run_id: str | None = None) -> dict[str, Any]:
        with self._database() as database:
            if run_id is not None:
                return self._snapshot(database, run_id)
            run_ids = [
                row[0]
                for row in database.execute(
                    "SELECT run_id FROM ingest_runs WHERE state <> 'completed' ORDER BY created_at, run_id"
                ).fetchall()
            ]
            snapshots = [self._snapshot(database, item) for item in run_ids]
            completed = database.execute(
                "SELECT count(*) FROM ingest_runs WHERE state = 'completed'"
            ).fetchone()[0]
            return {
                "unfinished_runs": [
                    item for item in snapshots if item["state"] != "completed"
                ],
                "completed_run_count": completed,
                "next": {
                    "action": "select_run_to_resume"
                    if any(item["state"] != "completed" for item in snapshots)
                    else "ingest_new_work",
                    "tool": "ingest_resume"
                    if any(item["state"] != "completed" for item in snapshots)
                    else "ingest",
                },
                "cookbook": _COOKBOOK,
            }

    def finalize_revision(self, revision_id: str) -> dict[str, Any]:
        """Publish an accepted ingest bundle into the separate corpus store."""
        result = self._corpus().finalize_revision(
            workflow_db=self.settings.database,
            artifact_root=self.settings.artifacts,
            revision_id=revision_id,
        )
        return {
            **result,
            "revision_id": revision_id,
            "ingestion_state": "completed",
            "publication_state": result["state"],
        }

    def corpus_publication(self, publication_id: str) -> dict[str, Any] | None:
        """Read one finalized publication without exposing workflow tables."""
        if not self.settings.corpus_database.is_file():
            return None
        return self._corpus().publication(publication_id)

    def corpus_citations(self, publication_id: str) -> list[dict[str, Any]]:
        """Read occurrence-preserving citations for one finalized publication."""
        if not self.settings.corpus_database.is_file():
            return []
        return self._corpus().citations_for(publication_id)

    def corpus_summaries(self, publication_id: str) -> dict[str, Any]:
        """Read source-grounded paper and section summaries."""
        if not self.settings.corpus_database.is_file():
            return {"paper": None, "sections": []}
        return self._corpus().summaries_for(publication_id)

    def corpus_analysis(
        self,
        publication_id: str,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read preserved analysis or legacy claim records for a publication."""
        if not self.settings.corpus_database.is_file():
            return []
        return self._corpus().analysis_for(publication_id, kind)

    def corpus_search(
        self,
        query: str,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Find corpus publications by title or publication/revision identifier."""
        return self._corpus().search_publications(query, limit=limit)

    def _recover(self, database: Any, run_id: str) -> list[str]:
        rows = database.execute(
            """SELECT t.task_id, t.attempts, t.max_attempts FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? AND t.state = 'running'
                 AND (t.claim_token IS NULL OR t.lease_expires_at IS NULL OR t.lease_expires_at <= ?)""",
            [run_id, _utcnow()],
        ).fetchall()
        for task_id, attempts, maximum in rows:
            state = (
                "aborted"
                if attempts >= maximum
                else "retry_required"
                if attempts
                else "pending"
            )
            database.execute(
                "UPDATE tasks SET state = ?, claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL WHERE task_id = ?",
                [state, task_id],
            )
        database.execute(
            """UPDATE tasks SET state = 'pending' WHERE state = 'blocked'
               AND task_id IN (
                   SELECT child.task_id
                   FROM tasks child
                   JOIN tasks parent
                     ON parent.task_id = child.dependency_task_id
                   WHERE parent.state IN ('accepted', 'accepted_with_warnings')
               )"""
        )
        return [row[0] for row in rows]

    @_traced
    def ingest_resume(self, run_id: str) -> dict[str, Any]:
        with self._database() as database:
            run = self._require_run(database, run_id)
            recovered = self._recover(database, run_id)
            database.execute(
                "UPDATE ingest_runs SET blocked_reason = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )
        if not run[2]:
            try:
                self._scan(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
        with self._database() as database:
            result = self._snapshot(database, run_id)
        result["recovered_task_ids"] = recovered
        return result

    @_traced
    def ingest_continue(
        self, run_id: str, worker_outcomes: list[dict]
    ) -> dict[str, Any]:
        with self._database() as database:
            self._require_run(database, run_id)
            for item in worker_outcomes:
                if not isinstance(item, dict) or set(item) - {
                    "task_id",
                    "worker_id",
                    "outcome",
                }:
                    raise ValidationError(
                        "worker outcomes permit only task_id, worker_id and outcome; never forward source evidence or tokens"
                    )
                task_id, outcome, worker_id = (
                    item.get("task_id"),
                    item.get("outcome"),
                    item.get("worker_id"),
                )
                if (
                    not isinstance(task_id, str)
                    or not isinstance(outcome, str)
                    or outcome not in _WORKER_OUTCOMES
                    or (worker_id is not None and not isinstance(worker_id, str))
                ):
                    raise ValidationError(
                        "invalid worker outcome: expected task_id, optional worker_id, and completed/failed/interrupted/lost/capability_unavailable"
                    )
                if (
                    database.execute(
                        "SELECT 1 FROM run_tasks WHERE run_id = ? AND task_id = ?",
                        [run_id, task_id],
                    ).fetchone()
                    is None
                ):
                    raise ValidationError("worker task does not belong to this run")
                database.execute(
                    "INSERT INTO run_workers(association_id, run_id, task_id, worker_id, outcome) VALUES (?, ?, ?, ?, ?)",
                    [self._identifier("worker"), run_id, task_id, worker_id, outcome],
                )
                if outcome == "capability_unavailable":
                    database.execute(
                        "UPDATE ingest_runs SET blocked_reason = 'worker_capability_unavailable' WHERE run_id = ?",
                        [run_id],
                    )
            recovered = self._recover(database, run_id)
            result = self._snapshot(database, run_id)
        result["recovered_task_ids"] = recovered
        return result

    @_traced
    def record_run_event(
        self, run_id: str, event: str, payload: dict
    ) -> dict[str, Any]:
        if not event or len(event) > 120 or not isinstance(payload, dict):
            raise ValidationError(
                "event must be a nonempty name of at most 120 characters and payload must be an object"
            )
        with self._database() as database:
            run = self._require_run(database, run_id)
        if run[1]:
            append_trace(
                self.settings.run_debug_trace(run_id),
                "host." + event,
                payload,
                run_id=run_id,
            )
        return {
            "run_id": run_id,
            "recorded": bool(run[1]),
            "debug_enabled": bool(run[1]),
        }

    @_traced
    def ready_tasks(self) -> list[dict[str, str]]:
        with self._database() as database:
            rows = database.execute(
                """SELECT t.task_id, t.revision_id, t.stage, t.phase
                   FROM tasks t
                   LEFT JOIN tasks parent
                     ON parent.task_id = t.dependency_task_id
                   WHERE t.state IN ('pending', 'retry_required')
                     AND t.attempts < t.max_attempts
                     AND (
                         t.dependency_task_id IS NULL
                         OR parent.state IN ('accepted', 'accepted_with_warnings')
                     )
                   ORDER BY t.created_at, t.task_id"""
            ).fetchall()
        return [
            {
                "task_id": row[0],
                "revision_id": row[1],
                "stage": self._stage_kind(row[2]),
                "phase": row[3],
                "worker_instruction": self._worker_instruction(row[0]),
            }
            for row in rows
        ]

    @staticmethod
    def _worker_instruction(task_id: str) -> str:
        return (
            "You are a PaperClaw task agent. Pull task ID "
            f"{task_id} with get_task and execute that task. Do nothing else."
        )

    @staticmethod
    def _stale_claim(task_id: str) -> dict[str, Any]:
        return {
            "error": "stale_claim",
            "next": {
                "action": "stop_using_claim",
                "coordinator_action": "ingest_resume for expired or legacy-unleased work; live leases must expire first",
                "acquire": {"tool": "get_task", "arguments": {"task_id": task_id}},
                "instructions": _COOKBOOK["stale_claim"],
            },
        }

    @staticmethod
    def _valid_claim(
        state: str, expected: str | None, expires: datetime | None, token: str
    ) -> bool:
        return (
            state == "running"
            and isinstance(token, str)
            and token.isascii()
            and bool(expected)
            and secrets.compare_digest(expected, token)
            and expires is not None
            and expires > _utcnow()
        )

    @_traced
    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, state, attempts, max_attempts,
                          input_artifact, dependency_task_id, phase,
                          scope_ranges, accepted_content, warning_count
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
            if (
                row is None
                or row[2] not in {"pending", "retry_required"}
                or row[3] >= row[4]
            ):
                return {
                    "error": "task_unavailable",
                    "next": {
                        "action": "coordinator_check_run",
                        "instructions": "Call ingest_status or ingest_resume through the coordinator. Do not reset the task or reuse a stale token.",
                    },
                }
            (
                revision_id,
                stage,
                _,
                attempts,
                maximum,
                input_artifact,
                dependency_id,
                phase,
                scope_value,
                accepted_content,
                warning_count,
            ) = row
            if dependency_id is not None:
                parent = database.execute(
                    "SELECT state FROM tasks WHERE task_id = ?",
                    [dependency_id],
                ).fetchone()
                if parent is None or parent[0] not in {
                    "accepted",
                    "accepted_with_warnings",
                }:
                    return {"error": "task_unavailable"}
            kind = self._stage_kind(stage)
            paper_text = self.store.read_text(
                revision_id,
                input_artifact or _STAGE_ARTIFACTS[kind][0],
            )
            units = addressed_units(paper_text)
            scope = (
                json.loads(scope_value)
                if isinstance(scope_value, str)
                else scope_value
            ) or [{"start": 1, "end": len(units)}]
            previous = database.execute(
                "SELECT diagnostics FROM task_submissions WHERE task_id = ? ORDER BY attempt DESC, created_at DESC LIMIT 1",
                [task_id],
            ).fetchone()
            prior = None
            if previous is not None:
                diagnostics = (
                    json.loads(previous[0])
                    if isinstance(previous[0], str)
                    else previous[0]
                )
                prior = {
                    "diagnostics": _worker_diagnostics(
                        diagnostics, units, can_retry=True
                    )
                }
            token = secrets.token_urlsafe(32)
            now = _utcnow()
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            database.execute(
                "UPDATE tasks SET state = 'running', input_sha256 = ?, claim_token = ?, claimed_at = ?, lease_expires_at = ? WHERE task_id = ?",
                [sha256(paper_text.encode()), token, now, expires, task_id],
            )
            result: dict[str, Any] = {
                "task_id": task_id,
                "stage": kind,
                "phase": phase,
                "attempt": attempts + 1,
                "max_attempts": maximum,
                "claim_token": token,
                "lease_expires_at": _timestamp(expires),
                "lease_seconds": self.settings.task_lease_seconds,
                "instructions": self._prompt(stage, phase),
                "source": {
                    "line_count": len(units),
                    "allowed_ranges": [
                        {
                            "start_line": item["start"],
                            "end_line": item["end"],
                        }
                        for item in scope
                    ],
                },
                "response_format": (
                    "json_object"
                    if kind in {"citation_contexts", "summaries"}
                    else "anchored_pc_markup_fragments"
                ),
                "accepted_fragment_count": (
                    0
                    if kind in {"citation_contexts", "summaries"}
                    else len(split_fragments(accepted_content or ""))
                ),
                "warning_count": warning_count,
                "previous_attempt": prior,
                "next": {
                    "action": "read_source_ranges",
                    "required_claim_token": True,
                    "renewal": "Call renew_task_lease(task_id, claim_token) before lease_expires_at; never continue on stale_claim.",
                },
            }
            if kind == "citations":
                bibliography = json.loads(
                    self.store.read_text(
                        revision_id,
                        "bibliography.records.json",
                    )
                )
                result["bibliography"] = {
                    "type": bibliography["bibliography_type"]["resolved"],
                    "references": [
                        {
                            "id": reference["handle"],
                            "printed_text": reference["printed_text"],
                        }
                        for reference in bibliography["references"]
                    ],
                }
            elif kind in {"citation_contexts", "summaries"}:
                result["assignment"] = self._structured_assignment(
                    revision_id,
                    stage,
                    scope,
                )
            return result

    @_traced
    def renew_task_lease(self, task_id: str, claim_token: str) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                "SELECT state, claim_token, lease_expires_at FROM tasks WHERE task_id = ?",
                [task_id],
            ).fetchone()
            if row is None or not self._valid_claim(*row, claim_token):
                return self._stale_claim(task_id)
            expires = _utcnow() + timedelta(seconds=self.settings.task_lease_seconds)
            database.execute(
                "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ?",
                [expires, task_id],
            )
            return {
                "task_id": task_id,
                "lease_expires_at": _timestamp(expires),
                "lease_seconds": self.settings.task_lease_seconds,
            }

    @_traced
    def read_task_lines(
        self, task_id: str, start_line: int, end_line: int, claim_token: str
    ) -> dict[str, Any]:
        """Return an exact bounded range only to the current, unexpired claim."""
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, input_artifact, state,
                          claim_token, lease_expires_at, scope_ranges
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
            if row is None or not self._valid_claim(*row[3:6], claim_token):
                return self._stale_claim(task_id)
            revision_id, stage, input_artifact = row[:3]
            kind = self._stage_kind(stage)
            paper_text = self.store.read_text(
                revision_id,
                input_artifact or _STAGE_ARTIFACTS[kind][0],
            )
            units = addressed_units(paper_text)
            scope_value = row[6]
            scope = (
                json.loads(scope_value)
                if isinstance(scope_value, str)
                else scope_value
            ) or [{"start": 1, "end": len(units)}]
            inside_scope = any(
                item["start"] <= start_line <= end_line <= item["end"]
                for item in scope
            )
            if (
                start_line < 1
                or end_line < start_line
                or end_line > len(units)
                or end_line - start_line + 1 > _MAX_TASK_LINE_READ
                or not inside_scope
            ):
                return {
                    "error": "invalid_line_range",
                    "line_count": len(units),
                    "max_lines": _MAX_TASK_LINE_READ,
                    "allowed_ranges": scope,
                }
            lines = paper_text.removesuffix("\n").split("\n")
            return {
                "task_id": task_id,
                "start_line": start_line,
                "end_line": end_line,
                "paper_text": "\n".join(lines[start_line - 1 : end_line])
                + "\n",
            }

    def _record_submission(
        self,
        database: Any,
        task_id: str,
        attempt: int,
        content: str,
        outcome: str,
        diagnostics: list[dict[str, Any]],
    ) -> None:
        database.execute(
            "INSERT INTO task_submissions(submission_id, task_id, attempt, content, outcome, diagnostics, created_at) VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), current_timestamp)",
            [
                self._identifier("sub"),
                task_id,
                attempt,
                content,
                outcome,
                json.dumps(diagnostics),
            ],
        )

    @staticmethod
    def _error_key(diagnostics: list[dict[str, Any]]) -> str:
        families = {
            "source_anchor_missing": "source_anchoring",
            "source_anchor_ambiguous": "source_anchoring",
            "source_text_rewritten": "source_anchoring",
            "malformed_pc_marker": "malformed_markup",
            "mismatched_pc_marker": "malformed_markup",
            "unclosed_pc_marker": "malformed_markup",
            "field_outside_bibliography": "metadata_field",
            "invalid_citation_reference": "invalid_reference",
        }
        key = [
            {
                "family": families.get(
                    item.get("code", ""),
                    item.get("code", "unknown"),
                ),
                "units": item.get("units", []),
            }
            for item in diagnostics
        ]
        return json.dumps(key, sort_keys=True)

    def _validate_task(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        content: str,
        *,
        permissive: bool,
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        if kind == "structure":
            return accept_structure(
                self.store.read_text(revision_id, "normalized.txt"),
                content,
                revision_id,
                derive_bibliography=permissive,
            )
        if kind == "bibliography" and phase == "index":
            structure = json.loads(
                self.store.read_text(revision_id, "structure.records.json")
            )
            return accept_bibliography_index(
                self.store.read_text(
                    revision_id,
                    "normalized.structure.txt",
                ),
                structure,
                content,
                revision_id,
                require_coverage=not permissive,
            )
        if kind == "bibliography" and phase == "enrich":
            indexed = json.loads(
                self.store.read_text(
                    revision_id,
                    "bibliography.indexed.records.json",
                )
            )
            return accept_bibliography_enrichment(
                self.store.read_text(
                    revision_id,
                    "normalized.bibliography.indexed.txt",
                ),
                indexed,
                content,
                revision_id,
            )
        if kind == "citations":
            structure = json.loads(
                self.store.read_text(revision_id, "structure.records.json")
            )
            bibliography = json.loads(
                self.store.read_text(
                    revision_id,
                    "bibliography.records.json",
                )
            )
            return accept_citations(
                self.store.read_text(
                    revision_id,
                    "normalized.bibliography.txt",
                ),
                structure,
                bibliography,
                content,
                revision_id,
            )
        raise ValidationError(f"unsupported task stage: {kind}/{phase}")

    def _validate_structured_task(
        self,
        revision_id: str,
        stage: str,
        content: str,
        ranges: list[dict[str, int]],
    ) -> tuple[dict[str, Any], dict[str, int]]:
        assignment = self._structured_assignment(revision_id, stage, ranges)
        kind = self._stage_kind(stage)
        addressed = self.store.read_text(revision_id, "normalized.citations.txt")
        if kind == "citation_contexts":
            return accept_citation_contexts(
                addressed,
                assignment["occurrences"],
                ranges,
                content,
                revision_id,
            )
        if kind == "summaries":
            return accept_summaries(
                addressed,
                assignment["kind"],
                assignment["sections"],
                ranges,
                content,
                revision_id,
            )
        raise ValidationError(f"unsupported structured task stage: {stage}")

    def _validate_fragments(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        accepted_content: str,
        submitted: str,
        allowed_ranges: list[dict[str, int]],
    ) -> tuple[
        str,
        tuple[str, dict[str, Any], dict[str, int]] | None,
        list[dict[str, Any]],
    ]:
        if kind == "structure":
            try:
                result = self._validate_task(
                    revision_id,
                    kind,
                    phase,
                    submitted,
                    permissive=False,
                )
                return submitted, result, []
            except ProposalValidationError as exc:
                return (
                    accepted_content,
                    None,
                    [item.as_dict() for item in exc.diagnostics],
                )

        try:
            fragments = split_fragments(submitted)
        except ProposalValidationError as exc:
            return (
                accepted_content,
                None,
                [item.as_dict() for item in exc.diagnostics],
            )

        scoped_fragments: list[str] = []
        scope_diagnostics: list[dict[str, Any]] = []
        for fragment in fragments:
            first, last = fragment_range(fragment)
            if any(
                first >= item["start"] and last <= item["end"]
                for item in allowed_ranges
            ):
                scoped_fragments.append(fragment)
            else:
                scope_diagnostics.append(
                    {
                        "code": "fragment_outside_task_scope",
                        "message": (
                            "The fragment range is outside this task's allowed "
                            "source ranges."
                        ),
                        "units": [f"L{first}", f"L{last}"],
                    }
                )
        fragments = scoped_fragments

        working = accepted_content
        diagnostics: list[dict[str, Any]] = scope_diagnostics
        for fragment in fragments:
            candidate = "\n".join(
                part for part in (working, fragment) if part
            )
            try:
                self._validate_task(
                    revision_id,
                    kind,
                    phase,
                    candidate,
                    permissive=True,
                )
            except ProposalValidationError as exc:
                diagnostics.extend(
                    item.as_dict() for item in exc.diagnostics
                )
            else:
                working = candidate
        if diagnostics:
            return working, None, diagnostics
        try:
            result = self._validate_task(
                revision_id,
                kind,
                phase,
                working,
                permissive=False,
            )
            return working, result, []
        except ProposalValidationError as exc:
            return (
                working,
                None,
                [item.as_dict() for item in exc.diagnostics],
            )

    def _run_id_for_task(self, database: Any, task_id: str) -> str:
        row = database.execute(
            "SELECT run_id FROM run_tasks WHERE task_id = ?",
            [task_id],
        ).fetchone()
        if row is None:
            raise ValidationError("task is not attached to an ingest run")
        return row[0]

    def _aggregate_citations(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        rows = database.execute(
            """SELECT task_id, accepted_content, state, warning_count
               FROM tasks
               WHERE revision_id = ? AND stage LIKE 'citations:%'
               ORDER BY scope_start, stage""",
            [revision_id],
        ).fetchall()
        successful = {"accepted", "accepted_with_warnings"}
        if any(row[2] not in successful for row in rows):
            return False, None
        content = "\n".join(row[1] for row in rows if row[1])
        marked, records, metrics = self._validate_task(
            revision_id,
            "citations",
            "main",
            content,
            permissive=True,
        )
        self.store.write_once_text(
            revision_id,
            "normalized.citations.txt",
            marked,
        )
        self.store.write_once_text(
            revision_id,
            "citations.json",
            json.dumps(records, indent=2, sort_keys=True) + "\n",
        )
        run_row = database.execute(
            """SELECT rt.run_id
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               WHERE t.revision_id = ? LIMIT 1""",
            [revision_id],
        ).fetchone()
        if run_row is None:
            raise ValidationError("revision is not attached to an ingest run")
        if rows:
            dependency_task_id = rows[-1][0]
        else:
            dependency = database.execute(
                "SELECT task_id FROM tasks WHERE revision_id = ? AND stage = 'bibliography'",
                [revision_id],
            ).fetchone()
            if dependency is None:
                raise ValidationError("citation aggregation has no upstream task")
            dependency_task_id = dependency[0]
        existing = database.execute(
            """SELECT 1 FROM tasks
               WHERE revision_id = ?
                 AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
               LIMIT 1""",
            [revision_id],
        ).fetchone()
        if existing is None:
            self._create_enrichment_tasks(
                database,
                run_row[0],
                revision_id,
                dependency_task_id,
                records,
            )
        database.execute(
            "UPDATE revisions SET status = 'enriching' WHERE revision_id = ?",
            [revision_id],
        )
        return True, metrics

    def _aggregate_enrichment(
        self,
        database: Any,
        revision_id: str,
    ) -> tuple[bool, dict[str, int] | None]:
        rows = database.execute(
            """SELECT task_id, stage, state, accepted_content, scope_ranges
               FROM tasks
               WHERE revision_id = ?
                 AND (stage LIKE 'citation_contexts:%' OR stage LIKE 'summaries:%')
               ORDER BY stage, scope_start, task_id""",
            [revision_id],
        ).fetchall()
        successful = {"accepted", "accepted_with_warnings"}
        if not rows or any(row[2] not in successful for row in rows):
            return False, None

        citation_records = json.loads(
            self.store.read_text(revision_id, "citations.json")
        )
        contexts: list[dict[str, Any]] = []
        paper: dict[str, Any] | None = None
        sections: list[dict[str, Any]] = []
        for task_id, stage, _, content, scope_value in rows:
            records, _ = self._validate_structured_task(
                revision_id,
                stage,
                content,
                self._decode_ranges(scope_value),
            )
            provenance = {"task_id": task_id}
            if self._stage_kind(stage) == "citation_contexts":
                contexts.extend(
                    {**record, "provenance": provenance}
                    for record in records["contexts"]
                )
            elif records["paper"] is not None:
                if paper is not None:
                    raise ValidationError("multiple paper summary tasks accepted")
                paper = {**records["paper"], "provenance": provenance}
            else:
                sections.extend(
                    {**record, "provenance": provenance}
                    for record in records["sections"]
                )

        occurrence_order = {
            item["occurrence_id"]: ordinal
            for ordinal, item in enumerate(citation_records["occurrences"])
        }
        context_ids = [item["occurrence_id"] for item in contexts]
        if len(context_ids) != len(set(context_ids)) or set(context_ids) != set(
            occurrence_order
        ):
            raise ValidationError("aggregated citation context coverage mismatch")
        contexts.sort(key=lambda item: occurrence_order[item["occurrence_id"]])
        if paper is None:
            raise ValidationError("paper summary is missing")

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        section_order = {
            section["section_id"]: ordinal
            for ordinal, section in enumerate(structure["sections"])
            if section.get("role") not in {"references", "bibliography"}
            and section.get("source_units")
        }
        section_ids = [item["section_id"] for item in sections]
        if len(section_ids) != len(set(section_ids)) or set(section_ids) != set(
            section_order
        ):
            raise ValidationError("aggregated section summary coverage mismatch")
        sections.sort(key=lambda item: section_order[item["section_id"]])

        uncertain_contexts = sum(
            item["summary"] is None or item["uncertainty"] is not None
            for item in contexts
        )
        context_output = {
            "document": {
                "revision_id": revision_id,
                "stage": "citation_contexts",
                "status": (
                    "complete_with_uncertainty"
                    if uncertain_contexts
                    else "complete"
                ),
            },
            "contexts": contexts,
        }
        summary_output = {
            "document": {
                "revision_id": revision_id,
                "stage": "summaries",
                "status": "complete",
            },
            "paper": paper,
            "sections": sections,
        }

        stage_warnings: dict[str, int] = {}
        for task_stage, count in database.execute(
            "SELECT stage, warning_count FROM tasks WHERE revision_id = ?",
            [revision_id],
        ).fetchall():
            kind = self._stage_kind(task_stage)
            stage_warnings[kind] = stage_warnings.get(kind, 0) + count
        warning_count = sum(stage_warnings.values())
        status = (
            "ready_to_finalize_with_warnings"
            if warning_count
            else "ready_to_finalize"
        )
        metrics = {
            "bibliography_entries": len(citation_records["references"]),
            "citation_occurrences": len(citation_records["occurrences"]),
            "resolved": sum(
                item["status"] == "resolved"
                for item in citation_records["occurrences"]
            ),
            "unresolved": sum(
                item["status"].startswith("unresolved")
                for item in citation_records["occurrences"]
            ),
            "citation_contexts": len(contexts),
            "section_summaries": len(sections),
        }
        manifest = {
            "revision_id": revision_id,
            "status": status,
            "artifacts": ["citation_contexts", "summaries"],
            "stages": {
                kind: (
                    "accepted_with_warnings"
                    if stage_warnings.get(kind, 0)
                    else "accepted"
                )
                for kind in (
                    "structure",
                    "bibliography",
                    "citations",
                    "citation_contexts",
                    "summaries",
                )
            },
            "reference_count": metrics["bibliography_entries"],
            "citation_occurrence_count": metrics["citation_occurrences"],
            "resolved_occurrence_count": metrics["resolved"],
            "unresolved_occurrence_count": metrics["unresolved"],
            "citation_context_count": metrics["citation_contexts"],
            "section_summary_count": metrics["section_summaries"],
            "warning_count": warning_count,
        }
        self.store.write_once_text(
            revision_id,
            "citation_contexts.json",
            json.dumps(context_output, indent=2, sort_keys=True) + "\n",
        )
        self.store.write_once_text(
            revision_id,
            "summaries.json",
            json.dumps(summary_output, indent=2, sort_keys=True) + "\n",
        )
        self.store.write_once_text(
            revision_id,
            "manifest.json",
            json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        )
        database.execute(
            "UPDATE revisions SET status = ? WHERE revision_id = ?",
            [status, revision_id],
        )
        return True, metrics

    @_traced
    def submit_task(
        self,
        task_id: str,
        content: str,
        claim_token: str,
    ) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, attempts, max_attempts, state,
                          claim_token, lease_expires_at, input_artifact, phase,
                          accepted_content, last_error_key, same_error_count,
                          warning_count, scope_ranges
                   FROM tasks WHERE task_id = ?""",
                [task_id],
            ).fetchone()
            if row is None or not self._valid_claim(*row[4:7], claim_token):
                return self._stale_claim(task_id)
            (
                revision_id,
                stage,
                attempts,
                maximum,
                _,
                _,
                _,
                input_artifact,
                phase,
                accepted_content,
                last_error_key,
                same_error_count,
                warning_count,
                scope_ranges,
            ) = row
            kind = self._stage_kind(stage)
            attempt = attempts + 1
            decoded_ranges = self._decode_ranges(scope_ranges)
            structured = kind in {"citation_contexts", "summaries"}
            if structured:
                working = content
                try:
                    structured_records, structured_metrics = (
                        self._validate_structured_task(
                            revision_id,
                            stage,
                            content,
                            decoded_ranges,
                        )
                    )
                    validated = (content, structured_records, structured_metrics)
                    diagnostics = []
                except ProposalValidationError as exc:
                    validated = None
                    diagnostics = [
                        item.as_dict() for item in exc.diagnostics
                    ]
            else:
                working, validated, diagnostics = self._validate_fragments(
                    revision_id,
                    kind,
                    phase,
                    accepted_content or "",
                    content,
                    decoded_ranges,
                )

            fallback = False
            if diagnostics:
                error_key = self._error_key(diagnostics)
                repeats = (
                    same_error_count + 1
                    if error_key == last_error_key
                    else 1
                )
                fallback = (
                    not structured
                    and (repeats >= _SAME_ERROR_FALLBACK or attempt >= maximum)
                )
                if fallback:
                    try:
                        validated = self._validate_task(
                            revision_id,
                            kind,
                            phase,
                            content if kind == "structure" else working,
                            permissive=True,
                        )
                    except ProposalValidationError:
                        validated = None
                    if validated is not None and kind == "structure":
                        working = content
                if validated is None:
                    state = (
                        "aborted"
                        if attempt >= maximum
                        else "retry_required"
                    )
                    source_lines = addressed_units(
                        self.store.read_text(revision_id, input_artifact)
                    )
                    worker_diagnostics = _worker_diagnostics(
                        diagnostics,
                        source_lines,
                        can_retry=state == "retry_required",
                    )
                    database.execute(
                        """UPDATE tasks
                           SET attempts = ?, state = ?, accepted_content = ?,
                               last_error_key = ?, same_error_count = ?,
                               claim_token = NULL, claimed_at = NULL,
                               lease_expires_at = NULL
                           WHERE task_id = ?""",
                        [
                            attempt,
                            state,
                            working,
                            error_key,
                            repeats,
                            task_id,
                        ],
                    )
                    self._record_submission(
                        database,
                        task_id,
                        attempt,
                        content,
                        state,
                        diagnostics,
                    )
                    return {
                        "outcome": state,
                        "attempt": attempt,
                        "remaining_attempts": maximum - attempt,
                        "accepted_fragment_count": (
                            0 if structured else len(split_fragments(working))
                        ),
                        "diagnostics": worker_diagnostics,
                        "next": {
                            "action": (
                                "acquire_retry"
                                if state == "retry_required"
                                else "report_aborted"
                            ),
                            "next_call": (
                                {
                                    "tool": "get_task",
                                    "arguments": {"task_id": task_id},
                                }
                                if state == "retry_required"
                                else None
                            ),
                            "claim_token_invalidated": True,
                        },
                    }
                warning_count += max(1, len(diagnostics))

            assert validated is not None
            marked, records, metrics = validated
            accepted_state = (
                "accepted_with_warnings"
                if warning_count
                else "accepted"
            )
            run_id = self._run_id_for_task(database, task_id)

            if kind == "structure":
                self.store.write_once_text(
                    revision_id,
                    "normalized.structure.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "structure.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                self._create_bibliography_task(
                    database,
                    run_id,
                    revision_id,
                    task_id,
                )
                outcome = accepted_state
                artifact = "normalized.structure.txt"
                next_action = "report_accepted"
            elif kind == "bibliography" and phase == "index":
                self.store.write_once_text(
                    revision_id,
                    "normalized.bibliography.indexed.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "bibliography.indexed.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = 0, state = 'pending', phase = 'enrich',
                           input_artifact = 'normalized.bibliography.indexed.txt',
                           accepted_content = '', last_error_key = NULL,
                           same_error_count = 0, warning_count = ?,
                           prompt_sha256 = ?, claim_token = NULL,
                           claimed_at = NULL, lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        warning_count,
                        sha256(
                            self._prompt("bibliography", "enrich").encode()
                        ),
                        task_id,
                    ],
                )
                outcome = "continue"
                artifact = "normalized.bibliography.indexed.txt"
                next_action = "acquire_next_phase"
            elif kind == "bibliography":
                self.store.write_once_text(
                    revision_id,
                    "normalized.bibliography.txt",
                    marked,
                )
                self.store.write_once_text(
                    revision_id,
                    "bibliography.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                citation_tasks = self._create_citation_tasks(
                    database,
                    run_id,
                    revision_id,
                    task_id,
                )
                if not citation_tasks:
                    self._aggregate_citations(database, revision_id)
                outcome = accepted_state
                artifact = "normalized.bibliography.txt"
                next_action = "report_accepted"
            elif kind == "citations":
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_citations(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = (
                    "normalized.citations.txt" if aggregated else None
                )
                next_action = "report_accepted"
            else:
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [
                        attempt,
                        accepted_state,
                        working,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_enrichment(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = (
                    "citation_contexts.json"
                    if aggregated and kind == "citation_contexts"
                    else "summaries.json"
                    if aggregated
                    else None
                )
                next_action = "report_accepted"

            self._record_submission(
                database,
                task_id,
                attempt,
                content,
                outcome,
                diagnostics,
            )
            return {
                "outcome": outcome,
                "phase": phase,
                "artifact": artifact,
                "metrics": metrics,
                "accepted_fragment_count": (
                    0 if structured else len(split_fragments(working))
                ),
                "warnings": _worker_diagnostics(
                    diagnostics,
                    addressed_units(
                        self.store.read_text(revision_id, input_artifact)
                    ),
                    can_retry=False,
                )
                if fallback
                else [],
                "next": {
                    "action": next_action,
                    "next_call": (
                        {
                            "tool": "get_task",
                            "arguments": {"task_id": task_id},
                        }
                        if outcome == "continue"
                        else None
                    ),
                    "claim_token_invalidated": True,
                },
            }

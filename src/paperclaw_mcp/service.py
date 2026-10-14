from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache, wraps
from importlib.metadata import version
from importlib.resources import files
from inspect import signature
from io import BytesIO
import json
import logging
import os
import secrets
import threading
import time
from typing import Any, Callable

import duckdb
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
from . import matching
from .corpus import CorpusStore, schema_version
from .database import locked_connection
from .debug import append_trace
from .diagnostics import CONFIRMABLE_CODES, ProposalValidationError
from .markup import strip_markers
from .patch import (
    addressed_units,
    addressed_view,
    fragment_range,
    split_fragments,
)
from .front_matter import accept_front_matter, front_matter_scope
from .structure import accept_structure, own_identifiers_for
from .summaries import accept_summaries
from .synthetic import (
    SYNTHETIC_FIXTURE_SHA256,
    SYNTHETIC_ROOT_MARKER,
    load_synthetic_root_marker,
    synthetic_inbox_violation,
)


_LOG = logging.getLogger(__name__)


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
    "matching": ("normalized.bibliography.txt", "matches.json"),
    "front_matter": ("normalized.txt", "normalized.front_matter.txt"),
}
_STRUCTURED_KINDS = {"citation_contexts", "summaries"}
_STANDARD_TIER_KINDS = {"citation_contexts", "summaries", "matching"}
_READY_STATUSES = ("ready_to_finalize", "ready_to_finalize_with_warnings")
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
_MAX_WAIT_SECONDS = 90
# A converting row whose owner cannot be shown dead is reclaimed after this long.
_IMPORT_CLAIM_TIMEOUT_SECONDS = 30 * 60
_CONVERTER_RETRY_LIMIT = 30
_LEASE_ATTENTION_SECONDS = 120
_MATCHING_RETRY_SECONDS = 60
_READY_PREDICATE = (
    "t.state IN ('pending', 'retry_required') AND t.attempts < t.max_attempts "
    "AND (t.dependency_task_id IS NULL "
    "OR parent.state IN ('accepted', 'accepted_with_warnings'))"
)
_DECLINE_CODES = ("not_a_paper", "cannot_complete")
# Issue code of a front_matter task closed without author records (see _settle_front_matter).
_FRONT_MATTER_NOT_COMPLETED = "front_matter_not_completed"
# A reported worker has ended; these outcomes free a claim it still holds.
# task_unavailable/capability_unavailable never held (or must not free) a claim.
_RELEASING_OUTCOMES = {"completed", "failed", "interrupted", "lost"}
_WORKER_OUTCOMES = {
    "completed",
    "failed",
    "interrupted",
    "lost",
    "capability_unavailable",
    "task_unavailable",
}
_REQUIRED_TOOLS = [
    "get_task",
    "read_task_lines",
    "submit_task",
    "renew_task_lease",
]
_ISOLATION_WAIVER_SENTENCE = (
    "This run is authorized to proceed despite broader host tool visibility; "
    "use only get_task, read_task_lines, submit_task and renew_task_lease, "
    "and only this task."
)
@lru_cache(maxsize=1)
def _coordinator_text() -> str:
    return (
        files("paperclaw_mcp")
        .joinpath("prompts", "coordinator.md")
        .read_text(encoding="utf-8")
    )


@lru_cache(maxsize=1)
def _coordinator_sections() -> dict[str, str]:
    """Split coordinator.md on `## ` headings; bodies keep their line breaks."""
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    fence = False
    for line in _coordinator_text().splitlines():
        if line.startswith("```"):
            fence = not fence
        if not fence and line.startswith("## "):
            current = sections.setdefault(line[3:].strip(), [])
        elif current is not None:
            current.append(line)
    return {name: "\n".join(body).strip() for name, body in sections.items()}


def _coordinator_section(name: str) -> str:
    """One section as a single-line instruction string."""
    return " ".join(_coordinator_sections()[name].split())


def _cookbook(waiver: bool) -> dict[str, str]:
    return {
        "runnable": _coordinator_section(
            "delegate_ready_tasks_waiver" if waiver else "delegate_ready_tasks"
        ),
        "waiting": _coordinator_section("wait_for_workers"),
        "blocked": _coordinator_section("blocked"),
        "completed": _coordinator_section("report_completed"),
        "retry_required": _coordinator_section("retry_required"),
        "stale_claim": _coordinator_section("stale_claim"),
        "host_debug": _coordinator_section("host_debug"),
    }


_VISIBLE_TEXT_CODES = frozenset({"source_evidence_mismatch"})
_MULTI_RANGE_READ_RULE = (
    "This task has several allowed ranges: every read_task_lines call must fit "
    "entirely inside ONE range in source.allowed_ranges (and span at most 200 "
    "lines), so read the ranges one at a time; a read that spans two ranges or "
    "the gap between them is rejected with invalid_line_range."
)
_DIAGNOSTIC_FIXES = {
    "artifact_already_exists": "Do not replace an existing canonical artifact.",
    "bibliography_entry_outside_region": "Mark entries only inside <pc-bibliography>.",
    "bibliography_entry_outside_scope": "Keep each entry inside one marked bibliography range.",
    "ambiguous_same_line_bibliography_entries": "Use one source unit per title or unknown-style bibliography entry.",
    "incomplete_bibliography_entry": "Wrap one complete bibliography entry in its declared style.",
    "citation_inside_bibliography": "Remove citation markers from the bibliography region.",
    "conflicting_citation_references": "Use either ref or refs, not both.",
    "empty_bibliography_region": "Include the reference list's entries inside the marked region, or remove the empty region.",
    "missing_paper_summary": "Return a source-grounded paper summary.",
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
    "marker_not_allowed_in_bibliography_enrichment": "Add only optional bibliography metadata fields inside the existing <pc-bib> entry. Never repeat markers already present in the source.",
    "marker_not_allowed_in_bibliography_index": "Only <pc-bib> markers may be added. Never repeat markers already present in the source (for example </pc-bibliography> or <pc-heading>); end each entry with </pc-bib> right after its last printed character.",
    "marker_not_allowed_in_citations": "Only <pc-cite> markers may be added. Never repeat markers already present in the source; end each citation with </pc-cite> right after its last printed character.",
    "marker_not_allowed_in_structure": "Add only structure and bibliography-boundary markers. Never repeat markers already present in the source.",
    "mismatched_pc_marker": "Correct the opening and closing pc-* marker pair.",
    "missing_bibliography_boundary": "Mark every printed reference list with <pc-bibliography>, whatever its heading says (References, Further reading, Literature, Notes, ...), from its heading through its final entry. Mark each separate list as its own region.",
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
    "invalid_context_record": "Give each record exactly occurrence_id, purpose, stance, claim, confidence and optionally uncertainty.",
    "invalid_context_purpose": "Set purpose to one allowed value from the task prompt.",
    "invalid_context_stance": "Set stance to supporting, neutral or contrasting.",
    "invalid_context_confidence": "Set confidence to high, medium or low.",
    "invalid_context_claim": "Give a non-empty one-sentence claim.",
    "context_claim_too_long": "Shorten claim to one sentence of at most 300 characters.",
    "invalid_context_uncertainty": "Use a non-empty string or null for uncertainty.",
    "invalid_json_response": "Return one complete JSON object matching the task response schema.",
    "source_evidence_mismatch": "Copy visible source text exactly: remove all pc-* tags (keep their inner text) and any [L#] prefix. Each submitted text or quote must be one exact substring of the expected_text of its source_units; fix every listed line and block.",
    "source_evidence_outside_task_scope": "Use only source units in the task's allowed ranges.",
    "summary_section_coverage_mismatch": "Return one record for every assigned section_id and no extra records.",
    "malformed_match_decision": "Use exactly '@@<handle>@@ [match] @@<target id>@@ [exact|probable]' or '@@<handle>@@ [no]', one per line.",
    "invalid_match_confidence": "The optional fourth field is [exact] or [probable], only on [match] lines.",
    "unknown_reference": "Answer only the handles assigned to this task.",
    "duplicate_match_decision": "Submit exactly one decision line per assigned handle.",
    "unknown_candidate": "Choose a target ID from the candidates offered for that handle, or answer [no].",
    "marker_not_allowed_in_front_matter": "Add only author, affiliation, orcid and email markers. Never repeat markers already present in the source.",
    "invalid_front_matter_nesting": "Do not nest front-matter markers; only orcid and email may sit inside an author.",
    "empty_front_matter_marker": "Wrap printed source text inside the marker.",
    "affiliation_key_required": "Give every <pc-affil> its printed key attribute when there are several affiliations.",
    "duplicate_affiliation_key": "Each affiliation key may be used by one <pc-affil> only.",
    "invalid_affiliation_key": "Use the printed label only (digits, letters, *, a dagger ...), outside the marker text.",
    "unknown_affiliation_key": "Mark a <pc-affil key=...> for every key an author refers to, or fix the key.",
    "orphan_front_matter_marker": "Put <pc-orcid> and <pc-email> inside, or directly after, their author.",
    "invalid_orcid": "Mark the printed ORCID iD (0000-0000-0000-0000).",
    "missing_front_matter_authors": "Mark every printed author name with <pc-author>.",
    "missing_match_decision": "Submit one decision line for every assigned handle; resubmit the complete set.",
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
    atomic_structure: bool = False,
    structured: bool = False,
    decision_lines: bool = False,
) -> list[dict[str, Any]]:
    items: dict[str | None, dict[str, Any]] = {}
    fixes: dict[str | None, list[str]] = {}
    details: dict[str | None, list[str]] = {}
    for diagnostic in diagnostics:
        code = diagnostic.get("code")
        fix = _DIAGNOSTIC_FIXES.get(code, "Correct the submitted markup.")
        marker = (
            diagnostic.get("received")
            if isinstance(code, str) and code.startswith("marker_not_allowed_")
            else None
        )
        units = diagnostic.get("units") or [None]
        for unit in units:
            item = items.setdefault(unit, {})
            line_text = None
            if unit is not None:
                item["line"] = unit
                if (
                    isinstance(unit, str)
                    and unit.startswith("L")
                    and unit[1:].isdigit()
                ):
                    index = int(unit[1:]) - 1
                    if 0 <= index < len(source_lines):
                        line_text = source_lines[index]
                        if code in _VISIBLE_TEXT_CODES:
                            # Structured responses quote visible text, never tags.
                            item["expected_text"] = strip_markers(line_text)
                        else:
                            item["source_line"] = line_text
            field = diagnostic.get("field")
            if isinstance(field, str):
                blocks = item.setdefault("blocks", [])
                if field not in blocks:
                    blocks.append(field)
            line_details = details.setdefault(unit, [])
            if isinstance(marker, str) and marker:
                markers = item.setdefault("offending_markers", [])
                if marker not in markers:
                    markers.append(marker)
                where = f" at {unit}" if unit is not None else ""
                if line_text is not None and marker in line_text:
                    detail = (
                        f"`{marker}`{where} is already in the source; "
                        "do not repeat it."
                    )
                else:
                    detail = f"`{marker}`{where} is not allowed in this stage."
                if detail not in line_details:
                    line_details.append(detail)
            line_fixes = fixes.setdefault(unit, [])
            if fix not in line_fixes:
                line_fixes.append(fix)
            if can_retry and code in CONFIRMABLE_CODES:
                hint = (
                    "If your submission is correct for this paper, reacquire "
                    "the task and resubmit it unchanged with confirm=true."
                )
                if hint not in line_fixes:
                    line_fixes.append(hint)

    result = []
    for unit, item in items.items():
        if can_retry and atomic_structure:
            suffix = (
                "Submit the complete corrected structure markup on every retry; "
                "no structure fragments are retained. Preserve exact contiguous "
                "source text and include complete title and bibliography markers."
            )
        elif can_retry and decision_lines:
            suffix = (
                "Submit the complete set of decision lines again, one per "
                "assigned handle; a rejected attempt accepts nothing new."
            )
        elif can_retry and structured:
            suffix = (
                "Submit one complete corrected JSON object; the whole response "
                "is revalidated, so fix every listed line."
            )
        elif can_retry:
            suffix = "Correct only unresolved fragments; accepted fragments are retained."
        else:
            suffix = "The server preserved the safest valid result; do not retry."
        item["instruction"] = " ".join([*details[unit], *fixes[unit], suffix])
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
    def __init__(
        self, settings: Settings, background_imports: bool = False
    ) -> None:
        self.settings = settings
        settings.prepare()
        self.store = ArtifactStore(settings.artifacts)
        self._docling_converter: DocumentConverter | None = None
        # background_imports=False drains the import queue inside ingest() and
        # ingest_resume(); True converts one file at a time on a daemon thread.
        self._background_imports = background_imports
        self._thread_lock = threading.Lock()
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
                    queued = database.execute(
                        "SELECT count(*) FROM run_imports WHERE state = 'queued'"
                    ).fetchone()[0]
                if queued:
                    self._ensure_converter()
            except Exception:
                logging.getLogger(__name__).exception("import queue recovery failed")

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
    def _normalize(raw: str, *, unescape_entities: bool = False) -> str:
        """Return the clean text workers see; callers keep ``raw.txt`` untouched.

        Docling (PDF) export escapes markup, so ``&amp;`` arrives literally and
        ``unescape_entities`` decodes it (well-formed ``&name;`` and ``&#...;``
        only). Other sources keep entity text as written. Non-breaking spaces
        (U+00A0, U+202F, U+2007) become plain spaces for every source, because
        models cannot type them.
        """
        import html
        import re

        # addressed_view numbers lines by "\n" alone, so a line break decoded
        # from an entity (e.g. "&#10;") must become a space, not a new line.
        line_breaks = "\n\r\x0b\x0c\x1c\x1d\x1e\x85  "

        def decode(match: re.Match[str]) -> str:
            return "".join(
                " " if character in line_breaks else character
                for character in html.unescape(match.group(0))
            )

        normalized = raw
        if unescape_entities:
            normalized = re.sub(
                r"&(?:#[xX][0-9A-Fa-f]+|#[0-9]+|[A-Za-z][A-Za-z0-9]*);",
                decode,
                normalized,
            )
        normalized = normalized.translate({0xA0: " ", 0x202F: " ", 0x2007: " "})
        normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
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
    def _extract_text(content: bytes) -> ExtractedPdf:
        try:
            # "utf-8-sig" is strict UTF-8 that also drops one leading byte-order
            # mark. Editors such as Windows Notepad prepend a BOM; leaving it in
            # would put U+FEFF at the start of line 1 in raw.txt and every
            # downstream addressed view (and a BOM-only file would not look empty).
            text = content.decode("utf-8-sig", errors="strict")
        except UnicodeDecodeError as exc:
            raise ValidationError("source text is not valid UTF-8") from exc
        # Text files commonly use CRLF or legacy CR line endings. Keep the
        # original bytes as the source artifact, while giving downstream stages
        # one predictable newline convention.
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        if not text.strip():
            raise ValidationError("text source is empty")
        return ExtractedPdf(
            text=text,
            page_count=0,
            extractor="UTF-8 text",
            extractor_version="1",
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
        if not ranges:
            self._skip_bibliography(
                database, run_id, revision_id, structure_task_id, task_id
            )
            return task_id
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

    def _create_front_matter_task(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        structure_text: str,
        structure_records: dict[str, Any],
    ) -> str | None:
        """Plan the parallel authors/affiliations task over the front matter of
        ``normalized.txt``: the paper start plus any footnote affiliation ranges
        (no task when the structure leaves no front region)."""
        spans = front_matter_scope(structure_text, structure_records)
        if not spans:
            return None
        task_id = self._task_id(database)
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_start, scope_end, scope_ranges,
                   input_artifact, output_artifact, prompt_sha256
               ) VALUES (
                   ?, ?, 'front_matter', 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                   'normalized.txt', 'normalized.front_matter.txt', ?
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                min(start for start, _ in spans),
                max(end for _, end in spans),
                json.dumps([{"start": start, "end": end} for start, end in spans]),
                sha256(self._prompt("front_matter").encode()),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        return task_id

    def _skip_bibliography(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        structure_task_id: str,
        task_id: str,
    ) -> None:
        """Complete the bibliography stage for a paper without a reference list."""
        issues = [
            {
                "stage": "bibliography",
                "phase": "index",
                "code": "no_bibliography",
                "units": [],
                "resolution": "stage_skipped",
            }
        ]
        database.execute(
            """INSERT INTO tasks(
                   task_id, revision_id, stage, state, dependency_task_id,
                   max_attempts, phase, scope_ranges, input_artifact,
                   output_artifact, prompt_sha256, warning_count, issues,
                   accepted_at
               ) VALUES (
                   ?, ?, 'bibliography', 'accepted_with_warnings', ?, ?,
                   'enrich', CAST('[]' AS JSON), 'normalized.structure.txt',
                   'normalized.bibliography.txt', ?, 1, CAST(? AS JSON),
                   current_timestamp
               )""",
            [
                task_id,
                revision_id,
                structure_task_id,
                _MAX_ATTEMPTS,
                sha256(self._prompt("bibliography", "index").encode()),
                json.dumps(issues),
            ],
        )
        database.execute(
            "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
            [run_id, task_id],
        )
        self.store.write_once_text(
            revision_id,
            "normalized.bibliography.txt",
            self.store.read_text(revision_id, "normalized.structure.txt"),
        )
        records = {
            "document": {
                "revision_id": revision_id,
                "stage": "bibliography",
                "status": "skipped_no_bibliography",
            },
            "bibliography_type": {
                "declared": "unknown",
                "observed": "unknown",
                "resolved": "unknown",
                "regions": {},
            },
            "references": [],
            "warnings": [],
        }
        self.store.write_once_text(
            revision_id,
            "bibliography.records.json",
            json.dumps(records, indent=2, sort_keys=True) + "\n",
        )
        citation_tasks = self._create_citation_tasks(
            database, run_id, revision_id, task_id
        )
        self._plan_matching(database, run_id, revision_id, task_id)
        if not citation_tasks:
            self._aggregate_citations(database, revision_id)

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
            first = int(
                (region.get("start_unit") or region["heading_unit"])[1:]
            )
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
            occurrences = [
                occurrence
                for occurrence in citations["occurrences"]
                if self._record_in_ranges(occurrence, ranges)
            ]
            wanted = {
                reference_id
                for occurrence in occurrences
                for reference_id in occurrence.get("reference_ids", [])
            }
            return {
                "kind": "citation_contexts",
                "occurrences": occurrences,
                "references": [
                    {
                        "reference_id": reference["reference_id"],
                        "handle": reference["handle"],
                        "printed_text": reference.get("printed_text"),
                    }
                    for reference in citations.get("references", [])
                    if reference["reference_id"] in wanted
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

    def _waiver_rejection(self) -> str | None:
        """Why an isolation waiver is not allowed for this root, or None if it is."""
        if load_synthetic_root_marker(self.settings.root) is None:
            return (
                "isolation_waiver is only allowed for a prepared synthetic "
                f"live-ingestion root; {SYNTHETIC_ROOT_MARKER} not found or invalid"
            )
        violation = synthetic_inbox_violation(self.settings.root)
        if violation is not None:
            return (
                "isolation_waiver is only allowed while the inbox holds only the "
                f"synthetic fixture: {violation}"
            )
        return None

    def _enqueue_imports(self, run_id: str) -> None:
        """Hash the inbox and queue every unknown file for conversion."""
        with self._database() as database:
            waiver = bool(self._require_run(database, run_id)[6])
        if waiver:
            # Every import path (start and resume) passes here; a waived run may
            # never import anything but the synthetic fixture.
            violation = synthetic_inbox_violation(self.settings.root)
            if violation is not None:
                raise ValidationError(
                    "isolation_waiver run refuses to import: the inbox no longer "
                    f"holds only the synthetic fixture: {violation}"
                )
        entries: list[tuple[str, str, int, int]] = []
        seen: set[str] = set()
        for source in sorted(self.settings.inbox.iterdir()):
            if (
                source.suffix.lower() not in {".pdf", ".md", ".txt"}
                or source.is_symlink()
                or not source.is_file()
            ):
                continue
            before = source.stat()
            content = source.read_bytes()
            after = source.stat()
            if (before.st_size, before.st_mtime_ns) != (
                after.st_size,
                after.st_mtime_ns,
            ):
                raise ValidationError(f"source changed while importing: {source.name}")
            digest = sha256(content)
            if waiver and digest != SYNTHETIC_FIXTURE_SHA256:
                raise ValidationError(
                    "isolation_waiver run refuses to import a file that is not "
                    f"the synthetic fixture: {source.name}"
                )
            if digest in seen:
                continue
            seen.add(digest)
            entries.append((source.name, digest, len(content), after.st_mtime_ns))
        with self._database() as database:
            # A resume retries earlier failures by re-reading the inbox.
            database.execute(
                "DELETE FROM run_imports WHERE run_id = ? AND state = 'failed'",
                [run_id],
            )
            active = {
                row[0]
                for row in database.execute(
                    "SELECT sha256 FROM run_imports WHERE run_id = ? AND state IN ('queued', 'converting')",
                    [run_id],
                ).fetchall()
            }
            for name, digest, size, mtime in entries:
                if digest in active or database.execute(
                    "SELECT 1 FROM sources WHERE sha256 = ?", [digest]
                ).fetchone() is not None:
                    continue
                database.execute(
                    "INSERT INTO run_imports(import_id, run_id, source_name, sha256, byte_count, mtime_ns) VALUES (?, ?, ?, ?, ?, ?)",
                    [self._identifier("imp"), run_id, name, digest, size, mtime],
                )
            self._finish_scan(database, run_id)

    @staticmethod
    def _finish_scan(database: Any, run_id: str) -> None:
        """Mark the scan complete once no file is queued or converting."""
        pending, failed = database.execute(
            """SELECT count(*) FILTER (WHERE state IN ('queued', 'converting')),
                      count(*) FILTER (WHERE state = 'failed')
               FROM run_imports WHERE run_id = ?""",
            [run_id],
        ).fetchone()
        if pending:
            return
        if failed:
            error = database.execute(
                "SELECT error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY updated_at, import_id LIMIT 1",
                [run_id],
            ).fetchone()[0]
            database.execute(
                "UPDATE ingest_runs SET scan_complete = false, last_error = ?, updated_at = current_timestamp WHERE run_id = ?",
                [error.split(":", 1)[0], run_id],
            )
        else:
            database.execute(
                "UPDATE ingest_runs SET scan_complete = true, last_error = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )

    def _claim_import(self, run_id: str | None) -> tuple[Any, ...] | None:
        with self._database() as database:
            row = database.execute(
                """SELECT i.import_id, i.run_id, i.source_name, i.sha256, r.isolation_waiver
                   FROM run_imports i JOIN ingest_runs r ON r.run_id = i.run_id
                   WHERE i.state = 'queued' AND (? IS NULL OR i.run_id = ?)
                   ORDER BY i.created_at, i.source_name, i.import_id LIMIT 1""",
                [run_id, run_id],
            ).fetchone()
            if row is not None:
                database.execute(
                    "UPDATE run_imports SET state = 'converting', claimed_by = ?, claimed_at = ?, updated_at = current_timestamp WHERE import_id = ?",
                    [self._owner, _utcnow(), row[0]],
                )
            return row

    def _process_import(self, row: tuple[Any, ...]) -> Exception | None:
        """Convert one claimed file; the database lock is held only for writes."""
        import_id, run_id, name, digest, waiver = row
        try:
            path = self.settings.inbox / name
            if path.is_symlink() or not path.is_file():
                raise ValidationError(f"source disappeared while importing: {name}")
            before = path.stat()
            content = path.read_bytes()
            after = path.stat()
            if (
                (before.st_size, before.st_mtime_ns)
                != (after.st_size, after.st_mtime_ns)
                or sha256(content) != digest
            ):
                raise ValidationError(f"source changed while importing: {name}")
            if waiver and digest != SYNTHETIC_FIXTURE_SHA256:
                raise ValidationError(
                    "isolation_waiver run refuses to import a file that is not "
                    f"the synthetic fixture: {name}"
                )
            suffix = path.suffix.lower()
            extracted = (
                self._extract_pdf(content)
                if suffix == ".pdf"
                else self._extract_text(content)
            )
            with self._database() as database:
                if (
                    database.execute(
                        "SELECT source_id FROM sources WHERE sha256 = ?", [digest]
                    ).fetchone()
                    is not None
                ):
                    database.execute(
                        "UPDATE run_imports SET state = 'skipped', updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
                        [import_id],
                    )
                    self._finish_scan(database, run_id)
                    return None
                self._write_import(
                    database, import_id, run_id, name, suffix, digest, content, extracted
                )
                self._finish_scan(database, run_id)
            return None
        except Exception as exc:
            try:
                with self._database() as database:
                    database.execute(
                        "UPDATE run_imports SET state = 'failed', error = ?, updated_at = current_timestamp WHERE import_id = ?",
                        [f"{type(exc).__name__}: {exc}", import_id],
                    )
                    self._finish_scan(database, run_id)
            except Exception:
                logging.getLogger(__name__).exception("could not record import failure")
            return exc
        finally:
            self._import_changed.set()

    def _write_import(
        self,
        database: Any,
        import_id: str,
        run_id: str,
        name: str,
        suffix: str,
        digest: str,
        content: bytes,
        extracted: ExtractedPdf,
    ) -> None:
        source_id, ingest_id, revision_id = (
            self._identifier("src"),
            self._identifier("ing"),
            self._identifier("rev"),
        )
        normalized = addressed_view(
            self._normalize(
                extracted.text, unescape_entities=extracted.extractor == "Docling"
            )
        )
        self.store.write_once_bytes(revision_id, f"source{suffix}", content)
        self.store.write_once_text(revision_id, "raw.txt", extracted.text)
        self.store.write_once_text(revision_id, "normalized.txt", normalized)
        database.execute(
            "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
            [source_id, digest, name, len(content)],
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
        database.execute(
            "UPDATE run_imports SET state = 'imported', revision_id = ?, updated_at = current_timestamp WHERE import_id = ?",
            [revision_id, import_id],
        )

    def _drain_imports(self, run_id: str) -> None:
        """Synchronous mode: convert this run's queue; the first failure raises."""
        while (row := self._claim_import(run_id)) is not None:
            error = self._process_import(row)
            if error is not None:
                with self._database() as database:
                    database.execute(
                        "DELETE FROM run_imports WHERE run_id = ? AND state = 'queued'",
                        [run_id],
                    )
                raise error

    def _ensure_converter(self) -> None:
        with self._thread_lock:
            if self._converter_thread is None or not self._converter_thread.is_alive():
                self._converter_thread = threading.Thread(
                    target=self._converter_loop,
                    name="paperclaw-import-converter",
                    daemon=True,
                )
                self._converter_thread.start()

    def _converter_loop(self) -> None:
        failures = 0
        delay = self._converter_backoff
        while True:
            with self._thread_lock:
                try:
                    row = self._claim_import(None)
                    failed = False
                except Exception:
                    logging.getLogger(__name__).exception("import claim failed")
                    row, failed = None, True
                if row is None and (not failed or failures >= _CONVERTER_RETRY_LIMIT):
                    self._converter_thread = None
                    return
            if failed:
                # Rows may still be queued: back off and retry instead of
                # leaving them with no converter.
                failures += 1
                time.sleep(delay)
                delay = min(delay * 2, 5.0)
                continue
            failures, delay = 0, self._converter_backoff
            self._process_import(row)

    def _start_imports(self, run_id: str) -> None:
        if self._background_imports:
            self._ensure_converter()
        else:
            self._drain_imports(run_id)

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _reset_stale_imports(self, database: Any, run_id: str | None) -> int:
        """Requeue converting rows whose owner is gone; never touch a live claim.

        A row is stale when this instance owns it but its converter thread is
        not running, when its owner process is dead, when it has no recorded
        owner (legacy), or when the claim is older than the claim timeout.
        """
        thread = self._converter_thread
        local_alive = (
            self._background_imports and thread is not None and thread.is_alive()
        )
        cutoff = _utcnow() - timedelta(seconds=_IMPORT_CLAIM_TIMEOUT_SECONDS)
        query = "SELECT import_id, claimed_by, claimed_at FROM run_imports WHERE state = 'converting'"
        params: list[Any] = []
        if run_id is not None:
            query += " AND run_id = ?"
            params.append(run_id)
        stale: list[str] = []
        for import_id, owner, claimed_at in database.execute(query, params).fetchall():
            if owner is None or claimed_at is None or claimed_at < cutoff:
                stale.append(import_id)
            elif owner == self._owner:
                if not local_alive:
                    stale.append(import_id)
            else:
                try:
                    pid = int(owner.split(":", 1)[0])
                except ValueError:
                    stale.append(import_id)
                    continue
                if not self._pid_alive(pid):
                    stale.append(import_id)
        for import_id in stale:
            database.execute(
                "UPDATE run_imports SET state = 'queued', claimed_by = NULL, claimed_at = NULL, updated_at = current_timestamp WHERE import_id = ? AND state = 'converting'",
                [import_id],
            )
        return len(stale)

    def _recover_imports(self, run_id: str) -> None:
        """Rows left converting by a dead owner go back to the queue."""
        with self._database() as database:
            self._reset_stale_imports(database, run_id)

    def _revive_converter(self, run_id: str) -> None:
        """Background mode: restart a dead converter while this run has queued files."""
        if not self._background_imports:
            return
        thread = self._converter_thread
        if thread is not None and thread.is_alive():
            return
        with self._database() as database:
            self._reset_stale_imports(database, run_id)
            queued = database.execute(
                "SELECT count(*) FROM run_imports WHERE run_id = ? AND state = 'queued'",
                [run_id],
            ).fetchone()[0]
        if queued:
            self._ensure_converter()

    def ingest(
        self, debug: bool = True, isolation_waiver: bool = False
    ) -> dict[str, Any]:
        arguments = {"debug": debug, "isolation_waiver": isolation_waiver}
        rejection = self._waiver_rejection() if isolation_waiver else None
        if rejection is not None:
            # Reject before any run row exists or the inbox is imported; only the
            # process-level trace, when enabled, records the refusal.
            def reject() -> dict[str, Any]:
                raise ValidationError(rejection)

            process_trace = self.settings.debug_trace
            return self._execute(
                "ingest",
                arguments,
                [] if process_trace is None else [(None, process_trace)],
                reject,
            )
        run_id = self._identifier("run")
        enabled = debug or self.settings.debug
        targets = [(run_id, self.settings.run_debug_trace(run_id))] if enabled else []

        def start() -> dict[str, Any]:
            with self._database() as database:
                database.execute(
                    "INSERT INTO ingest_runs(run_id, debug, isolation_waiver) VALUES (?, ?, ?)",
                    [run_id, enabled, isolation_waiver],
                )
            try:
                self._enqueue_imports(run_id)
                self._start_imports(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
            with self._database() as database:
                # Ready revisions from before the matching stage, and revisions
                # deferred while the corpus was locked, plan matching here.
                self._plan_pending_matching(database, run_id, only_run=False)
                full = self._full_snapshot(database, run_id, offer=True)
                return {
                    **self._compact_snapshot(full),
                    "imported": full["imported"],
                    "debug": full["debug"],
                    "coordinator_instructions": _coordinator_text(),
                }

        return self._execute("ingest", arguments, targets, start)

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
            "SELECT state, debug, scan_complete, blocked_reason, last_error, created_at, isolation_waiver FROM ingest_runs WHERE run_id = ?",
            [run_id],
        ).fetchone()
        if row is None:
            raise ValidationError("unknown run_id")
        return row

    def _snapshot(
        self,
        database: Any,
        run_id: str,
        verbose: bool = False,
        peek: bool = False,
    ) -> dict[str, Any]:
        # The compact reply lists only newly offered tasks and marks them
        # offered; the verbose reply lists every ready task and marks nothing.
        full = self._full_snapshot(
            database, run_id, offer=not verbose and not peek, peek=peek
        )
        return full if verbose else self._compact_snapshot(full)

    @staticmethod
    def _compact_snapshot(full: dict[str, Any]) -> dict[str, Any]:
        """Derive the default compact snapshot from the full one."""
        nxt = full["next"]
        compact_next: dict[str, Any] = {
            "action": nxt["action"],
            "next_call": nxt["next_call"],
            "terminal": nxt["terminal"],
            "instruction": nxt["instruction"],
        }
        if nxt["action"] in {"delegate_ready_tasks", "collect_ready_tasks"}:
            compact_next["dispatch_policy"] = nxt["dispatch_policy"]
        if nxt["terminal"]:
            compact_next["terminal_meaning"] = nxt["terminal_meaning"]
        else:
            compact_next["worker_outcomes_rule"] = nxt["worker_outcomes_rule"]
        return {
            "run_id": full["run_id"],
            "state": full["state"],
            "scan_complete": full["scan_complete"],
            "imports": full["imports"],
            "isolation_waiver": full["isolation_waiver"],
            "task_counts": full["task_counts"],
            "attention": full["attention"],
            "ready_tasks": [
                {
                    "task_id": item["task_id"],
                    "worker_agent": item["worker_agent"],
                    "worker_instruction": item["worker_instruction"],
                }
                for item in full["ready_tasks"]
                if not item["offered"]
            ],
            "blockers": full["blockers"],
            "review": full["review"],
            "next": compact_next,
        }

    def _full_snapshot(
        self,
        database: Any,
        run_id: str,
        offer: bool = False,
        peek: bool = False,
    ) -> dict[str, Any]:
        run = self._require_run(database, run_id)
        waiver = bool(run[6])
        rows = database.execute(
            """SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts,
                      t.max_attempts, t.lease_expires_at,
                      t.claim_token IS NOT NULL, parent.state, t.phase,
                      t.scope_start, t.scope_end, t.warning_count, t.offered_at,
                      t.dependency_task_id
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions rev ON rev.revision_id = t.revision_id
               LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
               WHERE rt.run_id = ? AND rev.status <> 'not_a_paper'
               ORDER BY (t.stage = 'front_matter'), t.created_at, t.task_id""",
            [run_id],
        ).fetchall()
        counts = dict.fromkeys(_TASK_STATES, 0)
        ready: list[dict[str, str]] = []
        tasks: list[dict[str, Any]] = []
        recoverable: list[str] = []
        attention_tasks: list[dict[str, Any]] = []
        now = _utcnow()
        offer_cutoff = now - timedelta(seconds=self.offer_seconds)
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
            offered_at,
            dependency_id,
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
            if state in {"retry_required", "aborted", "blocked"} or (
                state == "running"
                and expires is not None
                and (expires - now).total_seconds() < _LEASE_ATTENTION_SECONDS
            ):
                attention_tasks.append(
                    {
                        "task_id": task_id,
                        "stage": kind,
                        "state": state,
                        "attempts": attempts,
                    }
                )
            if (
                state in {"pending", "retry_required"}
                and attempts < maximum
                and (
                    dependency_id is None
                    or dependency in {"accepted", "accepted_with_warnings"}
                )
            ):
                ready.append(
                    {
                        "task_id": task_id,
                        "revision_id": revision_id,
                        "stage": kind,
                        "phase": phase,
                        "offered": offered_at is not None
                        and offered_at > offer_cutoff,
                        "worker_agent": (
                            "paperclaw-worker-standard"
                            if kind in _STANDARD_TIER_KINDS
                            else "paperclaw-worker-mini"
                        ),
                        "worker_instruction": self._worker_instruction(
                            task_id, run_id, waiver
                        ),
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
        # not_a_paper revisions are excluded from the run; listed under review.
        fully_accepted = all(
            status in {"ready_to_finalize", "ready_to_finalize_with_warnings"}
            for _, _, _, status in revisions
            if status != "not_a_paper"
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
        matching_pending = [
            revision_id
            for _, _, revision_id, status in revisions
            if status == "matching_pending"
        ]
        if matching_pending:
            blockers.append(
                {
                    "code": "matching_pending",
                    "revision_ids": matching_pending,
                    "detail": "The corpus could not be opened read-only; call ingest_resume to retry matching.",
                }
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
        imports = dict.fromkeys(("queued", "converting", "imported", "failed"), 0)
        for import_state, import_count in database.execute(
            "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state",
            [run_id],
        ).fetchall():
            if import_state in imports:
                imports[import_state] = import_count
        pending = imports["queued"] + imports["converting"]
        failed_imports = imports["failed"]
        if failed_imports:
            blockers.append(
                {
                    "code": "import_failed",
                    "files": [
                        {"source_name": name, "error": error}
                        for name, error in database.execute(
                            "SELECT source_name, error FROM run_imports WHERE run_id = ? AND state = 'failed' ORDER BY source_name",
                            [run_id],
                        ).fetchall()
                    ],
                }
            )
        new_ready = [item for item in ready if not item["offered"]]
        offered_unclaimed = len(ready) - len(new_ready)
        if offer:
            for item in new_ready:
                database.execute(
                    "UPDATE tasks SET offered_at = ? WHERE task_id = ?",
                    [now, item["task_id"]],
                )
        accepted_count = counts["accepted"] + counts["accepted_with_warnings"]
        if not run[2] and not pending and not failed_imports:
            state = "blocked"
        elif (
            accepted_count == len(rows)
            and fully_accepted
            and not pending
            and not failed_imports
        ):
            state = "completed"
        elif run[3]:
            state = "blocked"
        elif ready:
            state = "runnable"
        elif recoverable:
            state = "blocked"
        elif counts["running"] or pending:
            state = "waiting"
        else:
            state = "blocked"
            if not blockers:
                blockers.append({"code": "unsatisfied_dependencies_or_missing_stages"})
        if state != run[0] and not peek:
            database.execute(
                "UPDATE ingest_runs SET state = ?, updated_at = current_timestamp, finished_at = CASE WHEN ? = 'completed' THEN current_timestamp ELSE NULL END WHERE run_id = ?",
                [state, state, run_id],
            )
        policy = {
            "worker_agent": "Use each ready_tasks entry's worker_agent.",
            "one_task_per_worker": True,
            "worker_input": _coordinator_section("worker_input"),
            "max_parallel_workers": 32,
            "required_tools": _REQUIRED_TOOLS,
            "task_only_tool_surface_required": not waiver,
            "coordinator_must_not_call_task_tools": True,
            "isolation_waiver": waiver,
            "capability_preflight": _coordinator_section(
                "capability_preflight_waiver" if waiver else "capability_preflight"
            ),
        }
        next_call: dict[str, Any] | None = {
            "tool": "ingest_continue",
            "arguments": {"run_id": run_id, "worker_outcomes": []},
        }
        action = "delegate_ready_tasks"
        if not (state == "runnable" and new_ready):
            action = "wait_for_workers"
        elif peek:
            # Status never hands out tasks: point at the call that does.
            action = "collect_ready_tasks"
        if (
            state in {"waiting", "runnable"}
            and not new_ready
            and pending
            and not counts["running"]
        ):
            action = "wait_for_import"
            next_call = {
                "tool": "ingest_continue",
                "arguments": {
                    "run_id": run_id,
                    "worker_outcomes": [],
                    "wait_seconds": _MAX_WAIT_SECONDS,
                },
            }
        if state == "completed":
            action, next_call = "report_completed", None
        elif state == "blocked":
            if run[3] == "worker_capability_unavailable":
                action = "repair_worker_capability"
            elif not run[2] or recoverable or matching_pending:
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
        review: list[dict[str, Any]] = []
        for source_id, _, revision_id, status in revisions:
            if status == "not_a_paper":
                reason = self._not_a_paper_reason(database, revision_id)
                review.append(
                    {
                        "revision_id": revision_id,
                        "source_id": source_id,
                        "status": status,
                        "reason": reason,
                        "issues": [],
                    }
                )
                attention_tasks.append(
                    {
                        "revision_id": revision_id,
                        "state": "not_a_paper",
                        "reason": reason,
                    }
                )
                continue
            issues = [
                {"task_id": task_id, **issue}
                for task_id, value in database.execute(
                    """SELECT task_id, issues FROM tasks
                       WHERE revision_id = ? AND issues IS NOT NULL
                       ORDER BY created_at, task_id""",
                    [revision_id],
                ).fetchall()
                for issue in json.loads(value)
            ]
            matches = self._match_review(database, revision_id)
            attention = matches is not None and (
                matches["probable"]
                or (matches["self"] or {}).get("decision") == "match"
                or any(
                    not key.startswith("auto_") for key in matches["counts"]
                )
            )
            if issues or attention:
                review.append(
                    {
                        "revision_id": revision_id,
                        "source_id": source_id,
                        "status": status,
                        "issues": issues,
                        **({"matches": matches} if matches is not None else {}),
                    }
                )
        open_tasks = []
        for task in tasks:
            if task["state"] in successful:
                continue
            row = dict(task)
            if row["lease_expires_at"] is None:
                del row["lease_expires_at"]
            if not row["warning_count"]:
                del row["warning_count"]
            open_tasks.append(row)
        cookbook = _cookbook(waiver)
        instruction = _coordinator_section(
            "delegate_ready_tasks_waiver"
            if waiver and action == "delegate_ready_tasks"
            else action
        )
        return {
            "run_id": run_id,
            "state": state,
            "scan_complete": run[2],
            "imports": imports,
            "isolation_waiver": waiver,
            "open_tasks": open_tasks,
            "created_at": _timestamp(run[5]),
            "imported": [
                {"source_id": row[0], "ingest_id": row[1], "revision_id": row[2]}
                for row in revisions
            ],
            "ready_tasks": ready,
            "tasks": tasks,
            "task_counts": {**counts, "offered_unclaimed": offered_unclaimed},
            "attention": attention_tasks,
            "worker_outcomes": [
                {"task_id": row[0], "worker_id": row[1], "outcome": row[2]}
                for row in worker_rows
            ],
            "blockers": blockers,
            "review": review,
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
                "instruction": instruction,
                "terminal_meaning": _coordinator_section(
                    "terminal_completed"
                    if state == "completed"
                    and (
                        rows
                        or any(item[3] == "not_a_paper" for item in revisions)
                    )
                    else "terminal_empty"
                    if state == "completed"
                    else "terminal_incomplete"
                ),
                "worker_outcomes_rule": _coordinator_section(
                    "worker_outcomes_rule"
                ),
            },
            "cookbook": cookbook,
        }

    @staticmethod
    def _should_wait(snapshot: dict[str, Any]) -> bool:
        return (
            not snapshot["next"]["terminal"]
            and snapshot["next"]["action"] in {"wait_for_import", "wait_for_workers"}
        )

    def _wait_signature(self, run_id: str) -> tuple[Any, ...]:
        with self._database() as database:
            ready = frozenset(
                row[0]
                for row in database.execute(
                    f"""SELECT t.task_id
                       FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                       LEFT JOIN tasks parent ON parent.task_id = t.dependency_task_id
                       WHERE rt.run_id = ? AND {_READY_PREDICATE}
                         AND (t.offered_at IS NULL OR t.offered_at <= ?)""",
                    [run_id, _utcnow() - timedelta(seconds=self.offer_seconds)],
                ).fetchall()
            )
            imports = tuple(
                database.execute(
                    "SELECT state, count(*) FROM run_imports WHERE run_id = ? GROUP BY state ORDER BY state",
                    [run_id],
                ).fetchall()
            )
            tasks = tuple(
                database.execute(
                    """SELECT t.state, count(*) FROM run_tasks rt
                       JOIN tasks t ON t.task_id = rt.task_id
                       WHERE rt.run_id = ? GROUP BY t.state ORDER BY t.state""",
                    [run_id],
                ).fetchall()
            )
        return ready, imports, tasks

    def _await_change(self, run_id: str, wait_seconds: float) -> None:
        """Block until a task is ready, an import or task changes state, or timeout.

        Task submissions happen in another process, so the database is polled;
        the converter thread sets an event to cut the poll interval short.
        """
        deadline = time.monotonic() + min(float(wait_seconds), _MAX_WAIT_SECONDS)
        self._import_changed.clear()
        initial = self._wait_signature(run_id)
        # Offered-but-unclaimed tasks are not in the ready set: only tasks the
        # coordinator has not yet been shown end the wait.
        if initial[0]:
            return
        while (remaining := deadline - time.monotonic()) > 0:
            self._import_changed.wait(min(1.0, remaining))
            self._import_changed.clear()
            current = self._wait_signature(run_id)
            if current != initial:
                return
            if any(state in {"queued", "converting"} for state, _ in current[1]):
                self._revive_converter(run_id)

    @_traced
    def ingest_status(
        self,
        run_id: str | None = None,
        verbose: bool = False,
        wait_seconds: float = 0,
    ) -> dict[str, Any]:
        if run_id is not None:
            self._revive_converter(run_id)
        if run_id is not None and wait_seconds > 0:
            with self._database() as database:
                snapshot = self._snapshot(database, run_id, verbose, peek=True)
            if self._should_wait(snapshot):
                self._await_change(run_id, wait_seconds)
                with self._database() as database:
                    return self._snapshot(database, run_id, verbose, peek=True)
            return snapshot
        with self._database() as database:
            if run_id is not None:
                return self._snapshot(database, run_id, verbose, peek=True)
            run_ids = [
                row[0]
                for row in database.execute(
                    "SELECT run_id FROM ingest_runs WHERE state <> 'completed' ORDER BY created_at, run_id"
                ).fetchall()
            ]
            snapshots = [
                self._snapshot(database, item, peek=True) for item in run_ids
            ]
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
                    "instruction": _coordinator_section(
                        "select_run_to_resume"
                        if any(item["state"] != "completed" for item in snapshots)
                        else "ingest_new_work"
                    ),
                },
                "cookbook": _cookbook(False),
            }

    def finalize_revision(
        self, revision_id: str, on_duplicate: str | None = None
    ) -> dict[str, Any]:
        """Publish an accepted ingest bundle into the separate corpus store.

        Commits the reference links from ``matches.json`` in the same corpus
        transaction. ``on_duplicate`` ('skip' or 'separate') resolves a paper
        that matched an already published one; without it that blocks.
        A skipped duplicate writes nothing to the corpus and is recorded in the
        workflow ``finalize_outcomes`` table (revision status is unchanged, so
        a later call with 'separate' can still publish it).
        """
        result = self._corpus().finalize_revision(
            workflow_db=self.settings.database,
            artifact_root=self.settings.artifacts,
            revision_id=revision_id,
            on_duplicate=on_duplicate,
        )
        if result["state"] == "skipped_duplicate":
            with self._database() as database:
                database.execute(
                    "DELETE FROM finalize_outcomes WHERE revision_id = ?", [revision_id]
                )
                database.execute(
                    "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, 'skipped_duplicate', CAST(? AS JSON))",
                    [revision_id, json.dumps({"duplicate_of": result["duplicate_of"]})],
                )
        return {
            **result,
            "revision_id": revision_id,
            "ingestion_state": "completed",
            "publication_state": result["state"],
            "source_archive": self._archive_source(revision_id),
        }

    def _archive_source(self, revision_id: str) -> dict[str, Any]:
        """Move a finalized revision's inbox file to processed/<source_id>_<name>.

        Runs after the corpus commit, so it never fails finalization: an inbox
        file that is gone or no longer matches the imported bytes stays put.
        """
        with self._database() as database:
            row = database.execute(
                """SELECT s.source_id, s.sha256, s.source_name, s.archived_path
                   FROM sources s JOIN revisions r ON r.source_id = s.source_id
                   WHERE r.revision_id = ?""",
                [revision_id],
            ).fetchone()
            if row is None:
                return {"state": "unknown_source"}
            source_id, digest, name, archived = row
            if archived is not None:
                return {"state": "already_archived", "path": archived}
            source = self.settings.inbox / name
            if source.is_symlink() or not source.is_file():
                return {"state": "not_in_inbox", "source_name": name}
            content = source.read_bytes()
            if sha256(content) != digest:
                return {"state": "inbox_file_changed", "source_name": name}
            self.settings.processed.mkdir(parents=True, exist_ok=True)
            target = self.settings.processed / f"{source_id}_{name}"
            if target.exists():
                if target.is_symlink() or not target.is_file() or target.read_bytes() != content:
                    return {"state": "target_exists", "path": str(target.relative_to(self.settings.root))}
                source.unlink()
            else:
                os.rename(source, target)
            relative = str(target.relative_to(self.settings.root))
            database.execute(
                "UPDATE sources SET archived_path = ?, archived_at = ? WHERE source_id = ?",
                [relative, _utcnow(), source_id],
            )
        return {"state": "archived", "path": relative}

    def s2_fetch(
        self, mode: str, ids: list[str] | None = None, force: bool = False, limit: int | None = None,
        all: bool = False,
    ) -> dict[str, Any]:
        """Run one explicit Semantic Scholar pull (see ``s2.S2Service``); the only network path besides the script."""
        from .s2 import S2Service

        return S2Service(self.settings).run(mode, ids, force, limit, all)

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
        query: str | list[str],
        limit: int = 20,
    ) -> dict[str, Any]:
        """Find corpus publications (columnar shape) by title or publication/revision identifier."""
        return self._corpus().search_columnar(query, limit=limit)

    def _end_attempt(
        self,
        database: Any,
        task_id: str,
        attempts: int,
        maximum: int,
        outcome: str,
        code: str,
        reason: str,
    ) -> tuple[str, int]:
        """End the current claim as a used attempt; return (state, attempt).

        Same bookkeeping as a rejected submission: the attempt is counted,
        the task becomes retry_required (aborted on the last attempt) and the
        claim, lease and offer are cleared so the old token is stale.
        """
        attempt = attempts + 1
        state = "aborted" if attempt >= maximum else "retry_required"
        database.execute(
            """UPDATE tasks
               SET attempts = ?, state = ?, claim_token = NULL, claimed_at = NULL,
                   lease_expires_at = NULL, offered_at = NULL
               WHERE task_id = ?""",
            [attempt, state, task_id],
        )
        self._record_submission(
            database,
            task_id,
            attempt,
            reason,
            outcome,
            [{"code": code, "reason": reason}],
        )
        return state, attempt

    def _decline_task(
        self,
        database: Any,
        task_id: str,
        revision_id: str,
        kind: str,
        attempts: int,
        maximum: int,
        decline: Any,
    ) -> dict[str, Any]:
        if (
            not isinstance(decline, dict)
            or set(decline) - {"code", "reason"}
            or decline.get("code") not in _DECLINE_CODES
            or not isinstance(decline.get("reason"), str)
            or not decline["reason"].strip()
        ):
            raise ValidationError(
                "decline must be {code, reason} with code not_a_paper or cannot_complete and a nonempty reason"
            )
        code = decline["code"]
        reason = decline["reason"].strip()[:1000]
        if code == "not_a_paper" and kind != "structure":
            raise ValidationError(
                "not_a_paper may only be declined on the structure stage; use cannot_complete"
            )
        outcome = f"declined_{code}"
        previous = database.execute(
            "SELECT outcome FROM task_submissions WHERE task_id = ? ORDER BY created_at DESC, attempt DESC LIMIT 1",
            [task_id],
        ).fetchone()
        if code == "not_a_paper" and previous is not None and previous[0] == outcome:
            # A second independent worker agrees: exclude the revision.
            attempt = attempts + 1
            database.execute(
                """UPDATE tasks
                   SET attempts = ?, state = 'excluded', claim_token = NULL,
                       claimed_at = NULL, lease_expires_at = NULL, offered_at = NULL
                   WHERE task_id = ?""",
                [attempt, task_id],
            )
            self._record_submission(
                database, task_id, attempt, reason, outcome,
                [{"code": code, "reason": reason}],
            )
            database.execute(
                """UPDATE tasks
                   SET state = 'excluded', claim_token = NULL, claimed_at = NULL,
                       lease_expires_at = NULL, offered_at = NULL
                   WHERE revision_id = ? AND task_id <> ?
                     AND state NOT IN ('accepted', 'accepted_with_warnings')""",
                [revision_id, task_id],
            )
            database.execute(
                "UPDATE revisions SET status = 'not_a_paper' WHERE revision_id = ?",
                [revision_id],
            )
            state = "excluded"
        else:
            state, attempt = self._end_attempt(
                database, task_id, attempts, maximum, outcome, code, reason
            )
            if kind == "front_matter":
                # Front matter is optional: a declined authors task is closed now
                # rather than retried, so it cannot hold the revision.
                state = self._settle_front_matter(database, task_id)
        return {
            "outcome": state,
            "declined": code,
            "attempt": attempt,
            "remaining_attempts": max(maximum - attempt, 0),
            "next": {
                "action": "stop_declined",
                "instructions": "Your decline is recorded and your claim is released. Stop; another worker may be given the task.",
                "claim_token_invalidated": True,
            },
        }

    def _settle_front_matter(self, database: Any, task_id: str) -> str:
        """Close an abandoned front_matter task as accepted_with_warnings with no
        author records, then complete the revision if it was only waiting on it.

        The paper keeps its cleaned structure names; the issue code
        ``front_matter_not_completed`` is listed in the manifest. Returns the
        task's state afterwards (unchanged for a task that is not front matter).
        """
        row = database.execute(
            "SELECT revision_id, state, issues, warning_count FROM tasks WHERE task_id = ? AND stage = 'front_matter'",
            [task_id],
        ).fetchone()
        if row is None or row[1] in {"accepted", "accepted_with_warnings"}:
            return row[1] if row is not None else ""
        revision_id, _, issues, warning_count = row
        merged = [
            *(json.loads(issues) if issues else []),
            {
                "stage": "front_matter",
                "phase": "main",
                "code": _FRONT_MATTER_NOT_COMPLETED,
                "units": [],
                "resolution": "stage_skipped",
            },
        ]
        database.execute(
            """UPDATE tasks
               SET state = 'accepted_with_warnings', accepted_at = current_timestamp,
                   accepted_content = '', warning_count = ?, issues = CAST(? AS JSON),
                   claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL,
                   offered_at = NULL
               WHERE task_id = ?""",
            [(warning_count or 0) + 1, json.dumps(merged), task_id],
        )
        self._complete_revision(database, revision_id)
        return "accepted_with_warnings"

    def _not_a_paper_reason(self, database: Any, revision_id: str) -> str | None:
        row = database.execute(
            """SELECT s.content FROM task_submissions s
               JOIN tasks t ON t.task_id = s.task_id
               WHERE t.revision_id = ? AND s.outcome = 'declined_not_a_paper'
               ORDER BY s.created_at DESC, s.attempt DESC LIMIT 1""",
            [revision_id],
        ).fetchone()
        return row[0] if row else None

    def _recover(self, database: Any, run_id: str) -> list[str]:
        rows = database.execute(
            """SELECT t.task_id, t.attempts, t.max_attempts, t.claim_token IS NOT NULL
               FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? AND t.state = 'running'
                 AND (t.claim_token IS NULL OR t.lease_expires_at IS NULL OR t.lease_expires_at <= ?)""",
            [run_id, _utcnow()],
        ).fetchall()
        for task_id, attempts, maximum, claimed in rows:
            if claimed:
                # A live claim whose lease ran out: the worker died or stopped
                # silently. Count the attempt so this cannot repeat forever.
                self._end_attempt(
                    database,
                    task_id,
                    attempts,
                    maximum,
                    "released_on_report",
                    "lease_expired",
                    "lease expired without a submission",
                )
                continue
            state = (
                "aborted"
                if attempts >= maximum
                else "retry_required"
                if attempts
                else "pending"
            )
            database.execute(
                "UPDATE tasks SET state = ?, claim_token = NULL, claimed_at = NULL, lease_expires_at = NULL, offered_at = NULL WHERE task_id = ?",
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
        abandoned = database.execute(
            """SELECT t.task_id FROM tasks t
               JOIN run_tasks rt ON rt.task_id = t.task_id
               WHERE rt.run_id = ? AND t.stage = 'front_matter' AND t.state = 'aborted'""",
            [run_id],
        ).fetchall()
        for (task_id,) in abandoned:
            self._settle_front_matter(database, task_id)
        return [row[0] for row in rows]

    def _reopen_revision(
        self, database: Any, run_id: str, revision_id: str
    ) -> None:
        """Put an excluded not_a_paper revision back into the run (user's call)."""
        row = database.execute(
            """SELECT r.status FROM revisions r WHERE r.revision_id = ?
               AND r.revision_id IN (
                   SELECT t.revision_id FROM tasks t
                   JOIN run_tasks rt ON rt.task_id = t.task_id
                   WHERE rt.run_id = ?)""",
            [revision_id, run_id],
        ).fetchone()
        if row is None or row[0] != "not_a_paper":
            raise ValidationError(
                "reopen_revision must name a not_a_paper revision of this run"
            )
        for (task_id,) in database.execute(
            "SELECT task_id FROM tasks WHERE revision_id = ? AND state = 'excluded'",
            [revision_id],
        ).fetchall():
            database.execute(
                "UPDATE tasks SET state = 'pending', attempts = 0, offered_at = NULL WHERE task_id = ?",
                [task_id],
            )
            self._record_submission(database, task_id, 0, "", "reopened", [])
        database.execute(
            "UPDATE revisions SET status = 'processing' WHERE revision_id = ?",
            [revision_id],
        )

    @_traced
    def ingest_resume(
        self, run_id: str, reopen_revision: str | None = None
    ) -> dict[str, Any]:
        with self._database() as database:
            run = self._require_run(database, run_id)
            if reopen_revision is not None:
                self._reopen_revision(database, run_id, reopen_revision)
            recovered = self._recover(database, run_id)
            # The coordinator may have lost what it was shown: re-offer.
            database.execute(
                """UPDATE tasks SET offered_at = NULL
                   WHERE state IN ('pending', 'retry_required')
                     AND task_id IN (SELECT task_id FROM run_tasks WHERE run_id = ?)""",
                [run_id],
            )
            self._plan_pending_matching(database, run_id, only_run=True)
            database.execute(
                "UPDATE ingest_runs SET blocked_reason = NULL, updated_at = current_timestamp WHERE run_id = ?",
                [run_id],
            )
        if not run[2]:
            try:
                self._recover_imports(run_id)
                self._enqueue_imports(run_id)
                self._start_imports(run_id)
            except Exception as exc:
                self._record_run_error(run_id, exc)
                raise
        with self._database() as database:
            result = self._snapshot(database, run_id)
        if recovered:
            result["recovered_task_ids"] = recovered
        result["coordinator_instructions"] = _coordinator_text()
        return result

    @_traced
    def ingest_continue(
        self, run_id: str, worker_outcomes: list[dict], wait_seconds: float = 0
    ) -> dict[str, Any]:
        self._revive_converter(run_id)
        with self._database() as database:
            self._require_run(database, run_id)
            recorded: list[dict[str, Any]] = []
            released: list[str] = []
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
                        "invalid worker outcome: expected task_id, optional worker_id, and completed/failed/interrupted/lost/capability_unavailable/task_unavailable"
                    )
                if (
                    database.execute(
                        "SELECT 1 FROM run_tasks WHERE run_id = ? AND task_id = ?",
                        [run_id, task_id],
                    ).fetchone()
                    is None
                ):
                    raise ValidationError("worker task does not belong to this run")
                duplicate = (
                    worker_id is not None
                    and database.execute(
                        "SELECT 1 FROM run_workers WHERE run_id = ? AND task_id = ? AND worker_id = ?",
                        [run_id, task_id, worker_id],
                    ).fetchone()
                    is not None
                )
                database.execute(
                    "INSERT INTO run_workers(association_id, run_id, task_id, worker_id, outcome) VALUES (?, ?, ?, ?, ?)",
                    [self._identifier("worker"), run_id, task_id, worker_id, outcome],
                )
                if outcome in _RELEASING_OUTCOMES and not duplicate:
                    # The coordinator reports a worker only after the host says
                    # it ended, so a task still `running` here was left without
                    # a submit (this holds for `completed` too: a worker that
                    # submitted would have moved the task out of `running`).
                    # Free the claim now instead of waiting out the lease.
                    # Choice: the report cannot name which claim it covers, so
                    # a still-running task is released (a repeated report from
                    # the same worker_id is ignored). The release counts as a
                    # used attempt so a worker that always stops cannot loop.
                    held = database.execute(
                        "SELECT state, attempts, max_attempts FROM tasks WHERE task_id = ?",
                        [task_id],
                    ).fetchone()
                    if held is not None and held[0] == "running":
                        self._end_attempt(
                            database,
                            task_id,
                            held[1],
                            held[2],
                            "released_on_report",
                            "released_on_report",
                            f"worker reported {outcome} without submitting",
                        )
                        released.append(task_id)
                recorded.append(
                    {"task_id": task_id, "worker_id": worker_id, "outcome": outcome}
                )
                if outcome in {"failed", "interrupted", "lost"}:
                    # The worker never claimed it: offer it again at once.
                    database.execute(
                        "UPDATE tasks SET offered_at = NULL WHERE task_id = ? AND state IN ('pending', 'retry_required')",
                        [task_id],
                    )
                if outcome == "capability_unavailable":
                    database.execute(
                        "UPDATE ingest_runs SET blocked_reason = 'worker_capability_unavailable' WHERE run_id = ?",
                        [run_id],
                    )
            recovered = self._recover(database, run_id)
            self._plan_pending_matching(
                database, run_id, only_run=True, force=False
            )
            result = self._snapshot(database, run_id)
            total = database.execute(
                "SELECT count(*) FROM run_workers WHERE run_id = ?", [run_id]
            ).fetchone()[0]
        if wait_seconds > 0 and self._should_wait(result):
            self._await_change(run_id, wait_seconds)
            with self._database() as database:
                recovered += self._recover(database, run_id)
                self._plan_pending_matching(
                    database, run_id, only_run=True, force=False
                )
                result = self._snapshot(database, run_id)
        result["recorded_outcomes"] = recorded
        result["worker_outcome_count"] = total
        if released:
            result["released_task_ids"] = released
        if recovered:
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
            now = _utcnow()
            rows = database.execute(
                f"""SELECT rt.run_id, t.task_id, t.revision_id, t.stage, t.phase,
                          r.isolation_waiver
                   FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
                   JOIN ingest_runs r ON r.run_id = rt.run_id
                   LEFT JOIN tasks parent
                     ON parent.task_id = t.dependency_task_id
                   WHERE {_READY_PREDICATE}
                     AND (t.offered_at IS NULL OR t.offered_at <= ?)
                   ORDER BY (t.stage = 'front_matter'), t.created_at, t.task_id""",
                [now - timedelta(seconds=self.offer_seconds)],
            ).fetchall()
            for row in rows:
                database.execute(
                    "UPDATE tasks SET offered_at = ? WHERE task_id = ?",
                    [now, row[1]],
                )
        return [
            {
                "task_id": row[1],
                "revision_id": row[2],
                "stage": self._stage_kind(row[3]),
                "phase": row[4],
                "worker_instruction": self._worker_instruction(
                    row[1], row[0], bool(row[5])
                ),
            }
            for row in rows
        ]

    @staticmethod
    def _worker_instruction(
        task_id: str, run_id: str, isolation_waiver: bool = False
    ) -> str:
        instruction = (
            "You are a PaperClaw task agent. For run ID "
            f"{run_id}, pull assigned task ID {task_id} with get_task and execute "
            "that task. Do nothing else."
        )
        if isolation_waiver:
            instruction += " " + _ISOLATION_WAIVER_SENTENCE
        return instruction

    @staticmethod
    def _stale_claim(task_id: str) -> dict[str, Any]:
        return {
            "error": "stale_claim",
            "next": {
                "action": "stop_using_claim",
                "coordinator_action": "ingest_resume for expired or legacy-unleased work; live leases must expire first",
                "acquire": {"tool": "get_task", "arguments": {"task_id": task_id}},
                "instructions": _coordinator_section("stale_claim"),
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
                "SELECT diagnostics FROM task_submissions WHERE task_id = ? AND outcome NOT IN ('released_on_report', 'declined_cannot_complete', 'declined_not_a_paper', 'reopened') ORDER BY attempt DESC, created_at DESC LIMIT 1",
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
                        diagnostics,
                        units,
                        can_retry=True,
                        atomic_structure=kind == "structure",
                        structured=kind in {"citation_contexts", "summaries"},
                        decision_lines=kind == "matching",
                    )
                }
            token = secrets.token_urlsafe(32)
            now = _utcnow()
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            database.execute(
                "UPDATE tasks SET state = 'running', input_sha256 = ?, claim_token = ?, claimed_at = ?, lease_expires_at = ?, offered_at = NULL WHERE task_id = ?",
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
                "instructions": (
                    self._prompt(stage, phase)
                    + (f"\n{_MULTI_RANGE_READ_RULE}\n" if len(scope) > 1 else "")
                ),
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
                    else "decision_lines"
                    if kind == "matching"
                    else "anchored_pc_markup_fragments"
                ),
                "accepted_fragment_count": (
                    0
                    if kind in _STANDARD_TIER_KINDS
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
                structure = json.loads(
                    self.store.read_text(revision_id, "structure.records.json")
                )
                several = len(structure["bibliographies"]) > 1
                result["bibliography"] = {
                    "type": bibliography["bibliography_type"]["resolved"],
                    "references": [
                        {
                            "id": reference["handle"],
                            "printed_text": reference["printed_text"],
                            **(
                                {"region_id": reference.get("region_id")}
                                if several
                                else {}
                            ),
                        }
                        for reference in bibliography["references"]
                    ],
                }
                if several:
                    result["bibliography"]["regions"] = [
                        {
                            "region_id": region["region_id"],
                            "heading": region.get("heading"),
                            "start_line": int(
                                (
                                    region.get("start_unit")
                                    or region["heading_unit"]
                                )[1:]
                            ),
                            "end_line": int(region["content_end"][1:]),
                        }
                        for region in structure["bibliographies"]
                    ]
            elif kind == "matching":
                result.update(
                    self._matching_payload(database, revision_id, stage)
                )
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
                "SELECT state, claim_token, lease_expires_at, claimed_at FROM tasks WHERE task_id = ?",
                [task_id],
            ).fetchone()
            if row is None or not self._valid_claim(*row[:3], claim_token):
                return self._stale_claim(task_id)
            now = _utcnow()
            # claimed_at is the start of this attempt: renewals never extend the
            # claim past the per-attempt cap; expiry then goes through _recover.
            cap = (
                row[3] + timedelta(seconds=self.settings.max_attempt_seconds)
                if row[3] is not None
                else None
            )
            if cap is not None and now >= cap:
                database.execute(
                    "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ? AND lease_expires_at > ?",
                    [cap, task_id, cap],
                )
                return {
                    "error": "attempt_time_limit",
                    "task_id": task_id,
                    "detail": (
                        "This attempt reached its maximum duration "
                        f"({self.settings.max_attempt_seconds} s) and cannot be renewed. "
                        "Submit what you have now or call submit_task with a decline; the claim is released when the lease ends."
                    ),
                    "next": {"action": "submit_or_decline_now"},
                }
            expires = now + timedelta(seconds=self.settings.task_lease_seconds)
            capped = cap is not None and expires > cap
            if capped:
                expires = cap
            database.execute(
                "UPDATE tasks SET lease_expires_at = ? WHERE task_id = ?",
                [expires, task_id],
            )
            result = {
                "task_id": task_id,
                "lease_expires_at": _timestamp(expires),
                "lease_seconds": self.settings.task_lease_seconds,
            }
            if capped:
                result["capped_at_attempt_limit"] = True
            return result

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
                    "message": (
                        f"Rejected read L{start_line}-L{end_line}. Each read must "
                        "fit entirely inside ONE of allowed_ranges and span at "
                        f"most {_MAX_TASK_LINE_READ} lines; a read that crosses "
                        "two ranges, the gap between them, or a range boundary "
                        "is rejected. Read the allowed ranges one at a time."
                    ),
                    "requested": {
                        "start_line": start_line,
                        "end_line": end_line,
                    },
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
        waived: frozenset[str] = frozenset(),
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        if kind == "structure":
            return accept_structure(
                self.store.read_text(revision_id, "normalized.txt"),
                content,
                revision_id,
                derive_bibliography=permissive,
                waived=waived,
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
                waived=waived,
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
        if kind == "front_matter":
            return accept_front_matter(
                self.store.read_text(revision_id, "normalized.txt"),
                content,
                revision_id,
                strict=not permissive,
                waived=waived,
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
        waived: frozenset[str] = frozenset(),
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
                waived=waived,
            )
        if kind == "summaries":
            return accept_summaries(
                addressed,
                assignment["kind"],
                assignment["sections"],
                ranges,
                content,
                revision_id,
                waived=waived,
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
        waived: frozenset[str] = frozenset(),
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
                    waived=waived,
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
                    waived=waived,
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
                waived=waived,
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

    # ------------------------------------------------------------------
    # Forward reference matching (link-only)
    # ------------------------------------------------------------------

    def _corpus_targets(
        self, probes: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], set[str]]:
        """Blocked corpus targets plus the revisions already published there.

        A missing corpus or a v1 corpus (no link tables) yields no candidates;
        a locked corpus raises the duckdb error for the caller to defer.
        """
        store = self._corpus()
        try:
            with store._read_connection() as connection:
                if schema_version(connection) < 2:
                    _LOG.warning(
                        "corpus %s has no link tables (schema < 2); matching "
                        "finds no corpus candidates",
                        store.path,
                    )
                    return [], set()
                targets = matching.fetch_corpus_targets(connection, probes)
                published = {
                    row[0]
                    for row in connection.execute(
                        "SELECT revision_id FROM publication_revisions"
                    ).fetchall()
                }
        except FileNotFoundError:
            return [], set()
        return targets, published

    def _run_targets(
        self, database: Any, revision_id: str, published: set[str]
    ) -> list[dict[str, Any]]:
        """Other, unpublished revisions whose structure is accepted: ``rev:<id>``."""
        targets: list[dict[str, Any]] = []
        for (other,) in database.execute(
            "SELECT revision_id FROM revisions WHERE revision_id <> ? ORDER BY revision_id",
            [revision_id],
        ).fetchall():
            if other in published:
                continue
            path = self.store.revision_path(other, "structure.records.json")
            if not path.is_file():
                continue
            record = matching.metadata_record(
                self._with_own_identifiers(
                    other, json.loads(path.read_text(encoding="utf-8"))
                ),
                target_id=f"rev:{other}",
            )
            if record is not None:
                targets.append(record)
        return targets

    def _with_own_identifiers(
        self, revision_id: str, structure: dict[str, Any]
    ) -> dict[str, Any]:
        """The structure with ``metadata.identifiers`` filled from the front
        matter of ``normalized.txt`` when the artifact predates that field
        (read-only; the write-once artifact is not touched)."""
        path = self.store.revision_path(revision_id, "normalized.txt")
        text = path.read_text(encoding="utf-8") if path.is_file() else None
        found, _ = own_identifiers_for(structure, text)
        return {**structure, "metadata": {**(structure.get("metadata") or {}), "identifiers": found}}

    def _plan_matching(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        bibliography_task_id: str,
    ) -> str:
        """Score references and the paper itself, write frozen offers and the
        auto/none decisions, and create ``matching:NNNN`` tasks for the review
        band. Returns ``planned`` or ``pending`` (corpus locked)."""
        if (
            database.execute(
                "SELECT 1 FROM match_decisions WHERE revision_id = ? AND direction = 'self'",
                [revision_id],
            ).fetchone()
            is not None
        ):
            return "planned"
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        references = matching.reference_records(catalog)
        own = matching.metadata_record(structure, target_id="self")
        probes = [*references, *([own] if own else [])]
        try:
            corpus_targets, published = self._corpus_targets(probes)
        except (duckdb.IOException, duckdb.ConnectionException) as error:
            _LOG.warning(
                "corpus unavailable for matching of %s: %s", revision_id, error
            )
            database.execute(
                "UPDATE revisions SET status = 'matching_pending' WHERE revision_id = ?",
                [revision_id],
            )
            return "pending"
        index = matching.TargetIndex(
            [*corpus_targets, *self._run_targets(database, revision_id, published)]
        )

        items: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is not None:
            items.append(("self", "self", "self", own))
        items.extend(
            ("forward", ref["reference_id"], ref["handle"], ref)
            for ref in references
        )
        review: list[tuple[str, str, str, dict[str, Any]]] = []
        if own is None:
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, origin, score, signals)
                   VALUES (?, 'self', 'self', 'none', 'auto', 0, CAST('{}' AS JSON))""",
                [revision_id],
            )
        for direction, item_id, handle, record in items:
            result = matching.match_reference(record, index)
            for offer in result["offers"]:
                stored = matching.stored_offer(offer)
                database.execute(
                    """INSERT INTO match_candidates(revision_id, direction,
                           item_id, target_id, score, signals, target, rank)
                       VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?)""",
                    [
                        revision_id,
                        direction,
                        item_id,
                        stored["target_id"],
                        stored["score"],
                        json.dumps(stored["signals"]),
                        json.dumps(
                            {
                                "title": offer["title"],
                                "authors": offer["authors"],
                                "year": offer["year"],
                                "doi": offer["doi"],
                            }
                        ),
                        stored["rank"],
                    ],
                )
            if result["decision"] == "review":
                review.append((direction, item_id, handle, record))
                continue
            best = result["candidates"][0] if result["candidates"] else None
            auto = result["decision"] == "auto" and best is not None
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, target_id, origin, confidence, score, signals)
                   VALUES (?, ?, ?, ?, ?, 'auto', ?, ?, CAST(? AS JSON))""",
                [
                    revision_id,
                    direction,
                    item_id,
                    "match" if auto else "none",
                    best["target_id"] if auto else None,
                    matching.auto_confidence(best["signals"]) if auto else None,
                    result["score"],
                    json.dumps(matching.signal_payload(best) if best else {}),
                ],
            )

        first_stage = 0
        for ordinal in range(0, len(review), matching.MAX_SHARD_REFERENCES):
            first_stage += 1
            shard = review[ordinal : ordinal + matching.MAX_SHARD_REFERENCES]
            stage = f"matching:{first_stage:04d}"
            lines = sorted(
                bounds
                for _, _, _, record in shard
                if (bounds := matching.source_line_bounds(record.get("source_units") or ()))
            )
            ranges: list[dict[str, int]] = []
            for start, end in lines:
                if ranges and start <= ranges[-1]["end"] + 1:
                    ranges[-1]["end"] = max(ranges[-1]["end"], end)
                else:
                    ranges.append({"start": start, "end": end})
            task_id = self._task_id(database)
            database.execute(
                """INSERT INTO tasks(
                       task_id, revision_id, stage, state, dependency_task_id,
                       max_attempts, phase, scope_start, scope_end, scope_ranges,
                       input_artifact, output_artifact, prompt_sha256
                   ) VALUES (
                       ?, ?, ?, 'pending', ?, ?, 'main', ?, ?, CAST(? AS JSON),
                       'normalized.bibliography.txt', 'matches.json', ?
                   )""",
                [
                    task_id,
                    revision_id,
                    stage,
                    bibliography_task_id,
                    _MAX_ATTEMPTS,
                    ranges[0]["start"] if ranges else None,
                    ranges[-1]["end"] if ranges else None,
                    json.dumps(ranges),
                    sha256(self._prompt("matching").encode()),
                ],
            )
            database.execute(
                "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)",
                [run_id, task_id],
            )
            for position, (direction, item_id, handle, _) in enumerate(shard):
                database.execute(
                    """INSERT INTO match_assignments(revision_id, stage,
                           direction, item_id, handle, ordinal)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    [revision_id, stage, direction, item_id, handle, position],
                )
        database.execute(
            "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status = 'matching_pending'",
            [revision_id],
        )
        if not review:
            self._aggregate_matching(database, revision_id)
        return "planned"

    def _plan_pending_matching(
        self, database: Any, run_id: str, *, only_run: bool, force: bool = True
    ) -> None:
        """Plan (or retry) matching for revisions that have no self decision yet:
        ready revisions from before the matching stage and revisions deferred
        because the corpus was locked."""
        rows = database.execute(
            f"""SELECT r.revision_id, r.status FROM revisions r
                WHERE r.status IN ('ready_to_finalize',
                                   'ready_to_finalize_with_warnings',
                                   'matching_pending')
                  AND NOT EXISTS (
                      SELECT 1 FROM match_decisions d
                      WHERE d.revision_id = r.revision_id AND d.direction = 'self')
                  {"AND EXISTS (SELECT 1 FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE t.revision_id = r.revision_id AND rt.run_id = ?)" if only_run else ""}
                ORDER BY r.revision_id""",
            [run_id] if only_run else [],
        ).fetchall()
        for revision_id, status in rows:
            bibliography = database.execute(
                """SELECT task_id FROM tasks
                   WHERE revision_id = ? AND stage = 'bibliography'
                     AND state IN ('accepted', 'accepted_with_warnings')""",
                [revision_id],
            ).fetchone()
            if bibliography is None or not self.store.revision_path(
                revision_id, "bibliography.records.json"
            ).is_file():
                continue
            if status == "matching_pending" and not force:
                last = self._matching_attempts.get(revision_id)
                if (
                    last is not None
                    and time.monotonic() - last < self.matching_retry_seconds
                ):
                    continue
            self._matching_attempts[revision_id] = time.monotonic()
            if status != "matching_pending":
                database.execute(
                    "UPDATE revisions SET status = 'matching_pending' WHERE revision_id = ?",
                    [revision_id],
                )
            self._plan_matching(database, run_id, revision_id, bibliography[0])

    @staticmethod
    def _shard_items(
        database: Any, revision_id: str, stage: str
    ) -> tuple[list[tuple[str, str, str]], dict[str, list[dict[str, Any]]]]:
        """Assigned ``(direction, item_id, handle)`` rows and their frozen offers."""
        assigned = [
            (row[0], row[1], row[2])
            for row in database.execute(
                """SELECT direction, item_id, handle FROM match_assignments
                   WHERE revision_id = ? AND stage = ? ORDER BY ordinal""",
                [revision_id, stage],
            ).fetchall()
        ]
        offers: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            offers[handle] = [
                {
                    "target_id": row[0],
                    "score": row[1],
                    "signals": json.loads(row[2]) if isinstance(row[2], str) else row[2],
                    "target": json.loads(row[3]) if isinstance(row[3], str) else row[3],
                    "rank": row[4],
                }
                for row in database.execute(
                    """SELECT target_id, score, signals, target, rank
                       FROM match_candidates
                       WHERE revision_id = ? AND direction = ? AND item_id = ?
                       ORDER BY rank""",
                    [revision_id, direction, item_id],
                ).fetchall()
            ]
        return assigned, offers

    def _validate_matching(
        self,
        database: Any,
        revision_id: str,
        stage: str,
        content: str,
        *,
        require_coverage: bool = True,
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        assigned, offers = self._shard_items(database, revision_id, stage)
        return matching.accept_match_decisions(
            [{"handle": handle, "reference_id": item_id} for _, item_id, handle in assigned],
            content,
            revision_id,
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
            require_coverage=require_coverage,
        )

    def _degrade_matching(
        self, database: Any, revision_id: str, stage: str, content: str
    ) -> tuple[str, dict[str, Any], dict[str, int]]:
        """Out of attempts: keep every valid worker line; the server decides the
        rest from the stored top score (>= 6.0 match, else no link)."""
        assigned, offers = self._shard_items(database, revision_id, stage)
        decisions, _ = matching.validate_decisions(
            matching.split_decision_lines(content),
            assigned=[handle for _, _, handle in assigned],
            offers=offers,
            require_coverage=False,
        )
        records: list[dict[str, Any]] = []
        lines: list[str] = []
        for _, item_id, handle in assigned:
            decision = decisions.get(handle)
            if decision is not None:
                origin = "worker"
            else:
                kind, target_id = matching.degraded_decision(offers.get(handle, ()))
                best = matching._best_offer(offers.get(handle, ()))
                top = next(
                    (o for o in offers.get(handle, ()) if o["target_id"] == target_id),
                    best,
                )
                decision = {
                    "decision": kind,
                    "target_id": target_id,
                    "confidence": None,
                    "score": float(top.get("score", 0.0)) if top else 0.0,
                    "signals": dict(top.get("signals") or {}) if top else {},
                }
                origin = "degraded"
            records.append(
                {
                    "reference_id": item_id,
                    "handle": handle,
                    "decision": decision["decision"],
                    "target_id": decision["target_id"],
                    "confidence": decision["confidence"],
                    "score": decision["score"],
                    "signals": decision["signals"],
                    "origin": origin,
                }
            )
            lines.append(
                matching.decision_line(
                    handle,
                    decision["decision"],
                    decision["target_id"],
                    decision["confidence"],
                )
            )
        matched = sum(item["decision"] == "match" for item in records)
        result = {
            "document": {
                "revision_id": revision_id,
                "stage": "matching",
                "status": "complete_with_degraded",
            },
            "decisions": records,
        }
        metrics = {
            "assigned_references": len(assigned),
            "match_decisions": len(records),
            "matched": matched,
            "unmatched": len(records) - matched,
        }
        return "".join(f"{line}\n" for line in lines), result, metrics

    @staticmethod
    def _record_match_decisions(
        database: Any, revision_id: str, records: list[dict[str, Any]]
    ) -> None:
        for record in records:
            database.execute(
                """INSERT INTO match_decisions(revision_id, direction, item_id,
                       decision, target_id, origin, confidence, score, signals)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))
                   ON CONFLICT DO NOTHING""",
                [
                    revision_id,
                    "self" if record["handle"] == "self" else "forward",
                    record["reference_id"],
                    record["decision"],
                    record["target_id"],
                    record["origin"],
                    record["confidence"],
                    record["score"],
                    json.dumps(record["signals"]),
                ],
            )

    def _matching_payload(
        self, database: Any, revision_id: str, stage: str
    ) -> dict[str, Any]:
        """``references`` and per-handle ``candidates`` for a ``get_task``."""
        assigned, offers = self._shard_items(database, revision_id, stage)
        catalog = {
            item["reference_id"]: item
            for item in matching.reference_records(
                json.loads(
                    self.store.read_text(revision_id, "bibliography.records.json")
                )
            )
        }
        structure = self._with_own_identifiers(
            revision_id,
            json.loads(self.store.read_text(revision_id, "structure.records.json")),
        )
        own = matching.metadata_record(structure, target_id="self")
        references: list[dict[str, Any]] = []
        candidates: dict[str, list[dict[str, Any]]] = {}
        for direction, item_id, handle in assigned:
            if direction == "self":
                references.append(
                    {
                        "handle": "self",
                        "kind": "this_paper",
                        "title": own["title"] if own else "",
                        "authors": own["authors"] if own else [],
                        "year": own["year"] if own else None,
                        "doi": own["doi"] if own else None,
                        "arxiv": own["arxiv"] if own else None,
                    }
                )
            else:
                record = catalog.get(item_id, {})
                references.append(
                    {
                        "handle": handle,
                        "reference_id": item_id,
                        "printed_text": record.get("printed_text", ""),
                        "fields": record.get("fields", {}),
                        "source_units": record.get("source_units", []),
                    }
                )
            candidates[handle] = [
                {
                    "target_id": offer["target_id"],
                    "rank": offer["rank"],
                    "score": offer["score"],
                    "signals": (offer["signals"] or {}).get("flags", []),
                    "title_sim_band": (offer["signals"] or {}).get("title_sim_band"),
                    "authors_shared": (offer["signals"] or {}).get("authors_shared", []),
                    "year_diff": (offer["signals"] or {}).get("year_diff"),
                    **(offer["target"] or {}),
                }
                for offer in offers[handle]
            ]
        return {"references": references, "candidates": candidates}

    def _aggregate_matching(
        self, database: Any, revision_id: str
    ) -> tuple[bool, dict[str, int] | None]:
        """Write the write-once ``matches.json`` once every item is decided."""
        states = [
            row[0]
            for row in database.execute(
                "SELECT state FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%'",
                [revision_id],
            ).fetchall()
        ]
        if any(state not in {"accepted", "accepted_with_warnings"} for state in states):
            return False, None
        if (
            database.execute(
                """SELECT 1 FROM match_assignments a
                   WHERE a.revision_id = ? AND NOT EXISTS (
                       SELECT 1 FROM match_decisions d
                       WHERE d.revision_id = a.revision_id
                         AND d.direction = a.direction AND d.item_id = a.item_id)""",
                [revision_id],
            ).fetchone()
            is not None
        ):
            return False, None
        rows = database.execute(
            """SELECT direction, item_id, decision, target_id, origin,
                      confidence, score, signals
               FROM match_decisions WHERE revision_id = ?""",
            [revision_id],
        ).fetchall()
        if not any(row[0] == "self" for row in rows):
            return False, None
        catalog = json.loads(
            self.store.read_text(revision_id, "bibliography.records.json")
        )
        order = {
            item["reference_id"]: ordinal
            for ordinal, item in enumerate(catalog["references"])
        }
        handles = {item["reference_id"]: item["handle"] for item in catalog["references"]}
        rows.sort(key=lambda row: (row[0] != "self", order.get(row[1], 0)))
        decisions = [
            {
                "direction": direction,
                "item_id": item_id,
                "handle": "self" if direction == "self" else handles.get(item_id),
                "decision": decision,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
                "signals": json.loads(signals) if isinstance(signals, str) else signals,
            }
            for direction, item_id, decision, target_id, origin, confidence, score, signals in rows
        ]
        forward = [item for item in decisions if item["direction"] == "forward"]
        self_item = next(item for item in decisions if item["direction"] == "self")
        summary = {
            "forward_items": len(forward),
            "matched": sum(item["decision"] == "match" for item in forward),
            "unmatched": sum(item["decision"] == "none" for item in forward),
            "auto": sum(item["origin"] == "auto" for item in forward),
            "worker": sum(item["origin"] == "worker" for item in forward),
            "degraded": sum(item["origin"] == "degraded" for item in forward),
            "probable": sum(
                item["decision"] == "match" and item["confidence"] == "probable"
                for item in forward
            ),
            "self_match": self_item["target_id"] if self_item["decision"] == "match" else None,
        }
        output = {
            "document": {
                "revision_id": revision_id,
                "stage": "matching",
                "status": "complete_with_degraded" if summary["degraded"] or self_item["origin"] == "degraded" else "complete",
            },
            "summary": summary,
            "decisions": decisions,
        }
        self.store.write_once_text(
            revision_id,
            "matches.json",
            json.dumps(output, indent=2, sort_keys=True) + "\n",
        )
        self._complete_revision(database, revision_id)
        return True, {
            "match_decisions": len(decisions),
            "matched": summary["matched"],
            "unmatched": summary["unmatched"],
        }

    def _complete_revision(self, database: Any, revision_id: str) -> bool:
        """Write the manifest and mark the revision ready, but only once the
        context, summary and match artifacts all exist."""
        names = (
            "citations.json",
            "citation_contexts.json",
            "summaries.json",
            "matches.json",
        )
        if not all(self.store.revision_path(revision_id, name).is_file() for name in names):
            return False
        front_matter = database.execute(
            "SELECT state, issues FROM tasks WHERE revision_id = ? AND stage = 'front_matter'",
            [revision_id],
        ).fetchall()
        has_front_matter = bool(front_matter)
        front_matter_artifact = has_front_matter and self.store.revision_path(
            revision_id, "front_matter.records.json"
        ).is_file()
        # An abandoned front_matter task is settled with a warning and no records;
        # it must not hold the revision (finalize falls back to structure names).
        front_matter_settled = any(
            state == "accepted_with_warnings"
            and any(
                item.get("code") == _FRONT_MATTER_NOT_COMPLETED
                for item in (json.loads(issues) if issues else [])
            )
            for state, issues in front_matter
        )
        if has_front_matter and not front_matter_artifact and not front_matter_settled:
            return False
        citation_records, context_output, summary_output, match_output = (
            json.loads(self.store.read_text(revision_id, name)) for name in names
        )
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
        occurrences = citation_records["occurrences"]
        manifest = {
            "revision_id": revision_id,
            "status": status,
            "artifacts": ["citation_contexts", "summaries", "matches"]
            + (["front_matter"] if front_matter_artifact else []),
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
                    "matching",
                    *(["front_matter"] if has_front_matter else []),
                )
            },
            "reference_count": len(citation_records["references"]),
            "citation_occurrence_count": len(occurrences),
            "resolved_occurrence_count": sum(
                item["status"] == "resolved" for item in occurrences
            ),
            "unresolved_occurrence_count": sum(
                item["status"].startswith("unresolved") for item in occurrences
            ),
            "citation_context_count": len(context_output["contexts"]),
            "section_summary_count": len(summary_output["sections"]),
            "matches": match_output["summary"],
            "warning_count": warning_count,
            "issues": [
                {"task_id": task_id, **issue}
                for task_id, value in database.execute(
                    """SELECT task_id, issues FROM tasks
                       WHERE revision_id = ? AND issues IS NOT NULL
                       ORDER BY created_at, task_id""",
                    [revision_id],
                ).fetchall()
                for issue in json.loads(value)
            ],
        }
        text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        path = self.store.revision_path(revision_id, "manifest.json")
        if path.is_file() and "matches" not in json.loads(
            path.read_text(encoding="utf-8")
        ):
            # A manifest written before the matching stage is superseded once;
            # every later write is write-once again.
            temporary = path.with_name(f".{path.name}.tmp")
            temporary.write_text(text, encoding="utf-8")
            os.replace(temporary, path)
        else:
            self.store.write_once_text(revision_id, "manifest.json", text)
        database.execute(
            "UPDATE revisions SET status = ? WHERE revision_id = ?",
            [status, revision_id],
        )
        return True

    @staticmethod
    def _match_review(database: Any, revision_id: str) -> dict[str, Any] | None:
        """Counts by origin/decision, every probable match and the self result."""
        rows = database.execute(
            """SELECT direction, item_id, decision, target_id, origin, confidence, score
               FROM match_decisions WHERE revision_id = ? ORDER BY direction, item_id""",
            [revision_id],
        ).fetchall()
        if not rows:
            return None
        counts: dict[str, int] = {}
        probable: list[dict[str, Any]] = []
        self_match: dict[str, Any] | None = None
        for direction, item_id, decision, target_id, origin, confidence, score in rows:
            key = f"{origin}_{decision}"
            counts[key] = counts.get(key, 0) + 1
            entry = {
                "item_id": item_id,
                "target_id": target_id,
                "origin": origin,
                "confidence": confidence,
                "score": score,
            }
            if direction == "self":
                self_match = {"decision": decision, **entry}
            elif decision == "match" and confidence == "probable":
                probable.append(entry)
        return {
            "counts": counts,
            "probable": probable,
            "self": self_match,
        }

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
            "UPDATE revisions SET status = 'enriching' WHERE revision_id = ? AND status <> 'matching_pending'",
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
            # Accepted content already passed review; its confirmed or
            # server-accepted gaps are recorded as task issues.
            records, _ = self._validate_structured_task(
                revision_id,
                stage,
                content,
                self._decode_ranges(scope_value),
                CONFIRMABLE_CODES,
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
        seen_contexts: set[str] = set()
        contexts = [
            item
            for item in contexts
            if item["occurrence_id"] in occurrence_order
            and item["occurrence_id"] not in seen_contexts
            and not seen_contexts.add(item["occurrence_id"])
        ]
        contexts.sort(key=lambda item: occurrence_order[item["occurrence_id"]])

        structure = json.loads(
            self.store.read_text(revision_id, "structure.records.json")
        )
        section_order = {
            section["section_id"]: ordinal
            for ordinal, section in enumerate(structure["sections"])
            if section.get("role") not in {"references", "bibliography"}
            and section.get("source_units")
        }
        seen_sections: set[str] = set()
        sections = [
            item
            for item in sections
            if item["section_id"] in section_order
            and item["section_id"] not in seen_sections
            and not seen_sections.add(item["section_id"])
        ]
        sections.sort(key=lambda item: section_order[item["section_id"]])

        uncertain_contexts = sum(
            item["confidence"] == "low" or item["uncertainty"] is not None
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
        if paper is None or len(sections) < len(section_order):
            summary_output["document"]["status"] = "incomplete"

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
        self._complete_revision(database, revision_id)
        return True, metrics

    def _reported_concerns(self, database: Any, task_id: str) -> frozenset[str]:
        codes: set[str] = set()
        for (value,) in database.execute(
            "SELECT diagnostics FROM task_submissions WHERE task_id = ?",
            [task_id],
        ).fetchall():
            for item in json.loads(value) if value else []:
                if item.get("code") in CONFIRMABLE_CODES:
                    codes.add(item["code"])
        return frozenset(codes)

    @staticmethod
    def _issues(
        prior: list[dict[str, Any]],
        *,
        stage: str,
        phase: str,
        diagnostics: list[dict[str, Any]],
        resolution: str,
        warnings: list[dict[str, Any]],
        confirmed_by_worker: bool,
    ) -> list[dict[str, Any]]:
        """Merge this acceptance's review items into the task's issue list."""
        found: list[dict[str, Any]] = []
        for item in diagnostics:
            found.append(
                {
                    "code": item.get("code", "unknown"),
                    "units": item.get("units", []),
                    "resolution": resolution,
                }
            )
        for item in warnings:
            if item.get("confirmed"):
                how = (
                    "confirmed_by_worker"
                    if confirmed_by_worker
                    else "accepted_by_server"
                )
            else:
                how = "warning"
            found.append(
                {
                    "code": item.get("code", "unknown"),
                    "units": item.get("units") or item.get("source_units") or [],
                    "resolution": how,
                    **(
                        {"region_id": item["region_id"]}
                        if item.get("region_id")
                        else {}
                    ),
                }
            )
        merged = list(prior)
        keys = {(item["code"], tuple(item.get("units", []))) for item in prior}
        for item in found:
            key = (item["code"], tuple(item["units"]))
            if key in keys:
                continue
            keys.add(key)
            merged.append({"stage": stage, "phase": phase, **item})
        return merged

    def _degrade(
        self,
        revision_id: str,
        kind: str,
        phase: str,
        stage: str,
        content: str,
        working: str,
        ranges: list[dict[str, int]],
        database: Any = None,
    ) -> tuple[tuple[str, dict[str, Any], dict[str, int]] | None, str]:
        """Return the best acceptable result once a task is out of attempts."""
        if kind == "matching":
            result = self._degrade_matching(database, revision_id, stage, content)
            return result, content
        if kind in {"citation_contexts", "summaries"}:
            empty = (
                '{"contexts": []}'
                if kind == "citation_contexts"
                else '{"paper": null}'
                if stage == "summaries:paper"
                else '{"sections": []}'
            )
            for candidate in (content, empty):
                try:
                    records, metrics = self._validate_structured_task(
                        revision_id,
                        stage,
                        candidate,
                        ranges,
                        CONFIRMABLE_CODES,
                    )
                except ProposalValidationError:
                    continue
                return (candidate, records, metrics), candidate
            return None, working

        for candidate in (content if kind == "structure" else working, ""):
            try:
                if kind == "structure":
                    result = accept_structure(
                        self.store.read_text(revision_id, "normalized.txt"),
                        candidate,
                        revision_id,
                        derive_bibliography=True,
                        waived=CONFIRMABLE_CODES,
                        allow_empty=True,
                    )
                else:
                    result = self._validate_task(
                        revision_id,
                        kind,
                        phase,
                        candidate,
                        permissive=True,
                        waived=CONFIRMABLE_CODES,
                    )
            except ProposalValidationError:
                continue
            return result, candidate
        return None, working

    @_traced
    def submit_task(
        self,
        task_id: str,
        content: str,
        claim_token: str,
        confirm: bool = False,
        decline: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._database() as database:
            row = database.execute(
                """SELECT revision_id, stage, attempts, max_attempts, state,
                          claim_token, lease_expires_at, input_artifact, phase,
                          accepted_content, last_error_key, same_error_count,
                          warning_count, scope_ranges, issues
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
                prior_issues,
            ) = row
            kind = self._stage_kind(stage)
            if decline is not None:
                return self._decline_task(
                    database,
                    task_id,
                    revision_id,
                    kind,
                    attempts,
                    maximum,
                    decline,
                )
            attempt = attempts + 1
            decoded_ranges = self._decode_ranges(scope_ranges)
            structured = kind in _STRUCTURED_KINDS
            lines_task = kind == "matching"
            # A worker may confirm only concerns the server already raised.
            waived = (
                self._reported_concerns(database, task_id)
                if confirm
                else frozenset()
            )
            if lines_task:
                working = content
                try:
                    validated = self._validate_matching(
                        database, revision_id, stage, content
                    )
                    diagnostics = []
                except ProposalValidationError as exc:
                    validated = None
                    diagnostics = [
                        item.as_dict() for item in exc.diagnostics
                    ]
            elif structured:
                working = content
                try:
                    structured_records, structured_metrics = (
                        self._validate_structured_task(
                            revision_id,
                            stage,
                            content,
                            decoded_ranges,
                            waived,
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
                    waived,
                )

            fallback = False
            degraded = False
            if diagnostics:
                error_key = self._error_key(diagnostics)
                repeats = (
                    same_error_count + 1
                    if error_key == last_error_key
                    else 1
                )
                fallback = (
                    not structured
                    and not lines_task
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
                            waived=waived,
                        )
                    except ProposalValidationError:
                        validated = None
                    if validated is not None and kind == "structure":
                        working = content
                if validated is None and attempt >= maximum:
                    # Out of attempts: keep the best usable result instead of
                    # stopping the paper, and report what was lost.
                    validated, working = self._degrade(
                        revision_id,
                        kind,
                        phase,
                        stage,
                        content,
                        working,
                        decoded_ranges,
                        database,
                    )
                    degraded = validated is not None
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
                        atomic_structure=kind == "structure",
                        structured=structured,
                        decision_lines=lines_task,
                    )
                    confirmable = bool(diagnostics) and all(
                        item.get("code") in CONFIRMABLE_CODES
                        for item in diagnostics
                    )
                    database.execute(
                        """UPDATE tasks
                           SET attempts = ?, state = ?, accepted_content = ?,
                               last_error_key = ?, same_error_count = ?,
                               claim_token = NULL, claimed_at = NULL,
                               lease_expires_at = NULL, offered_at = NULL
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
                    if kind == "front_matter" and state == "aborted":
                        # Out of attempts: close the authors task without records.
                        state = self._settle_front_matter(database, task_id)
                    return {
                        "outcome": state,
                        "attempt": attempt,
                        "remaining_attempts": maximum - attempt,
                        "accepted_fragment_count": (
                            0
                            if structured or lines_task
                            else len(split_fragments(working))
                        ),
                        "diagnostics": worker_diagnostics,
                        "confirmable": confirmable and state == "retry_required",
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

            assert validated is not None
            marked, records, metrics = validated
            issues = self._issues(
                json.loads(prior_issues) if prior_issues else [],
                stage=kind,
                phase=phase,
                diagnostics=diagnostics if (fallback or degraded) else [],
                resolution="retries_exhausted" if degraded else "server_fallback",
                warnings=records.get("warnings") or [],
                confirmed_by_worker=confirm and not (fallback or degraded),
            )
            warning_count += len(issues) - (
                len(json.loads(prior_issues)) if prior_issues else 0
            )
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
                # Parallel to bibliography; the revision cannot complete before
                # its citation, summary and match workers run, so creating it
                # here is early enough. Listed after the other ready tasks.
                self._create_front_matter_task(
                    database, run_id, revision_id, task_id, marked, records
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
                self._plan_matching(database, run_id, revision_id, task_id)
                if not citation_tasks:
                    self._aggregate_citations(database, revision_id)
                outcome = accepted_state
                artifact = "normalized.bibliography.txt"
                next_action = "report_accepted"
            elif kind == "front_matter":
                self.store.write_once_text(
                    revision_id, "normalized.front_matter.txt", marked
                )
                self.store.write_once_text(
                    revision_id,
                    "front_matter.records.json",
                    json.dumps(records, indent=2, sort_keys=True) + "\n",
                )
                database.execute(
                    """UPDATE tasks
                       SET attempts = ?, state = ?, accepted_at = current_timestamp,
                           accepted_content = ?, warning_count = ?,
                           claim_token = NULL, claimed_at = NULL,
                           lease_expires_at = NULL
                       WHERE task_id = ?""",
                    [attempt, accepted_state, working, warning_count, task_id],
                )
                self._complete_revision(database, revision_id)
                outcome = accepted_state
                artifact = "front_matter.records.json"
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
            elif lines_task:
                self._record_match_decisions(
                    database, revision_id, records["decisions"]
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
                        marked,
                        warning_count,
                        task_id,
                    ],
                )
                aggregated, aggregate_metrics = self._aggregate_matching(
                    database,
                    revision_id,
                )
                if aggregate_metrics is not None:
                    metrics = aggregate_metrics
                outcome = accepted_state
                artifact = "matches.json" if aggregated else None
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

            database.execute(
                "UPDATE tasks SET issues = CAST(? AS JSON) WHERE task_id = ?",
                [json.dumps(issues), task_id],
            )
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
                    0
                    if structured or lines_task
                    else len(split_fragments(working))
                ),
                "warnings": _worker_diagnostics(
                    diagnostics,
                    addressed_units(
                        self.store.read_text(revision_id, input_artifact)
                    ),
                    can_retry=False,
                )
                if fallback or degraded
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

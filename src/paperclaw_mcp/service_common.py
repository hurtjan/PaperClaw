"""Constants and module-level helpers shared by the ingest service modules."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache, wraps
from importlib.resources import files
from inspect import signature
from pathlib import Path
import logging
import secrets
from typing import Any, Callable


from .synthetic import (
    SYNTHETIC_FIXTURE_SHA256,
)
from .task_rules import (
    ValidationError,
)


_LOG = logging.getLogger(__name__)


LOCK_MARKERS = ("Could not set lock", "Conflicting lock")
LOCK_RETRY_GATE_SECONDS = 30  # min age of the newest deferral before the next attempt
LOCK_RETRY_LIMIT = 20  # consecutive lock failures before auto_finalize_failed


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
_IDENTITY_SHARD = 20
_TRUNCATION_MARKER = "...[truncated {} chars]"
_PROTECTED_KEYS = frozenset({"claim_token", "instructions", "rules", "format"})
_PAGED_ASSIGNMENT_RULE = (
    "PAGED ASSIGNMENT: the assignment is too large for one response, so "
    "`assignment` only lists `pages` (each {start_line, end_line, items}). `first_read` "
    "(when present) is already the read of page 1. For every other page call "
    "read_task_lines(task_id, page.start_line, page.end_line, claim_token): the reply "
    "is a `#task` header line, one JSON line with that page's assignment items, then "
    "the paper lines. If the header carries `next=N` the reply was cut at a line "
    "boundary: call read_task_lines again from N up to the same page end_line. "
    "Judge every item of every page, then submit ONE complete JSON object covering "
    "all pages. The paper lines in those replies are optional context."
)
_LEGACY_FORMAT_NOTE = (
    "LEGACY ASSIGNMENT FORMAT (this task predates the table format): the assignment "
    "holds `occurrences` objects (occurrence_id, visible_text, "
    "context{before,current,after}.text, reference_ids, handles) and `references` "
    "objects; use the full `occurrence_id` in your answer. Ignore the description "
    "of tables, `occ`, `ctx` and short ids below."
)
_MAX_ATTEMPTS = 8
_SAME_ERROR_FALLBACK = 2
_CHARS_PER_TOKEN = 3.5
_CONTEXT_MARGIN = 0.15
_SYSTEM_PROMPT_CHARS = 3000
_PEAK_TARGET_TOKENS = 90000  # live peaks run ~15% above the estimate
# What a worker re-emits per source char: citations repeat the lines as markup.
_STAGE_FACTOR = {"citations": 2.5, "summaries": 1.6, "citation_contexts": 1.3}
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


@lru_cache(maxsize=None)
def _prompt_file(name: str) -> str:
    """A prompts/<name>.md package file; cached so task creation under the run-DB lock reads no files."""
    return files("paperclaw_mcp").joinpath("prompts", f"{name}.md").read_text(encoding="utf-8")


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


# offered_at of a running task whose claim was kept after a rejected submission:
# that attempt is already counted, so releasing the claim must not count again.
_ATTEMPT_COUNTED = datetime(1970, 1, 1)


@lru_cache(maxsize=1)
def software_version() -> dict[str, Any]:
    """Package version and, when the code runs from a git checkout, its commit (for provenance)."""
    import subprocess
    from importlib.metadata import PackageNotFoundError, version

    try:
        package = version("paperclaw-mcp")
    except PackageNotFoundError:
        package = None
    commit = None
    try:
        done = subprocess.run(
            ["git", "-C", str(Path(__file__).resolve().parent), "rev-parse", "--short=12", "HEAD"],
            capture_output=True, text=True, timeout=5, check=False,
        )
        commit = done.stdout.strip() or None if done.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        pass
    return {"package": "paperclaw-mcp", "version": package, "commit": commit}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _timestamp(value: datetime | None) -> str | None:
    return value.replace(tzinfo=timezone.utc).isoformat() if value is not None else None


_ID_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"


def _random_id(length: int) -> str:
    return "".join(secrets.choice(_ID_ALPHABET) for _ in range(length))


def _capped(method: Callable[..., Any]) -> Callable[..., Any]:
    """Hard-cap the serialized size of a task-tool response (last-resort safety net)."""

    @wraps(method)
    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        return self._enforce_cap(method(self, *args, **kwargs))

    return call


def _traced(method: Callable[..., Any]) -> Callable[..., Any]:
    method_signature = signature(method)

    @wraps(method)
    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        arguments = dict(method_signature.bind(self, *args, **kwargs).arguments)
        arguments.pop("self")
        targets = self._trace_targets(arguments)
        return self._execute(
            method.__name__, arguments, targets, lambda: method(self, *args, **kwargs)
        )

    return call


_IMPORT_SUFFIXES = frozenset({".pdf", ".md", ".txt", ".tex", ".gz", ".tgz"})
_LATEX_SUFFIXES = frozenset({".tex", ".gz", ".tgz"})
# PDF page count runs in a short child, never in the server process; the default
# child is pdfconvert.py run by file path (the package __init__ imports all of service).
_PDF_PAGES_TIMEOUT = 20.0
_PDF_PAGE_COUNT_SNIPPET = (
    "import sys\n"
    "import pypdfium2\n"
    "document = pypdfium2.PdfDocument(sys.argv[1])\n"
    "with open(sys.argv[2], 'w', encoding='utf-8') as handle:\n"
    "    handle.write(str(len(document)))\n"
    "document.close()\n"
)
_PDF_CONVERT_SCRIPT = Path(__file__).with_name("pdfconvert.py")


def _read_stable(path: Path) -> tuple[bytes, int]:
    """Bytes and mtime_ns of an inbox file; raises when it changed while being read."""
    before = path.stat()
    content = path.read_bytes()
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValidationError(f"source changed while importing: {path.name}")
    return content, after.st_mtime_ns


def _require_fixture(waiver: bool, digest: str, name: str) -> None:
    """A waived run may import nothing but the synthetic fixture."""
    if waiver and digest != SYNTHETIC_FIXTURE_SHA256:
        raise ValidationError(
            "isolation_waiver run refuses to import a file that is not "
            f"the synthetic fixture: {name}"
        )


@dataclass(frozen=True)
class ExtractedPdf:
    """Text extracted from a PDF with the page count and the extractor name and version."""

    text: str
    page_count: int
    extractor: str
    extractor_version: str

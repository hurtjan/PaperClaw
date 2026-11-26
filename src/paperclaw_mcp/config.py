"""Runtime settings: the `Settings` dataclass and the environment it reads.

Layout under the project root (PAPERCLAW_PROJECT_ROOT, chosen by the server): `inbox/`,
`processed/`, `data/` with `data/paperclaw.duckdb` (ingestion database), `data/artifacts/`,
`data/debug/` and `data/corpus.duckdb`, which PAPERCLAW_CORPUS_DATABASE overrides.  Tunables
come from PAPERCLAW_OFFER_SECONDS, _MAX_ATTEMPT_SECONDS, _S2_NOT_FOUND_TTL_DAYS,
_S2_MIN_INTERVAL, _MAX_TASK_PAYLOAD_CHARS, _MAX_PARALLEL_PAGES, _WORKER_CONTEXT_TOKENS,
_AUTO_FINALIZE, _MAX_WORKERS, _WORKER_STALL_SECONDS (the stall base), _WORKER_STALL_PER_LINE,
_WORKER_STALL_MAX and _PDF_TIMEOUT_BASE/_PER_PAGE/_MAX;
`claude_bin` reads PAPERCLAW_CLAUDE_BIN.  The S2 key comes from PAPERCLAW_S2_API_KEY, then
S2_API_KEY, then `s2_api_key` in `<root>/paperclaw.local.yaml`.  `env_value` treats blank
variables as unset.  Values are read when a `Settings` is created; `__post_init__` rejects
out-of-range values.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import os
import shutil
from pathlib import Path


def env_value(name: str, default: str | None = None) -> str | None:
    """Return an environment value, treating unset and blank values the same.

    Host configs may forward optional settings as ``${VAR:-}``, which yields an
    empty string; that must fall back to the default exactly like an unset variable.
    """
    value = os.environ.get(name)
    return default if value is None or not value.strip() else value


LOCAL_SECRETS_FILE = "paperclaw.local.yaml"


def read_local_yaml_value(path: Path, key: str) -> str | None:
    """Return the value of ``key`` from a flat ``name: value`` file, or None.

    Deliberately minimal (no YAML dependency): blank lines and lines starting with
    ``#`` are ignored, whitespace and one pair of surrounding quotes are stripped,
    and a blank value counts as unset. A missing file is None. Never log the value.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition(":")
        if not sep or name.strip() != key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1].strip()
        return value or None
    return None


@dataclass(frozen=True)
class Settings:
    """Immutable project settings: the root directory, its derived paths, and limits read from the environment."""

    root: Path
    debug: bool = False
    task_lease_seconds: int = 300
    # How long a ready task already returned to the coordinator stays unlisted
    # while unclaimed (PAPERCLAW_OFFER_SECONDS; 0 disables the suppression).
    offer_seconds: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_OFFER_SECONDS", "600"))
    )

    # Upper bound on one claim's total lifetime, however often it is renewed
    # (PAPERCLAW_MAX_ATTEMPT_SECONDS).
    max_attempt_seconds: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_MAX_ATTEMPT_SECONDS", "3600"))
    )

    # Days a cached S2 "not found" stays valid while the DOI/title are unchanged
    # (PAPERCLAW_S2_NOT_FOUND_TTL_DAYS).  S2 is used only by the explicit s2_fetch entry points.
    s2_not_found_ttl_days: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_S2_NOT_FOUND_TTL_DAYS", "30"))
    )

    # Minimum seconds between S2 requests (PAPERCLAW_S2_MIN_INTERVAL); S2 standard keys allow ~1 req/s.
    s2_min_interval: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_S2_MIN_INTERVAL", "1.05"))
    )

    # Hard cap on the serialized JSON of every task-tool response
    # (PAPERCLAW_MAX_TASK_PAYLOAD_CHARS); hosts spill larger results to files.
    max_task_payload_chars: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_MAX_TASK_PAYLOAD_CHARS", "45000"))
    )
    # Pages a worker may fetch in parallel in one turn (4 x cap <= 200k chars).
    max_parallel_pages: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_MAX_PARALLEL_PAGES", "4"))
    )
    # Per-worker context budget in tokens used to size shards.
    worker_context_tokens: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_WORKER_CONTEXT_TOKENS", "100000"))
    )

    # Finalize revisions automatically once ready (PAPERCLAW_AUTO_FINALIZE=1).
    auto_finalize: bool = field(
        default_factory=lambda: env_value("PAPERCLAW_AUTO_FINALIZE", "0").strip().lower()
        in {"1", "true", "yes", "on"}
    )

    # Headless worker dispatch by the coordinator server.
    max_workers: int = field(
        default_factory=lambda: int(env_value("PAPERCLAW_MAX_WORKERS", "30"))
    )
    # Kill a worker that showed no progress for this long, in seconds:
    # min(MAX, BASE + PER_LINE * task lines); BASE when the task has no line scope.
    # BASE is PAPERCLAW_WORKER_STALL_BASE, else PAPERCLAW_WORKER_STALL_SECONDS (default 180).
    worker_stall_seconds: float = field(
        default_factory=lambda: float(
            env_value("PAPERCLAW_WORKER_STALL_BASE") or env_value("PAPERCLAW_WORKER_STALL_SECONDS", "180")
        )
    )
    worker_stall_per_line: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_WORKER_STALL_PER_LINE", "0.2"))
    )
    worker_stall_max: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_WORKER_STALL_MAX", "900"))
    )

    # Hard limit on one PDF conversion child, in seconds:
    # min(MAX, BASE + PER_PAGE * pages); BASE * 5 when the page count is unknown.
    pdf_timeout_base: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_PDF_TIMEOUT_BASE", "120"))
    )
    pdf_timeout_per_page: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_PDF_TIMEOUT_PER_PAGE", "5"))
    )
    pdf_timeout_max: float = field(
        default_factory=lambda: float(env_value("PAPERCLAW_PDF_TIMEOUT_MAX", "1800"))
    )

    @property
    def claude_bin(self) -> str | None:
        """Path of the `claude` CLI (PAPERCLAW_CLAUDE_BIN, else PATH), or None."""
        configured = env_value("PAPERCLAW_CLAUDE_BIN")
        if configured:
            return configured if shutil.which(configured) else None
        return shutil.which("claude")

    def __post_init__(self) -> None:
        if self.max_task_payload_chars < 2000:
            raise ValueError("max_task_payload_chars must be at least 2000")
        if self.s2_min_interval < 0:
            raise ValueError("s2_min_interval must not be negative")
        if self.task_lease_seconds <= 0:
            raise ValueError("task_lease_seconds must be positive")
        if self.offer_seconds < 0:
            raise ValueError("offer_seconds must not be negative")
        if self.max_attempt_seconds <= 0:
            raise ValueError("max_attempt_seconds must be positive")
        if self.pdf_timeout_base <= 0 or self.pdf_timeout_max <= 0:
            raise ValueError("pdf timeouts must be positive")
        if self.worker_stall_seconds <= 0 or self.worker_stall_max <= 0:
            raise ValueError("worker stall limits must be positive")
        if self.worker_stall_per_line < 0:
            raise ValueError("worker_stall_per_line must not be negative")
        if self.pdf_timeout_per_page < 0:
            raise ValueError("pdf_timeout_per_page must not be negative")

    @property
    def s2_api_key(self) -> str | None:
        """Semantic Scholar API key: PAPERCLAW_S2_API_KEY, else S2_API_KEY, else
        ``s2_api_key`` in <root>/paperclaw.local.yaml; None runs unauthenticated."""
        return (
            env_value("PAPERCLAW_S2_API_KEY")
            or env_value("S2_API_KEY")
            or read_local_yaml_value(self.root / LOCAL_SECRETS_FILE, "s2_api_key")
        )

    @property
    def inbox(self) -> Path:
        return self.root / "inbox"

    @property
    def processed(self) -> Path:
        return self.root / "processed"

    @property
    def data(self) -> Path:
        return self.root / "data"

    @property
    def artifacts(self) -> Path:
        return self.data / "artifacts"

    @property
    def database(self) -> Path:
        return self.data / "paperclaw.duckdb"

    @property
    def corpus_database(self) -> Path:
        override = env_value("PAPERCLAW_CORPUS_DATABASE")
        return Path(override).expanduser() if override else self.data / "corpus.duckdb"

    @property
    def debug_trace(self) -> Path | None:
        return self.data / "debug" / "trace.jsonl" if self.debug else None

    def run_debug_trace(self, run_id: str) -> Path:
        """Per-run trace file `<data>/debug/<run_id>.jsonl`; a run_id that is not a bare name raises ValueError."""
        if not run_id or Path(run_id).name != run_id or run_id in {".", ".."}:
            raise ValueError("run_id must be a bare identifier")
        return self.data / "debug" / f"{run_id}.jsonl"

    def prepare(self) -> None:
        self.inbox.mkdir(parents=True, exist_ok=True)
        self.artifacts.mkdir(parents=True, exist_ok=True)

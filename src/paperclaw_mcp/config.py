from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path


def env_value(name: str, default: str | None = None) -> str | None:
    """Return an environment value, treating unset and blank values the same.

    Host configs may forward optional settings as ``${VAR:-}``, which yields an
    empty string; that must fall back to the default exactly like an unset variable.
    """
    value = os.environ.get(name)
    return default if value is None or not value.strip() else value


@dataclass(frozen=True)
class Settings:
    root: Path
    debug: bool = False
    task_lease_seconds: int = 900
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

    def __post_init__(self) -> None:
        if self.s2_min_interval < 0:
            raise ValueError("s2_min_interval must not be negative")
        if self.task_lease_seconds <= 0:
            raise ValueError("task_lease_seconds must be positive")
        if self.offer_seconds < 0:
            raise ValueError("offer_seconds must not be negative")
        if self.max_attempt_seconds <= 0:
            raise ValueError("max_attempt_seconds must be positive")

    @property
    def s2_api_key(self) -> str | None:
        """Semantic Scholar API key (PAPERCLAW_S2_API_KEY, else S2_API_KEY); None runs unauthenticated."""
        return env_value("PAPERCLAW_S2_API_KEY") or env_value("S2_API_KEY")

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
        if not run_id or Path(run_id).name != run_id or run_id in {".", ".."}:
            raise ValueError("run_id must be a bare identifier")
        return self.data / "debug" / f"{run_id}.jsonl"

    def prepare(self) -> None:
        self.inbox.mkdir(parents=True, exist_ok=True)
        self.artifacts.mkdir(parents=True, exist_ok=True)

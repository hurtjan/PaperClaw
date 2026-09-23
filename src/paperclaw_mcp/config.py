from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    root: Path
    debug: bool = False
    task_lease_seconds: int = 900

    def __post_init__(self) -> None:
        if self.task_lease_seconds <= 0:
            raise ValueError("task_lease_seconds must be positive")

    @property
    def inbox(self) -> Path:
        return self.root / "inbox"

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
        override = os.environ.get("PAPERCLAW_CORPUS_DATABASE")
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

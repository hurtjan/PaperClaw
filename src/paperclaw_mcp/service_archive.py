"""IngestService part that moves a finished paper out of the ingestion database.

The ingestion database holds the papers that are being worked on.  A paper leaves it in two
steps, and its rows are kept as one file in the paper's own artifact folder
(`<artifacts>/<revision_id>/ingestion_state.json.gz`):

  at finalize   every row of the revision is written to the file (`at_finalize`), then the
                bulky ones are cleared (`ingest_store.slim_finalized_revision`);
  after the run `archive_finished` writes the remaining rows (`at_archive`), deletes them, and
                notes the revision in the small `archived_revisions` ledger.

A revision is archived once none of its runs is still working and it is published in the
corpus (outcome `published`, or `retired` when the publication was switched back by an undo),
or it is removed, not a paper or superseded.  Revisions that still wait for a decision
stay.  Run rows (`ingest_runs`, policy, run-level reports) stay as well; they are a few rows
per run.  `restore_archived` inserts a revision's rows again from its file.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
from typing import Any

from . import ingest_store
from .database import compact_database
from .service_common import _LOG, software_version
from .task_rules import ValidationError

STATE_FILE = "ingestion_state.json.gz"
_DEAD = {"removed", "not_a_paper", "superseded"}


class ArchiveMixin:
    """IngestService part: per-paper state files, archiving finished papers, compaction."""

    def _state_path(self, revision_id: str):
        return self.store.revision_path(revision_id, STATE_FILE)  # type: ignore[attr-defined]

    def _read_state(self, revision_id: str) -> dict[str, Any] | None:
        path = self._state_path(revision_id)
        if not path.is_file():
            return None
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            return json.load(handle)

    def _write_state(self, revision_id: str, **parts: Any) -> None:
        """Merge the given parts into the revision's state file (atomic replace)."""
        state = self._read_state(revision_id) or {"format": 1, "revision_id": revision_id}
        state.update(parts)
        path = self._state_path(revision_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.tmp")
        with gzip.open(temporary, "wt", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False)
        os.replace(temporary, path)

    def _save_state_at_finalize(self, revision_id: str) -> None:
        """Write every row of the revision to its state file; called before the bulky rows are cleared."""
        with self._database() as database:  # type: ignore[attr-defined]
            dump = ingest_store.revision_state_dump(database, revision_id)
        self._write_state(revision_id, at_finalize=dump, software=software_version())

    def archive_finished(self, compact: bool = True) -> dict[str, Any]:
        """Move every finished paper out of the ingestion database (see the module text) and
        rebuild the file when most of it is free. Returns what was archived, by outcome."""
        with self._database() as database:  # type: ignore[attr-defined]
            candidates = ingest_store.archive_candidates(database)
        live = [rev for rev, status in candidates if status not in _DEAD]
        try:
            published = self._corpus().published_revisions(live)  # type: ignore[attr-defined]
        except Exception as exc:  # the corpus is locked by a writer: published papers wait for the next pass
            _LOG.warning("corpus not readable for archiving: %s", exc)
            published = {}
        outcomes: dict[str, int] = {}
        for revision_id, status in candidates:
            if status in _DEAD:
                outcome = status
            elif revision_id in published:  # 'retired': published, then undone
                outcome = "published" if published[revision_id][1] == "active" else published[revision_id][1]
            else:
                continue
            publication_id = published[revision_id][0] if revision_id in published else None
            self._archive_revision(revision_id, outcome, publication_id)
            outcomes[outcome] = outcomes.get(outcome, 0) + 1
        result: dict[str, Any] = {"archived": outcomes}
        if outcomes:
            with self._database() as database:  # type: ignore[attr-defined]
                ingest_store.delete_stale_rev_matches(database)
        if compact:
            result["file"] = compact_database(self.settings.database)  # type: ignore[attr-defined]
        return result

    def _archive_revision(self, revision_id: str, outcome: str, publication_id: str | None) -> None:
        with self._database() as database:  # type: ignore[attr-defined]
            dump = ingest_store.revision_state_dump(database, revision_id)
        # A pass that was interrupted after the tasks were deleted must not replace the full file.
        if "tasks" in dump or self._read_state(revision_id) is None:
            self._write_state(
                revision_id, at_archive=dump, outcome=outcome, publication_id=publication_id,
                archived_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            )
        source = (dump.get("sources") or {"columns": [], "rows": [[]]})
        fields = dict(zip(source["columns"], source["rows"][0]))
        runs = dump.get("run_tasks")
        run_id = runs["rows"][0][runs["columns"].index("run_id")] if runs else None
        with self._database() as database:  # type: ignore[attr-defined]
            ingest_store.record_archived(
                database, revision_id, run_id, outcome, publication_id,
                fields.get("source_name"), fields.get("sha256"),
            )
            ingest_store.delete_revision_leaves(database, revision_id)
        with self._database() as database:  # type: ignore[attr-defined]
            ingest_store.delete_revision_tasks(database, revision_id)
        with self._database() as database:  # type: ignore[attr-defined]
            source_id = ingest_store.delete_revision_row(database, revision_id)
        if source_id is not None:
            with self._database() as database:  # type: ignore[attr-defined]
                ingest_store.delete_source(database, source_id)

    def _revision_target(self, database: Any, revision_id: str) -> tuple[Any, ...] | None:
        """(target_publication_id,) of a revision in the ingestion database, else None.

        A legacy re-run revision publishes as its target publication.  A revision that
        run_rerun_stage made before it copied the target has none of its own: it inherits the
        target of the revision it supersedes, read from the database or, for a superseded
        revision that was archived, from that revision's state file."""
        row = ingest_store.target_publication_row(database, revision_id)
        if row is None:
            return None
        target, previous = row[0], row[1]
        seen = {revision_id}
        while target is None and previous and previous not in seen:
            seen.add(previous)
            found = ingest_store.target_publication_row(database, previous) or self._archived_target(previous)
            if found is None:
                break
            target, previous = found[0], found[1]
        return (target,)

    def _archived_target(self, revision_id: str) -> tuple[Any, ...] | None:
        """(target_publication_id, supersedes_revision_id) from an archived revision's state file."""
        state = self._read_state(revision_id)
        table = ((state or {}).get("at_archive") or (state or {}).get("at_finalize") or {}).get("revisions")
        if not table or not table.get("rows"):
            return None
        fields = dict(zip(table["columns"], table["rows"][0]))
        return fields.get("target_publication_id"), fields.get("supersedes_revision_id")

    def _archive_quietly(self) -> None:
        """Archive at the start of a run; a failure is logged and never stops the run."""
        try:
            self.archive_finished()
        except Exception as exc:
            _LOG.warning("archiving finished papers failed: %s", exc)

    def restore_archived(self, revision_id: str) -> dict[str, Any]:
        """Insert an archived revision's rows again from its state file, including what finalize
        cleared. Refused when the revision is in the database or has no state file."""
        state = self._read_state(revision_id)
        if state is None or not state.get("at_archive"):
            raise ValidationError(f"no archived state for {revision_id}")
        last, first = state["at_archive"], state.get("at_finalize") or {}
        with self._database() as database:  # type: ignore[attr-defined]
            if ingest_store.revision_status_row(database, revision_id) is not None:
                raise ValidationError(f"{revision_id} is in the ingestion database")
            for dump in (last, first):  # the later state wins; the earlier one adds what was cleared
                for tables in ingest_store.RESTORE_STEPS:
                    ingest_store.revision_state_restore(database, dump, tables)
            ingest_store.restore_cleared_text(database, first)
            ingest_store.forget_archived(database, revision_id)
        return {"revision_id": revision_id, "restored": {t: len(p["rows"]) for t, p in last.items()}}

    def _archived_note(self, database: Any, revision_id: str) -> str | None:
        """One sentence about an archived revision, for errors that would otherwise say 'unknown'."""
        row = ingest_store.archived_row(database, revision_id)
        if row is None:
            return None
        what = {"published": f"published as {row[1]}", "retired": f"published as {row[1]}, then undone"}.get(row[0], row[0])
        return f"revision {revision_id} is archived ({what}); its rows are in {STATE_FILE} in its artifact folder"

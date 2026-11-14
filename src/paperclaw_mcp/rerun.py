"""rerun_stage: re-run one pipeline step of an unfinalized revision.

Nothing is reset in place (tasks are UNIQUE(revision_id, stage), artifacts are
write-once, match_* rows are never deleted).  Instead the revision R1 is cloned
up to the chosen step into a new revision R2 of the same source and R1 is marked
``superseded`` (all its rows and artifacts stay).

Dependency table (verified against service.py; "all" = every stage after it)
---------------------------------------------------------------------------
  structure          -> all (bibliography, front_matter, citations, citation_contexts,
                            summaries, matching)
  front_matter       -> none (authors only; read by finalize, not by any later stage)
  bibliography       -> citations:*, citations aggregate, citation_contexts:*,
                        summaries:*, enrichment aggregate, matching
  citations:N        -> citations aggregate (citations.json), citation_contexts:*,
                        summaries:*, enrichment aggregate.  citation_contexts and
                        summaries are planned from citations.json (and read it), so
                        they are downstream even when only one citations task re-runs.
  citation_contexts:N, summaries:X -> enrichment aggregate only
  matching(:N)       -> none (matching reads only bibliography.records.json and
                        structure.records.json); an exact matching:N re-runs the whole
                        matching stage because its decisions are written per revision.

Seeding: every R1 task outside the re-run set is copied to R2 (accepted ones keep state,
content and attempts; others restart as pending) with a ``seeded_from <R1 task>`` /
``cloned_from`` row in task_submissions, together with the artifacts of the seeded stages.
match_* rows are copied unless matching is in the re-run set.  The first re-run stage is
then planned by the same planner that would have fired on the last upstream accept; later
stages follow from the normal accept hooks.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .artifacts import sha256
from .task_rules import ValidationError

FAMILIES = ("structure", "front_matter", "bibliography", "citations", "enrichment", "matching")
_ACCEPTED = ("accepted", "accepted_with_warnings")
_OPEN = ("pending", "retry_required", "running", "blocked")
_STRUCTURE_FILES = ("normalized.structure.txt", "structure.records.json")
_BIBLIOGRAPHY_FILES = (
    "normalized.bibliography.indexed.txt",
    "bibliography.indexed.records.json",
    "normalized.bibliography.txt",
    "bibliography.records.json",
)
_FRONT_FILES = ("normalized.front_matter.txt", "front_matter.records.json")
_CITATION_AGG_FILES = ("normalized.citations.txt", "citations.json")
_ENRICH_AGG_FILES = ("citation_contexts.json", "summaries.json")
_MATCH_FILES = ("matches.json",)


def _bad(message: str) -> Exception:
    return ValidationError(message)


class RerunMixin:
    """Behaviour of IngestService for re-running one stage of an unfinalized revision as a clone."""

    # ---- superseded helpers used by service.py --------------------------------
    @staticmethod
    def _is_superseded(database: Any, revision_id: str) -> bool:
        row = database.execute(
            "SELECT status FROM revisions WHERE revision_id = ?", [revision_id]
        ).fetchone()
        return row is not None and row[0] == "superseded"

    def _refuse_superseded(self, revision_id: str) -> None:
        with self._database() as database:  # type: ignore[attr-defined]
            row = database.execute(
                """SELECT r.status, (SELECT min(n.revision_id) FROM revisions n
                                     WHERE n.supersedes_revision_id = r.revision_id)
                   FROM revisions r WHERE r.revision_id = ?""",
                [revision_id],
            ).fetchone()
        if row is not None and row[0] == "superseded":
            raise _bad(f"revision superseded by {row[1]}")

    @staticmethod
    def _superseded_view(database: Any, run_id: str) -> list[dict[str, Any]]:
        """Superseded revisions of a run as dicts: revision_id, state, superseded_by, note."""
        rows = database.execute(
            """SELECT DISTINCT r.revision_id, n.revision_id
               FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id
               JOIN revisions r ON r.revision_id = t.revision_id
               LEFT JOIN revisions n ON n.supersedes_revision_id = r.revision_id
               WHERE rt.run_id = ? AND r.status = 'superseded'
               ORDER BY r.revision_id""",
            [run_id],
        ).fetchall()
        notes: dict[str, str] = {}
        for old, new in rows:
            if new is None:
                continue
            comment = database.execute(
                "SELECT comment FROM revision_comments WHERE revision_id = ? AND kind = 'rerun' LIMIT 1",
                [new],
            ).fetchone() if _has_table(database, "revision_comments") else None
            notes[old] = comment[0] if comment else ""
        return [
            {
                "revision_id": old,
                "state": f"superseded by {new}",
                "superseded_by": new,
                "note": notes.get(old, ""),
            }
            for old, new in rows
        ]

    def _revision_finalized(self, revision_id: str) -> bool:
        path = self.settings.corpus_database  # type: ignore[attr-defined]
        if not Path(path).is_file():
            return False
        with self._corpus()._read_connection() as con:  # type: ignore[attr-defined]
            try:
                row = con.execute(
                    "SELECT 1 FROM publication_revisions WHERE revision_id = ?", [revision_id]
                ).fetchone()
            except Exception:  # corpus older than the table: nothing is finalized
                return False
        return row is not None

    # ---- the tool ---------------------------------------------------------------
    def rerun_stage(
        self,
        run_id: str,
        revision_id: str,
        stage: str,
        strong: bool = False,
        note: str = "",
    ) -> dict[str, Any]:
        """Clone an unfinalized revision up to `stage` into a new one and supersede the old one."""
        if self._revision_finalized(revision_id):
            raise _bad(
                "finalized: a re-run needs a new revision of the publication (step 5b path)"
            )
        killed: list[str] = []
        with self._database() as database:  # type: ignore[attr-defined]
            result = self._rerun_locked(database, run_id, revision_id, stage, strong, note, killed)
        dispatcher = getattr(self, "dispatcher", None)
        kill = getattr(dispatcher, "kill_task", None)
        if kill is not None:
            for task_id in killed:
                kill(task_id, "killed_by_session")
        result["killed_tasks"] = killed
        reopen = getattr(self, "_ap_reopen_done", None)
        if reopen is not None and self.ap_policy(run_id) is not None:  # type: ignore[attr-defined]
            reopen(run_id)  # a run that already reported done reports again
        emit = getattr(self, "_ap_emit", None)
        if emit is not None and result.pop("_autopilot", False):
            emit(
                run_id,
                "rerun_started",
                "revision",
                f"{result['new_revision_id']} re-runs {stage} of {revision_id}",
                esc={"revision_id": result["new_revision_id"], "stage": stage},
                wake="none",
            )
        result.pop("_autopilot", None)
        return result

    def _rerun_locked(
        self,
        database: Any,
        run_id: str,
        revision_id: str,
        stage: str,
        strong: bool,
        note: str,
        killed: list[str],
    ) -> dict[str, Any]:
        """Supersede the revision, seed the new one from it and plan its first re-run stage."""
        self._require_run(database, run_id)  # type: ignore[attr-defined]
        row = database.execute(
            """SELECT r.status, r.source_id, r.ingest_id, r.extractor, r.extractor_version,
                      r.page_count, r.source_complete
               FROM revisions r WHERE r.revision_id = ?
                 AND r.revision_id IN (SELECT t.revision_id FROM tasks t
                                       JOIN run_tasks rt ON rt.task_id = t.task_id
                                       WHERE rt.run_id = ?)""",
            [revision_id, run_id],
        ).fetchone()
        if row is None:
            raise _bad("revision is not part of this run")
        status = row[0]
        if status == "superseded":
            raise _bad(self._superseded_message(database, revision_id))
        if status in {"removed", "not_a_paper", "maintenance"}:
            raise _bad(f"revision is {status}; it cannot be re-run")
        if stage.startswith("identity_review"):
            raise _bad("identity_review tasks cannot be re-run")

        tasks = [
            dict(zip(("task_id", "stage", "state"), r))
            for r in database.execute(
                "SELECT task_id, stage, state FROM tasks WHERE revision_id = ? ORDER BY created_at, task_id",
                [revision_id],
            ).fetchall()
        ]
        by_stage = {t["stage"]: t for t in tasks}
        kind_of = self._stage_kind  # type: ignore[attr-defined]

        def kind(t: dict[str, Any]) -> str:
            return kind_of(t["stage"])

        # --- re-run set -------------------------------------------------------
        rerun_kinds: set[str] = set()
        exact: set[str] = set()
        family = stage
        if stage in FAMILIES:
            rerun_kinds = {
                "structure": {"structure", "front_matter", "bibliography", "citations",
                              "citation_contexts", "summaries", "matching"},
                "front_matter": {"front_matter"},
                "bibliography": {"bibliography", "citations", "citation_contexts", "summaries",
                                 "matching"},
                "citations": {"citations", "citation_contexts", "summaries"},
                "enrichment": {"citation_contexts", "summaries"},
                "matching": {"matching"},
            }[stage]
        elif stage in by_stage:
            k = kind_of(stage)
            if k in {"structure", "front_matter", "bibliography"}:
                family = k
                rerun_kinds = {
                    "structure": {"structure", "front_matter", "bibliography",
                                               "citations", "citation_contexts", "summaries",
                                               "matching"},
                    "front_matter": {"front_matter"},
                    "bibliography": {"bibliography", "citations", "citation_contexts",
                                     "summaries", "matching"},
                }[k]
            elif k == "matching":
                family, rerun_kinds = "matching", {"matching"}
            elif k == "citations":
                family = "citations:exact"
                exact = {stage}
                rerun_kinds = {"citation_contexts", "summaries"}
            else:  # citation_contexts / summaries
                family = "enrichment:exact"
                exact = {stage}
        else:
            raise _bad(
                f"unknown stage {stage!r}: use {', '.join(FAMILIES)} or an existing task stage "
                f"({', '.join(sorted(by_stage))})"
            )
        in_set = [
            t for t in tasks if kind(t) in rerun_kinds or t["stage"] in exact
        ]
        if stage in {"front_matter"} and "front_matter" not in by_stage:
            raise _bad("revision has no front_matter task")
        matching_in_set = "matching" in rerun_kinds
        in_set_ids = {t["task_id"] for t in in_set}
        in_kinds = {kind(t) for t in in_set} | rerun_kinds
        cit_agg = bool(
            in_kinds & {"structure", "bibliography", "citations"}
            or family == "enrichment"
        )
        enr_agg = cit_agg or bool(in_kinds & {"citation_contexts", "summaries"})
        structure_in = "structure" in in_kinds
        bib_in = "bibliography" in in_kinds
        front_in = "front_matter" in in_kinds

        def accepted(name: str) -> bool:
            t = by_stage.get(name)
            return t is not None and t["state"] in _ACCEPTED

        # upstream of the planned stage must be accepted
        if family in {"front_matter", "bibliography"} and not accepted("structure"):
            raise _bad("structure is not accepted yet; re-run structure instead")
        if family in {"matching", "citations"} and not accepted("bibliography"):
            raise _bad("bibliography is not accepted yet; re-run bibliography instead")
        if family == "enrichment":
            cits = [t for t in tasks if kind(t) == "citations"]
            if not accepted("bibliography") or any(t["state"] not in _ACCEPTED for t in cits):
                raise _bad("citations are not all accepted yet; re-run citations instead")

        # --- R1: supersede -----------------------------------------------------
        new_revision = self._identifier("rev")  # type: ignore[attr-defined]
        for t in tasks:
            if t["state"] == "running":
                killed.append(t["task_id"])
        for t in tasks:
            if t["state"] in _OPEN:
                database.execute(
                    """UPDATE tasks SET state = 'excluded', claim_token = NULL, claimed_at = NULL,
                       lease_expires_at = NULL WHERE task_id = ?""",
                    [t["task_id"]],
                )
        database.execute(
            "UPDATE revisions SET status = 'superseded' WHERE revision_id = ?", [revision_id]
        )
        database.execute(
            """UPDATE run_escalations SET resolved_at = current_timestamp, resolution = 'superseded',
               note = ? WHERE run_id = ? AND revision_id = ? AND resolved_at IS NULL""",
            [f"superseded by {new_revision}", run_id, revision_id],
        )
        for t in tasks:
            if t["state"] in _OPEN:
                self._record_submission(  # type: ignore[attr-defined]
                    database, t["task_id"], 0, "", f"superseded_by {new_revision}", []
                )

        # --- R2 ------------------------------------------------------------------
        database.execute(
            """INSERT INTO revisions(revision_id, source_id, ingest_id, extractor,
                   extractor_version, page_count, source_complete, status, supersedes_revision_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, 'processing', ?)""",
            [new_revision, row[1], row[2], row[3], row[4], row[5], row[6], revision_id],
        )
        self._add_comment(  # type: ignore[attr-defined]
            database,
            new_revision,
            "rerun",
            f"re-runs {stage} of {revision_id}" + (f": {note}" if note else ""),
        )

        # artifacts
        src = self.store.revision_path(revision_id, "x").parent  # type: ignore[attr-defined]
        skip = {"manifest.json"}
        if structure_in:
            skip |= set(_STRUCTURE_FILES)
        if bib_in:
            skip |= set(_BIBLIOGRAPHY_FILES)
        if front_in:
            skip |= set(_FRONT_FILES)
        if cit_agg:
            skip |= set(_CITATION_AGG_FILES)
        if enr_agg:
            skip |= set(_ENRICH_AGG_FILES)
        if matching_in_set:
            skip |= set(_MATCH_FILES)
        if src.is_dir():
            for path in sorted(src.iterdir()):
                if path.is_file() and not path.name.startswith(".") and path.name not in skip:
                    data = path.read_bytes()
                    if path.suffix == ".json":
                        # records carry their own revision id (document.revision_id)
                        data = data.replace(revision_id.encode(), new_revision.encode())
                    self.store.write_once_bytes(new_revision, path.name, data)  # type: ignore[attr-defined]

        # tasks
        columns = [r[1] for r in database.execute("PRAGMA table_info('tasks')").fetchall()]
        id_map: dict[str, str] = {}
        outside = [t for t in tasks if t["task_id"] not in in_set_ids and t["state"] != "excluded"]
        clone_in_set = [
            t for t in in_set if kind(t) == "structure" or t["stage"] in exact
        ]
        for t in outside + clone_in_set:
            id_map[t["task_id"]] = self._task_id(database)  # type: ignore[attr-defined]
        seeded: list[str] = []
        for t in outside + clone_in_set:
            old = database.execute(
                f"SELECT {', '.join(columns)} FROM tasks WHERE task_id = ?", [t["task_id"]]
            ).fetchone()
            values = dict(zip(columns, old))
            values["task_id"] = id_map[t["task_id"]]
            values["revision_id"] = new_revision
            dep = values.get("dependency_task_id")
            if dep is not None:
                if dep not in id_map:
                    raise _bad(f"cannot clone {t['stage']}: its upstream task is not carried over")
                values["dependency_task_id"] = id_map[dep]
            for name in ("claim_token", "claimed_at", "lease_expires_at", "offered_at"):
                if name in values:
                    values[name] = None
            is_seed = t["state"] in _ACCEPTED and t["task_id"] not in in_set_ids
            if not is_seed:
                values.update(
                    state="pending", attempts=0, accepted_content="", accepted_at=None,
                    last_error_key=None, same_error_count=0, warning_count=0, issues=None,
                )
                if kind(t) == "structure":
                    values["prompt_sha256"] = sha256(self._prompt("structure").encode())  # type: ignore[attr-defined]
            else:
                seeded.append(t["stage"])
            marks = ", ".join(
                "CAST(? AS JSON)" if name in {"scope_ranges", "issues"} else "?" for name in columns
            )
            database.execute(
                f"INSERT INTO tasks({', '.join(columns)}) VALUES ({marks})",
                [
                    v if v is None or name not in {"scope_ranges", "issues"} or isinstance(v, str)
                    else json.dumps(v)
                    for name, v in ((n, values[n]) for n in columns)
                ],
            )
            database.execute(
                "INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)", [run_id, values["task_id"]]
            )
            self._record_submission(  # type: ignore[attr-defined]
                database,
                values["task_id"],
                int(old[columns.index("attempts")] or 0) if is_seed else 0,
                "",
                (f"seeded_from {t['task_id']}" if is_seed else f"cloned_from {t['task_id']}"),
                [],
            )

        # match_* rows
        if not matching_in_set:
            for table in ("match_candidates", "match_decisions", "match_assignments"):
                cols = [r[1] for r in database.execute(f"PRAGMA table_info('{table}')").fetchall()]
                rest = [c for c in cols if c != "revision_id"]
                database.execute(
                    f"INSERT INTO {table}(revision_id, {', '.join(rest)}) "
                    f"SELECT ?, {', '.join(rest)} FROM {table} WHERE revision_id = ?",
                    [new_revision, revision_id],
                )

        # --- plan the first re-run stage --------------------------------------
        new_by_stage = {
            r[1]: r[0]
            for r in database.execute(
                "SELECT task_id, stage FROM tasks WHERE revision_id = ?", [new_revision]
            ).fetchall()
        }
        structure_task = new_by_stage.get("structure")
        if family == "front_matter":
            text = self.store.read_text(new_revision, "normalized.structure.txt")  # type: ignore[attr-defined]
            records = json.loads(self.store.read_text(new_revision, "structure.records.json"))  # type: ignore[attr-defined]
            self._create_front_matter_task(  # type: ignore[attr-defined]
                database, run_id, new_revision, structure_task, text, records
            )
        elif family == "bibliography":
            self._create_bibliography_task(database, run_id, new_revision, structure_task)  # type: ignore[attr-defined]
        elif family == "citations":
            created = self._create_citation_tasks(  # type: ignore[attr-defined]
                database, run_id, new_revision, new_by_stage["bibliography"]
            )
            if not created:
                self._aggregate_citations(database, new_revision)  # type: ignore[attr-defined]
        elif family == "enrichment":
            self._aggregate_citations(database, new_revision)  # type: ignore[attr-defined]
        elif family == "matching":
            self._plan_matching(database, run_id, new_revision, new_by_stage["bibliography"])  # type: ignore[attr-defined]
        # structure / exact stages: the cloned pending row is the entry point.
        self._complete_revision(database, new_revision)  # type: ignore[attr-defined]

        database.execute(
            "UPDATE ingest_runs SET state = 'runnable', finished_at = NULL, updated_at = current_timestamp WHERE run_id = ? AND state = 'completed'",
            [run_id],
        )
        autopilot = (
            database.execute("SELECT 1 FROM run_policy WHERE run_id = ?", [run_id]).fetchone()
            is not None
        )
        strong_applied = False
        if strong and autopilot:
            # The autopilot picks the strong profile for a revision whose latest resolved
            # hold is retry_strong (see AutopilotMixin epochs): record one for R2.
            database.execute(
                """INSERT INTO run_escalations(escalation_id, run_id, scope, revision_id, kind,
                       summary, wake, created_at, resolved_at, resolution, note)
                   VALUES (?, ?, 'revision', ?, 'rerun', ?, 'none', current_timestamp,
                           current_timestamp, 'retry_strong', ?)""",
                [
                    self._identifier("esc"),  # type: ignore[attr-defined]
                    run_id,
                    new_revision,
                    f"re-run of {stage} on the strong profile",
                    note or None,
                ],
            )
            strong_applied = True
        rows = database.execute(
            "SELECT stage, state FROM tasks WHERE revision_id = ?", [new_revision]
        ).fetchall()
        rerun_stages = sorted(s for s, state in rows if state not in _ACCEPTED)
        if matching_in_set and "matching" not in rerun_stages:
            rerun_stages.append("matching")
        return {
            "new_revision_id": new_revision,
            "superseded_revision_id": revision_id,
            "rerun_stages": rerun_stages,
            "seeded_stages": sorted(seeded),
            "strong_applied": strong_applied,
            "_autopilot": autopilot,
        }

    @staticmethod
    def _superseded_message(database: Any, revision_id: str) -> str:
        row = database.execute(
            "SELECT min(revision_id) FROM revisions WHERE supersedes_revision_id = ?",
            [revision_id],
        ).fetchone()
        return f"revision superseded by {row[0] if row else '?'}"


def _has_table(database: Any, name: str) -> bool:
    return (
        database.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = ?", [name]
        ).fetchone()
        is not None
    )

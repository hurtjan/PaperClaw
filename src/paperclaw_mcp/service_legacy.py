"""Step 5b: re-running legacy publications as target revisions."""
from __future__ import annotations

import json
from typing import Any


from .artifacts import sha256
from . import ingest_store
from .corpus import schema_version
from .patch import (
    addressed_view,
)
from .task_rules import (
    ValidationError,
)
from .service_common import (
    _MAX_ATTEMPTS,
)


class LegacyRerunMixin:
    """IngestService part that re-runs legacy publications through the pipeline as target revisions."""

    # ---- step 5b: legacy re-run ------------------------------------------------

    def _legacy_targets(self, publication_ids: list[str] | None) -> tuple[list[str], list[str], list[str]]:
        """(candidates, no_text, missing). Candidates: pubs whose representative is still 'legacy:...' and
        that have a legacy text by the rule of corpus ``_legacy_raw_text`` (own legacy_papers.raw_text,
        else the archive row named by manifest.legacy_text_from, else the archive row with the same id);
        picked in SQL, ordered by id. no_text: wanted legacy pubs without one (only when publication_ids
        is given). missing: wanted ids that are not legacy pubs. Refuses below corpus schema 10."""
        if not self.settings.corpus_database.exists():
            raise ValidationError("no corpus database")
        with self._corpus()._read_connection() as con:
            if schema_version(con) < 10:
                raise ValidationError("legacy re-run needs corpus schema >= 10")
            tables = {r[0] for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_name IN ('legacy_papers', 'legacy_papers_archive')").fetchall()}
            readable = []
            if "legacy_papers" in tables:
                readable.append("EXISTS (SELECT 1 FROM legacy_papers l WHERE l.paper_id = substr(p.publication_id, 12) "
                                "AND l.raw_text IS NOT NULL AND length(trim(l.raw_text)) > 0)")
            if "legacy_papers_archive" in tables:
                readable.append("EXISTS (SELECT 1 FROM legacy_papers_archive a WHERE (a.paper_id = substr(p.publication_id, 12) "
                                "OR a.paper_id = json_extract_string(p.manifest, '$.legacy_text_from')) "
                                "AND a.raw_text IS NOT NULL AND length(trim(a.raw_text)) > 0)")
            base = "FROM publications p WHERE p.representative_revision_id LIKE 'legacy:%' AND p.publication_id LIKE 'legacy_pub_%'"
            cond = " AND (" + " OR ".join(readable) + ")" if readable else " AND false"
            if publication_ids is None:
                rows = con.execute(f"SELECT p.publication_id {base}{cond} ORDER BY 1").fetchall()
                return [r[0] for r in rows], [], []
            wanted = list(dict.fromkeys(publication_ids))  # caller's order, deduplicated
            marks = ",".join("?" * len(wanted))
            legacy = {r[0] for r in con.execute(f"SELECT p.publication_id {base} AND p.publication_id IN ({marks})", wanted).fetchall()}
            readable_ids = {r[0] for r in con.execute(f"SELECT p.publication_id {base}{cond} AND p.publication_id IN ({marks})", wanted).fetchall()}
        return ([p for p in wanted if p in readable_ids], sorted(legacy - readable_ids), sorted(set(wanted) - legacy))

    def _legacy_text(self, publication_id: str) -> str | None:
        from .corpus import _legacy_raw_text

        with self._corpus()._read_connection() as con:
            text = _legacy_raw_text(con, publication_id)
        return text if text and text.strip() else None

    def _target_revision(self, database: Any, publication_id: str, sha: str | None = None) -> str | None:
        """A live target revision of this pub, optionally with this text sha. Not live: removed, not_a_paper,
        recorded 'undone' in the run DB, or 'retired' in the corpus (the corpus decides, whatever the run DB says)."""
        ids = ingest_store.live_target_revision_ids(database, publication_id, sha)
        if not ids:
            return None
        retired: set[str] = set()
        if self.settings.corpus_database.exists():
            with self._corpus()._read_connection() as con:
                if schema_version(con) >= 10:
                    marks = ",".join("?" * len(ids))
                    retired = {r[0] for r in con.execute(
                        f"SELECT revision_id FROM publication_revisions WHERE status = 'retired' AND revision_id IN ({marks})", ids).fetchall()}
        return next((i for i in ids if i not in retired), None)

    def _import_legacy_target(self, publication_id: str, text: str, run_id: str) -> str:
        """Create the run-DB revision (no inbox file) carrying the legacy text, plus its structure task."""
        content = text.encode("utf-8")
        digest = sha256(content)
        with self._database() as database:
            existing = self._target_revision(database, publication_id, digest)
            if existing is not None:
                return existing
        with self._corpus()._read_connection() as con:
            legacy_revision = con.execute(
                "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [publication_id]
            ).fetchone()[0]
        revision_id = self._identifier("rev")
        source_id, ingest_id = self._identifier("src"), run_id
        normalized = addressed_view(self._normalize(text))
        meta = json.dumps({"kind": "legacy_rerun", "publication_id": publication_id, "legacy_revision_id": legacy_revision}, sort_keys=True)
        self.store.write_once_text(revision_id, "raw.txt", text)
        self.store.write_once_text(revision_id, "source.meta.json", meta)
        self.store.write_once_text(revision_id, "normalized.txt", normalized)
        with self._database() as database:
            known = database.execute("SELECT source_id FROM sources WHERE sha256 = ?", [digest]).fetchone()
            if known:
                source_id = known[0]
            else:
                database.execute(
                    "INSERT INTO sources(source_id, sha256, source_name, byte_count) VALUES (?, ?, ?, ?)",
                    [source_id, digest, f"legacy:{publication_id}", len(content)],
                )
            database.execute(
                """INSERT INTO revisions(revision_id, source_id, ingest_id, extractor, extractor_version,
                       page_count, source_complete, status, target_publication_id)
                   VALUES (?, ?, ?, 'legacy_rerun', '1', 0, true, 'processing', ?)""",
                [revision_id, source_id, ingest_id, publication_id],
            )
            task_id = self._task_id(database)
            database.execute(
                """INSERT INTO tasks(task_id, revision_id, stage, state, max_attempts, phase,
                       input_artifact, output_artifact, input_sha256, prompt_sha256)
                   VALUES (?, ?, 'structure', 'pending', ?, 'main',
                           'normalized.txt', 'normalized.structure.txt', ?, ?)""",
                [task_id, revision_id, _MAX_ATTEMPTS, sha256(normalized.encode()), sha256(self._prompt("structure").encode())],
            )
            database.execute("INSERT INTO run_tasks(run_id, task_id) VALUES (?, ?)", [run_id, task_id])
        return revision_id

    def import_legacy_target(self, publication_id: str, run_id: str | None = None) -> str:
        """Import one legacy pub's text as a target-mode revision (idempotent); returns its revision id."""
        candidates, _, _ = self._legacy_targets([publication_id])
        text = self._legacy_text(publication_id) if publication_id in candidates else None
        if not text:
            raise ValidationError(f"{publication_id}: not a legacy publication with readable text")
        if run_id is None:
            run_id = self._identifier("run")
        with self._database() as database:
            database.execute(
                "INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true) ON CONFLICT (run_id) DO NOTHING", [run_id]
            )
        return self._import_legacy_target(publication_id, text, run_id)

    def legacy_rerun(
        self,
        publication_ids: list[str] | None = None,
        limit: int | None = None,
        autopilot: bool = True,
        dispatch: str = "server",
    ) -> dict[str, Any]:
        """Tool: start one run that re-processes legacy publications (all candidates, or the given
        ids, up to limit) as target revisions. Returns run_id, revision_ids and the skipped ones
        with reasons; run_id is None when nothing was chosen."""
        if dispatch not in {"host", "server"}:
            raise ValidationError('dispatch must be "server" or "host"')
        policy = self._ap_policy_arg({"hold_probable_links": False} if autopilot else None, dispatch)
        self._archive_quietly()  # type: ignore[attr-defined]  # papers of finished runs leave the ingestion database first
        candidates, no_text, missing = self._legacy_targets(publication_ids)
        skipped: list[dict[str, str]] = [{"publication_id": p, "reason": "not a legacy publication"} for p in missing]
        skipped += [{"publication_id": p, "reason": "no readable text"} for p in no_text]
        chosen: list[tuple[str, str]] = []
        with self._database() as database:
            for pub in candidates:
                if limit is not None and len(chosen) >= limit:
                    break
                if self._target_revision(database, pub) is not None:
                    skipped.append({"publication_id": pub, "reason": "re-run already in flight"})
                    continue
                text = self._legacy_text(pub)
                if text is None:
                    skipped.append({"publication_id": pub, "reason": "no readable text"})
                else:
                    chosen.append((pub, text))
        if not chosen:
            return {"run_id": None, "revision_ids": [], "skipped": skipped}
        run_id = self._identifier("run")
        with self._database() as database:
            database.execute("INSERT INTO ingest_runs(run_id, scan_complete) VALUES (?, true)", [run_id])
            if policy is not None:
                self.ap_store_policy(database, run_id, policy)
        revisions = [self._import_legacy_target(pub, text, run_id) for pub, text in chosen]
        with self._database() as database:
            self._plan_pending_matching(database, run_id, only_run=False)
        reply: dict[str, Any] = {"run_id": run_id, "revision_ids": revisions, "skipped": skipped}
        if dispatch == "server":
            self.register_server_run(run_id)
            if policy is not None:
                reply = self.ap_reply(reply, run_id)
        else:
            self.set_run_mode(run_id, "host")
            reply["next"] = "host dispatch: ingest_status(run_id) lists ready tasks"
        return reply

    def legacy_rerun_undo(self, publication_ids: list[str]) -> dict[str, Any]:
        """Switch pubs back to their legacy text; the new revision is retired, nothing deleted."""
        results: dict[str, Any] = {}
        for pub in publication_ids:
            try:
                with self._corpus()._read_connection() as con:
                    row = con.execute(
                        "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [pub]
                    ).fetchone()
                if row is None:
                    raise ValidationError("unknown publication")
                revision_id = row[0]
                with self._database() as database:
                    target = database.execute(
                        "SELECT target_publication_id FROM revisions WHERE revision_id = ?", [revision_id]
                    ).fetchone()
                tracked = bool(target)
                if tracked and target[0] != pub:
                    raise ValidationError(f"representative {revision_id} is not a legacy re-run revision")
                if not tracked:  # transplanted from a copy: the run DB never saw it; the corpus row decides
                    with self._corpus()._read_connection() as con:
                        origin = con.execute(
                            "SELECT json_extract_string(provenance, '$.origin') FROM publication_revisions "
                            "WHERE publication_id = ? AND revision_id = ?", [pub, revision_id],
                        ).fetchone()
                    if not origin or origin[0] != "legacy_rerun":
                        raise ValidationError(f"representative {revision_id} is not a legacy re-run revision")
                from .corpus import undo_target_revision

                with self._corpus()._connection() as con:
                    result = undo_target_revision(con, pub, revision_id)
                if not result.get("undone"):
                    results[pub] = {"ok": False, "revision_id": revision_id, "result": result}
                    continue
                if not tracked:
                    results[pub] = {"ok": True, "revision_id": revision_id, "result": result, "run_db": "not tracked"}
                    continue
                with self._database() as database:
                    database.execute("DELETE FROM finalize_outcomes WHERE revision_id = ? AND outcome = 'undone'", [revision_id])
                    database.execute(
                        "INSERT INTO finalize_outcomes(revision_id, outcome, detail) VALUES (?, 'undone', CAST(? AS JSON))",
                        [revision_id, json.dumps({"publication_id": pub})],
                    )
                results[pub] = {"ok": True, "revision_id": revision_id, "result": result}
            except Exception as exc:
                results[pub] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"results": results}

"""Transplant legacy re-run revisions from a COPY corpus into the LIVE corpus (step 5b).

The re-run finalizes target-mode revisions in a copy while live keeps ingesting.  This
module copies every row such a revision wrote (revision-scoped tables, their child
tables, its link batch and links, its ``publication_revisions`` row) into live and
switches the representative, one transaction per publication.  Live never loses rows.
Dry run (``plan_transplant``) writes nothing.

Row sets, taken from ``CorpusStore.finalize_revision`` / ``_commit_links``:
  a. every base table with a ``revision_id`` column (sections, section_summaries,
     document_summaries, bibliography_references, citation_occurrences, citation_contexts,
     publication_texts, publication_lines, link_batches) filtered on the new revision;
  b. children by parent id: section_texts (section_id), occurrence_references
     (occurrence_id), reference_keys (reference_id), reference_links (batch_id of the
     revision's link batch, or reference_id of its references);
  c. the ``publication_revisions`` row (previous_state recomputed from live);
  d. ``CorpusStore._switch_representative`` on live.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .corpus import CorpusStore, _json, assert_link_invariants, schema_version

_SKIP_REV_TABLES = {"publication_revisions", "publication_removals"}


def _tables_with_revision(con: Any, live: str) -> list[str]:
    return [r[0] for r in con.execute(
        "SELECT DISTINCT t.table_name FROM information_schema.tables t JOIN information_schema.columns c "
        "ON c.table_name = t.table_name AND c.table_schema = t.table_schema AND c.table_catalog = t.table_catalog "
        "WHERE t.table_catalog = ? AND t.table_schema = 'main' AND t.table_type = 'BASE TABLE' AND c.column_name = 'revision_id' "
        "ORDER BY t.table_name", [live]).fetchall()]


def _columns(con: Any, schema: str, table: str) -> list[str]:
    return [r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_catalog = ? AND table_schema = 'main' "
        "AND table_name = ? ORDER BY ordinal_position", [schema, table]).fetchall()]


def _live_catalog(con: Any) -> str:
    return con.execute("SELECT current_database()").fetchone()[0]


def _candidates(con: Any, wanted: list[str] | None) -> list[tuple[str, str, Any, Any]]:
    rows = con.execute(
        "SELECT p.publication_id, p.representative_revision_id, CAST(r.previous_state AS VARCHAR), CAST(p.manifest AS VARCHAR) "
        "FROM cp.publications p JOIN cp.publication_revisions r "
        "ON r.publication_id = p.publication_id AND r.revision_id = p.representative_revision_id "
        "WHERE json_extract_string(r.provenance, '$.origin') = 'legacy_rerun' AND r.status = 'active' "
        "ORDER BY p.publication_id").fetchall()
    return [r for r in rows if wanted is None or r[0] in wanted]


def _copy_rows(con: Any, live: str, table: str, where: str, params: list[Any], apply: bool, extra: str = "") -> int:
    cols = [c for c in _columns(con, "cp", table) if c in _columns(con, live, table)]
    if not cols:
        return 0
    names = ", ".join(cols)
    source = f"FROM cp.main.{table} WHERE {where}{extra}"
    if not apply:
        return con.execute(f"SELECT COUNT(*) {source}", params).fetchone()[0]
    before = con.execute(f"SELECT COUNT(*) FROM main.{table}").fetchone()[0]
    con.execute(f"INSERT INTO main.{table} ({names}) SELECT {names} {source}", params)
    return con.execute(f"SELECT COUNT(*) FROM main.{table}").fetchone()[0] - before


def _fix_batch_counts(con: Any, batches: set[str], dropped: list[dict[str, Any]]) -> None:
    """Counts of a batch that lost links must not overstate; untouched batches stay byte-identical."""
    for batch in batches:
        row = con.execute("SELECT CAST(counts AS VARCHAR) FROM main.link_batches WHERE batch_id = ?", [batch]).fetchone()
        if row is None:
            continue
        counts = json.loads(row[0]) if row[0] else {}
        counts["created"] = con.execute("SELECT COUNT(*) FROM main.reference_links WHERE batch_id = ?", [batch]).fetchone()[0]
        for key, column in (("by_method", "method"), ("by_origin", "origin")):
            counts[key] = dict(con.execute(f"SELECT {column}, COUNT(*) FROM main.reference_links WHERE batch_id = ? GROUP BY 1", [batch]).fetchall())
        n = sum(1 for d in dropped if d["batch_id"] == batch)
        if n:
            counts["transplant_dropped"] = n
        con.execute("UPDATE main.link_batches SET counts = CAST(? AS JSON) WHERE batch_id = ?", [_json(counts), batch])


# why a link cannot be inserted into live right now (NULL = it can); the first matching reason wins
_LINK_REASON = (
    "CASE WHEN publication_id NOT IN (SELECT publication_id FROM main.publications) THEN 'target_missing' "
    "WHEN accepted_reference_id IS NOT NULL AND accepted_reference_id IN "
    "(SELECT accepted_reference_id FROM main.reference_links WHERE accepted_reference_id IS NOT NULL) THEN 'duplicate_accepted_reference' "
    "WHEN reference_id NOT IN (SELECT reference_id FROM main.bibliography_references) THEN 'reference_missing' "
    "WHEN batch_id IS NOT NULL AND batch_id NOT IN (SELECT batch_id FROM main.link_batches) THEN 'batch_revision_not_transplanted' "
    "ELSE NULL END")
_DEFERRABLE = {"reference_missing", "batch_revision_not_transplanted"}


def _insert_link(con: Any, live: str, link_id: str) -> None:
    cols = [c for c in _columns(con, "cp", "reference_links") if c in _columns(con, live, "reference_links")]
    names = ", ".join(cols)
    con.execute(f"INSERT INTO main.reference_links ({names}) SELECT {names} FROM cp.main.reference_links WHERE link_id = ?", [link_id])


def _transplant_one(con: Any, live: str, pub: str, rev: str, manifest_text: str, rev_tables: list[str], apply: bool) -> dict[str, Any]:
    """Copy one revision's rows, child rows and links from the copy into live and (when `apply`) switch the
    publication's representative to it. Returns `{"rows": per-table counts, "dropped_links", "deferred"}`."""
    rows: dict[str, int] = {}
    dropped: list[dict[str, Any]] = []
    for table in rev_tables:
        rows[table] = _copy_rows(con, live, table, "revision_id = ?", [rev], apply)
    sec = "section_id IN (SELECT section_id FROM cp.main.sections WHERE revision_id = ?)"
    rows["section_texts"] = _copy_rows(con, live, "section_texts", sec, [rev], apply)
    rows["occurrence_references"] = _copy_rows(
        con, live, "occurrence_references",
        "occurrence_id IN (SELECT occurrence_id FROM cp.main.citation_occurrences WHERE revision_id = ?)", [rev], apply)
    rows["reference_keys"] = _copy_rows(
        con, live, "reference_keys",
        "reference_id IN (SELECT reference_id FROM cp.main.bibliography_references WHERE revision_id = ?)", [rev], apply,
        extra=" AND reference_id NOT IN (SELECT reference_id FROM main.reference_keys)")
    # links: of the revision's batch(es) or of its own references.  Rows needing a batch or a
    # reference that is not in live yet (another revision of the set) are deferred to the final pass.
    link_where = ("(batch_id IN (SELECT batch_id FROM cp.main.link_batches WHERE revision_id = ?) "
                  "OR reference_id IN (SELECT reference_id FROM cp.main.bibliography_references WHERE revision_id = ?))")
    cand = (f"SELECT link_id, reference_id, publication_id, batch_id, {_LINK_REASON} FROM cp.main.reference_links "
            f"WHERE {link_where} AND link_id NOT IN (SELECT link_id FROM main.reference_links) ORDER BY link_id")
    deferred: list[dict[str, Any]] = []
    carried = 0
    for link_id, reference_id, target, batch_id, reason in con.execute(cand, [rev, rev]).fetchall():
        item = {"link_id": link_id, "reference_id": reference_id, "target": target, "batch_id": batch_id}
        if reason is None:
            _insert_link(con, live, link_id)
            carried += 1
        elif reason in _DEFERRABLE:
            deferred.append(item)
        else:
            dropped.append({**item, "reason": reason})
    rows["reference_links"] = carried
    rows["publication_revisions"] = 1
    if apply:
        _fix_batch_counts(con, {d["batch_id"] for d in dropped if d["batch_id"]}, dropped)
        snapshot = CorpusStore._switch_representative(con, pub, rev, json.loads(manifest_text))
        cols = [c for c in _columns(con, "cp", "publication_revisions") if c in _columns(con, live, "publication_revisions")]
        names = ", ".join(cols)
        con.execute(
            f"INSERT INTO main.publication_revisions ({names}) SELECT {names} FROM cp.main.publication_revisions "
            "WHERE publication_id = ? AND revision_id = ?", [pub, rev])
        con.execute("UPDATE main.publication_revisions SET previous_state = CAST(? AS JSON) WHERE publication_id = ? AND revision_id = ?",
                    [_json(snapshot), pub, rev])
        # keep the copy's timestamps (the equivalence of live and copy then holds exactly)
        con.execute(
            "UPDATE main.publication_revisions SET finalized_at = (SELECT finalized_at FROM cp.main.publication_revisions c "
            "WHERE c.publication_id = main.publication_revisions.publication_id AND c.revision_id = main.publication_revisions.revision_id) "
            "WHERE publication_id = ? AND revision_id IN (?, ?) AND EXISTS (SELECT 1 FROM cp.main.publication_revisions c "
            "WHERE c.publication_id = main.publication_revisions.publication_id AND c.revision_id = main.publication_revisions.revision_id)",
            [pub, rev, snapshot["representative_revision_id"]])
        con.execute(
            "UPDATE main.publications SET finalized_at = (SELECT finalized_at FROM cp.main.publications c WHERE c.publication_id = ?) "
            "WHERE publication_id = ?", [pub, pub])
    return {"rows": rows, "dropped_links": dropped, "deferred": deferred}


def _final_links(con: Any, live: str, pending: dict[str, dict[str, Any]], owners: dict[str, str],
                 report: dict[str, Any], all_dropped: list[dict[str, Any]]) -> None:
    """Final pass, one transaction: carry deferred links whose batch and reference are now in live."""
    touched: set[str] = set()
    con.execute("BEGIN TRANSACTION")
    try:
        dropped_now: list[tuple[str, dict[str, Any]]] = []
        carried = 0
        for link_id, item in pending.items():
            if con.execute("SELECT 1 FROM main.reference_links WHERE link_id = ?", [link_id]).fetchone():
                continue  # carried by the pass of the other revision involved
            reason = con.execute(f"SELECT {_LINK_REASON} FROM cp.main.reference_links WHERE link_id = ?", [link_id]).fetchone()[0]
            if reason is None:
                _insert_link(con, live, link_id)
                carried += 1
                if item["batch_id"]:
                    touched.add(item["batch_id"])
            else:
                dropped_now.append((owners[link_id], {**item, "reason": reason}))
        all_dropped.extend(d for _, d in dropped_now)
        touched.update(d["batch_id"] for d in all_dropped if d["batch_id"])
        _fix_batch_counts(con, touched, all_dropped)
        assert_link_invariants(con)
        con.execute("COMMIT")
    except Exception as exc:
        con.execute("ROLLBACK")
        report["skipped"]["<final link pass>"] = f"error: {type(exc).__name__}: {exc}"
        return
    report["rows"]["reference_links"] = report["rows"].get("reference_links", 0) + carried
    for pub, d in dropped_now:
        report["dropped_links"].setdefault(pub, []).append(d)


def _missing_links(con: Any, rev: str) -> list[dict[str, Any]]:
    """Links of an already transplanted revision that are not in live yet and may still be carried."""
    link_where = ("(batch_id IN (SELECT batch_id FROM cp.main.link_batches WHERE revision_id = ?) "
                  "OR reference_id IN (SELECT reference_id FROM cp.main.bibliography_references WHERE revision_id = ?))")
    rows = con.execute(
        f"SELECT link_id, reference_id, publication_id, batch_id, {_LINK_REASON} FROM cp.main.reference_links "
        f"WHERE {link_where} AND link_id NOT IN (SELECT link_id FROM main.reference_links) ORDER BY link_id", [rev, rev]).fetchall()
    return [{"link_id": a, "reference_id": b, "target": c, "batch_id": d} for a, b, c, d, reason in rows
            if reason is None or reason in _DEFERRABLE]


def _run(live_con: Any, copy_path: str | Path, publication_ids: list[str] | None, apply: bool = True) -> dict[str, Any]:
    """Transplant every candidate publication from the attached copy into live, one transaction each, then
    carry the deferred links in a final pass. Returns a report: `pubs`, `skipped`, `dropped_links`, `rows`."""
    live = _live_catalog(live_con)
    live_con.execute(f"ATTACH '{Path(copy_path)}' AS cp (READ_ONLY)")
    try:
        if schema_version(live_con) < 10:
            raise ValueError("live corpus must be schema >= 10")
        rev_tables = [t for t in _tables_with_revision(live_con, live) if t not in _SKIP_REV_TABLES]
        report: dict[str, Any] = {"mode": "apply", "pubs": {}, "skipped": {}, "dropped_links": {}, "rows": {}}
        pending: dict[str, dict[str, Any]] = {}
        owners: dict[str, str] = {}
        all_dropped: list[dict[str, Any]] = []
        for pub, rev, previous, manifest in _candidates(live_con, publication_ids):
            live_row = live_con.execute(
                "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [pub]).fetchone()
            if live_row is None:
                report["skipped"][pub] = "publication missing on live"
                continue
            if live_row[0] == rev:
                for item in _missing_links(live_con, rev):  # recover links left by an earlier failed final pass
                    pending.setdefault(item["link_id"], item)
                    owners.setdefault(item["link_id"], pub)
                report["pubs"][pub] = {"status": "already transplanted", "revision_id": rev}
                continue
            if live_con.execute("SELECT 1 FROM main.publication_revisions WHERE publication_id = ? AND revision_id = ?", [pub, rev]).fetchone():
                report["skipped"][pub] = "revision present on live but not representative"
                continue
            expected = json.loads(previous)["representative_revision_id"] if previous else None
            if live_row[0] != expected:
                report["skipped"][pub] = "live changed"
                continue
            live_con.execute("BEGIN TRANSACTION")
            try:
                one = _transplant_one(live_con, live, pub, rev, manifest, rev_tables, True)
                assert_link_invariants(live_con)
                live_con.execute("COMMIT")
            except Exception as exc:
                live_con.execute("ROLLBACK")
                report["skipped"][pub] = f"error: {type(exc).__name__}: {exc}"
                continue
            report["pubs"][pub] = {"status": "transplanted", "revision_id": rev}
            if one["dropped_links"]:
                report["dropped_links"][pub] = one["dropped_links"]
                all_dropped.extend(one["dropped_links"])
            for item in one["deferred"]:
                pending.setdefault(item["link_id"], item)
                owners.setdefault(item["link_id"], pub)
            for table, n in one["rows"].items():
                report["rows"][table] = report["rows"].get(table, 0) + n
        if pending:
            _final_links(live_con, live, pending, owners, report, all_dropped)
        report["live_pubs_absent_from_copy"] = live_con.execute(
            "SELECT COUNT(*) FROM main.publications WHERE publication_id NOT IN (SELECT publication_id FROM cp.main.publications)").fetchone()[0]
        return report
    finally:
        live_con.execute("DETACH cp")


def plan_transplant(live_path: str | Path, copy_path: str | Path, publication_ids: list[str] | None = None) -> dict[str, Any]:
    """Exact dry run: runs the real apply path on a temporary copy of the live file and reports that.

    Path-only: live is never opened or written (no checkpoint).  A ``<live>.wal`` is copied alongside so
    unreplayed writes are included; the temporary copy is deleted afterwards.
    """
    import shutil
    import tempfile

    import duckdb

    live_path = Path(live_path)
    with tempfile.TemporaryDirectory(prefix="transplant_dry_") as tmp:
        scratch = Path(tmp) / "live.duckdb"
        shutil.copy2(live_path, scratch)
        wal = live_path.with_name(live_path.name + ".wal")
        if wal.exists():
            shutil.copy2(wal, scratch.with_name(scratch.name + ".wal"))
        con = duckdb.connect(str(scratch))
        try:
            report = _run(con, copy_path, publication_ids)
        finally:
            con.close()
    report["mode"] = "dry_run"
    for pub in report["pubs"].values():
        if pub["status"] == "transplanted":
            pub["status"] = "would transplant"
    return report


def apply_transplant(live_con: Any, copy_path: str | Path, publication_ids: list[str] | None = None) -> dict[str, Any]:
    """Copy each eligible pub's re-run revision into live (one transaction per pub, then a final link pass)."""
    return _run(live_con, copy_path, publication_ids)

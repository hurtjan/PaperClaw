"""Read-only legacy corpus migration into a new ``CorpusStore`` database."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from pathlib import Path
from typing import Any, Iterable, Mapping

import duckdb

from . import identifiers as ids
from .identifiers import normalize_arxiv, normalize_doi
from .corpus import (
    CorpusStore, _digest, _id, _json, assert_link_invariants, classify_publication_identifiers,
    author_rows_from_names, publication_key_row, reference_key_row, schema_version, write_identifier_rows, write_key_rows,
)


def _tables(connection: Any) -> list[str]:
    return [row[0] for row in connection.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' AND table_type = 'BASE TABLE' ORDER BY table_name").fetchall()]


def _many(connection: Any, sql: str, rows: list[list[Any]], size: int = 2_000) -> None:
    for start in range(0, len(rows), size):
        connection.executemany(sql, rows[start:start + size])


_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _bulk_insert(con: Any, table: str, columns: list[str], rows: list[list[Any]], chunk: int = 500, tail: str = "") -> None:
    """``INSERT INTO table (cols) VALUES (?,…),(?,…)`` per ``chunk`` rows, params flattened.

    DuckDB's ``executemany`` runs row by row, so this is the fast path for bulk writes. The last chunk
    is sized to its remainder. Identifiers come from code and are checked; values are parameters only.
    ``tail`` is a constant SQL suffix (e.g. ``ON CONFLICT ...``).
    """
    for name in [table, *columns]:
        if not _IDENTIFIER_RE.fullmatch(name):
            raise ValueError(f"not a plain SQL identifier: {name!r}")
    head = f"INSERT INTO {table} ({', '.join(columns)}) VALUES "
    row_sql = f"({', '.join('?' for _ in columns)})"
    for start in range(0, len(rows), chunk):
        part = rows[start:start + chunk]
        params = [value for row in part for value in row]
        con.execute(head + ", ".join([row_sql] * len(part)) + (f" {tail}" if tail else ""), params)


def migrate_legacy(*, source_db: Path, target_db: Path, dry_run: bool = True) -> dict[str, Any]:
    """Copy every legacy base-table row and build a non-invented projection.

    ``source_db`` is opened read-only.  ``target_db`` must be a new path for an
    actual migration; dry runs create no database file.
    """
    if not source_db.is_file():
        raise ValueError("legacy source database does not exist")
    if not dry_run and target_db.exists():
        raise ValueError("target database already exists; migration requires a new path")
    source_hash = _digest(source_db)
    source = duckdb.connect(str(source_db), read_only=True)
    try:
        tables = _tables(source)
        counts = {name: source.execute("SELECT COUNT(*) FROM " + name).fetchone()[0] for name in tables}
        report = {"source_db": str(source_db), "source_sha256": source_hash, "tables": counts, "dry_run": dry_run}
        if dry_run:
            return report
        store = CorpusStore(target_db)
        import_id = _id("legacy_import", source_hash)
        with store._connection() as target:
            quoted_source = str(source_db).replace("'", "''")
            target.execute(f"ATTACH '{quoted_source}' AS legacy (READ_ONLY)")
            target.execute("INSERT INTO corpus_imports(import_id, kind, source_path, source_sha256, dry_run, state, report, created_at, completed_at) VALUES (?, 'legacy_duckdb', ?, ?, false, 'running', CAST(? AS JSON), current_timestamp, NULL)", [import_id, str(source_db), source_hash, _json(report)])
            for table in tables:
                description = source.execute("SELECT * FROM " + table + " LIMIT 0").description
                columns = [item[0] for item in description]
                target.execute("INSERT INTO legacy_table_catalog(import_id, table_name, columns_json, row_count) VALUES (?, ?, CAST(? AS JSON), ?)", [import_id, table, _json(columns), counts[table]])
                # Keep a type-preserving, queryable replica.  JSON row copies of
                # the large raw-text table exhaust memory before the transaction
                # can commit; this is a stronger preservation form.
                target.execute(f"CREATE TABLE \"legacy_{table}\" AS SELECT * FROM legacy.\"{table}\"")
            _project_legacy_sql(target, import_id)
            if _digest(source_db) != source_hash:
                raise RuntimeError("legacy source changed during read-only migration")
            target.execute("UPDATE corpus_imports SET state = 'completed', report = CAST(? AS JSON), completed_at = current_timestamp WHERE import_id = ?", [_json(report), import_id])
        return {**report, "import_id": import_id, "target_db": str(target_db), "state": "completed"}
    finally:
        source.close()


def _project_legacy(target: Any, source: Any, import_id: str) -> None:
    provenance = {"kind": "legacy_duckdb", "import_id": import_id, "source_anchors": None}
    papers = source.execute("SELECT paper_id, title, authors, year, type, extraction_meta FROM papers").fetchall()
    publication_ids: set[str] = set()
    publications: list[list[Any]] = []
    revisions: list[list[Any]] = []
    for paper_id, title, authors, year, kind, extraction_meta in papers:
        publication_id = "legacy_pub_" + str(paper_id)
        publication_ids.add(str(paper_id))
        publications.append([publication_id, "legacy:" + str(paper_id), title, _json(authors.split("; ") if authors else []), year, "legacy_" + str(kind or "unknown"), _json({"legacy_extraction_meta": extraction_meta})])
        revisions.append([publication_id, "legacy:" + str(paper_id), import_id, _json(provenance)])
    _many(target, "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, ?, CAST(? AS JSON), current_timestamp, current_timestamp)", publications)
    _many(target, "INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at) VALUES (?, ?, 'legacy_imported', NULL, ?, CAST(? AS JSON), current_timestamp)", revisions)
    references: set[str] = set()
    citations = source.execute("SELECT citing_id, cited_id, marker_num, source, cited_title, section, purpose, quote, explanation FROM citations").fetchall()
    reference_rows: list[list[Any]] = []
    occurrence_rows: list[list[Any]] = []
    link_rows: list[list[Any]] = []
    relationship_rows: list[list[Any]] = []
    context_rows: list[list[Any]] = []
    for ordinal, row in enumerate(citations, 1):
        citing_id, cited_id, marker_num, source_kind, cited_title, section, purpose, quote, explanation = row
        if str(citing_id) not in publication_ids:
            continue
        reference_id = "legacy_ref_" + str(citing_id) + "_" + str(cited_id)
        if reference_id not in references:
            references.add(reference_id)
            reference_rows.append([reference_id, "legacy_pub_" + str(citing_id), "legacy:" + str(cited_id), cited_title, _json({}), _json(provenance), "legacy:" + str(citing_id)])
        occurrence_id = _id("legacy_occ", import_id, str(ordinal), str(citing_id), str(cited_id))
        legacy_payload = {"marker_num": marker_num, "source": source_kind, "section": section, "purpose": purpose, "quote": quote, "explanation": explanation}
        occurrence_rows.append([occurrence_id, "legacy_pub_" + str(citing_id), "legacy:" + str(citing_id), cited_title or "", _json([]), _json({**provenance, "legacy": legacy_payload})])
        link_rows.append([occurrence_id, reference_id, "legacy:" + str(cited_id)])
        if purpose is not None or explanation is not None:
            relationship_rows.append([_id("legacy_rel", occurrence_id), occurrence_id, purpose, explanation, _json({**provenance, "legacy_quote": quote})])
        if quote is not None:
            context_rows.append([occurrence_id, _json({"text": quote, "source_units": None}), _json({**provenance, "legacy_context_field": "quote"}), _json({"status": "legacy_unanchored"}), "legacy:" + str(citing_id)])
    _many(target, "INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES (?, ?, ?, ?, CAST(? AS JSON), NULL, 'legacy_unanchored', CAST(? AS JSON), ?)", reference_rows)
    _many(target, "INSERT INTO citation_occurrences(occurrence_id, publication_id, revision_id, visible_text, source_units, start_offset, end_offset, section_id, resolution_state, provenance) VALUES (?, ?, ?, ?, CAST(? AS JSON), NULL, NULL, NULL, 'legacy_unanchored', CAST(? AS JSON))", occurrence_rows)
    _many(target, "INSERT INTO occurrence_references(occurrence_id, reference_id, handle, resolution_state) VALUES (?, ?, ?, 'legacy_unanchored')", link_rows)
    _many(target, "INSERT INTO citation_relationships(relationship_id, occurrence_id, label, explanation, status, method, provenance) VALUES (?, ?, ?, ?, 'legacy_unverified', 'legacy_import', CAST(? AS JSON))", relationship_rows)
    _many(target, "INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details, revision_id) VALUES (?, NULL, CAST(? AS JSON), NULL, CAST(? AS JSON), CAST(? AS JSON), ?)", context_rows)
    for section_id, paper_id, index, heading, summary, annotated in source.execute("SELECT COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)), paper_id, section_index, heading, summary, annotated_text FROM sections").fetchall():
        if str(paper_id) not in publication_ids:
            continue
        final_id = "legacy_sec_" + str(section_id)
        target.execute("INSERT INTO sections(section_id, publication_id, ordinal, heading, role, source_units, provenance, revision_id) VALUES (?, ?, ?, ?, NULL, NULL, CAST(? AS JSON), ?)", [final_id, "legacy_pub_" + str(paper_id), index or 0, heading, _json(provenance), "legacy:" + str(paper_id)])
        if summary:
            target.execute("INSERT INTO section_summaries(section_id, summary, evidence, status, provenance, revision_id) VALUES (?, ?, CAST(? AS JSON), 'legacy_unanchored', CAST(? AS JSON), ?)", [final_id, summary, _json([]), _json({**provenance, "annotated_text_present": bool(annotated)}), "legacy:" + str(paper_id)])
    table_names = _tables(source)
    for table in ("claims", "keywords", "topics", "methodology", "questions"):
        if table not in table_names:
            continue
        cursor = source.execute("SELECT * FROM " + table)
        columns = [item[0] for item in cursor.description]
        for ordinal, row in enumerate(cursor.fetchall(), 1):
            payload = dict(zip(columns, row, strict=True))
            paper_id = str(payload.get("paper_id", ""))
            if paper_id not in publication_ids:
                continue
            target.execute("INSERT INTO analysis_records(record_id, publication_id, kind, payload, status, provenance) VALUES (?, ?, ?, CAST(? AS JSON), 'legacy_unverified', CAST(? AS JSON))", [_id("legacy_analysis", import_id, table, str(ordinal)), "legacy_pub_" + paper_id, table, _json(payload), _json(provenance)])


def _project_legacy_sql(target: Any, import_id: str) -> None:
    """Build projections with set-based SQL from a read-only attached source."""
    provenance = _json({"kind": "legacy_duckdb", "import_id": import_id, "source_anchors": None})
    target.execute("""INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at)
        SELECT 'legacy_pub_' || paper_id, 'legacy:' || paper_id, title,
               CAST(CASE WHEN authors IS NULL OR authors = '' THEN '[]' ELSE to_json(string_split(authors, '; ')) END AS JSON),
               year, 'legacy_' || COALESCE(type, 'unknown'),
               CAST(json_object('legacy_extraction_meta', extraction_meta) AS JSON), current_timestamp, current_timestamp
        FROM legacy.papers""")
    target.execute("""INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at)
        SELECT 'legacy_pub_' || paper_id, 'legacy:' || paper_id, 'legacy_imported', NULL, ?, CAST(? AS JSON), current_timestamp
        FROM legacy.papers""", [import_id, provenance])
    target.execute("""INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id)
        SELECT 'legacy_ref_' || citing_id || '_' || cited_id, 'legacy_pub_' || citing_id,
               'legacy:' || cited_id, max(cited_title), CAST('{}' AS JSON), NULL,
               'legacy_unanchored', CAST(? AS JSON), 'legacy:' || citing_id
        FROM legacy.citations GROUP BY citing_id, cited_id""", [provenance])
    citation_rows = """WITH rows AS (SELECT *, row_number() OVER (ORDER BY citing_id, cited_id, COALESCE(marker_num, -1), source, COALESCE(section, ''), COALESCE(quote, '')) AS n FROM legacy.citations WHERE citing_id IN (SELECT paper_id FROM legacy.papers)) """
    target.execute(citation_rows + """INSERT INTO citation_occurrences(occurrence_id, publication_id, revision_id, visible_text, source_units, start_offset, end_offset, section_id, resolution_state, provenance)
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_pub_' || citing_id, 'legacy:' || citing_id, COALESCE(cited_title, ''),
               CAST('[]' AS JSON), NULL, NULL, NULL, 'legacy_unanchored',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'source_anchors', NULL,
                   'legacy', json_object('marker_num', marker_num, 'source', source, 'section', section,
                                         'purpose', purpose, 'quote', quote, 'explanation', explanation)) AS JSON)
        FROM rows""", [import_id, import_id])
    target.execute(citation_rows + """INSERT INTO occurrence_references(occurrence_id, reference_id, handle, resolution_state)
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_ref_' || citing_id || '_' || cited_id, 'legacy:' || cited_id, 'legacy_unanchored'
        FROM rows""", [import_id])
    target.execute(citation_rows + """INSERT INTO citation_relationships(relationship_id, occurrence_id, label, explanation, status, method, provenance)
        SELECT 'legacy_rel_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR), purpose, explanation,
               'legacy_unverified', 'legacy_import',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'legacy_quote', quote) AS JSON)
        FROM rows WHERE purpose IS NOT NULL OR explanation IS NOT NULL""", [import_id, import_id, import_id])
    target.execute(citation_rows + """INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details, revision_id)
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR), NULL,
               CAST(json_object('text', quote, 'source_units', NULL) AS JSON), NULL,
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'legacy_context_field', 'quote') AS JSON),
               CAST(json_object('status', 'legacy_unanchored') AS JSON), 'legacy:' || citing_id
        FROM rows WHERE quote IS NOT NULL""", [import_id, import_id])
    target.execute("""INSERT INTO sections(section_id, publication_id, ordinal, heading, role, source_units, provenance, revision_id)
        SELECT 'legacy_sec_' || COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)),
               'legacy_pub_' || paper_id, COALESCE(section_index, 0), heading, NULL, NULL, CAST(? AS JSON), 'legacy:' || paper_id
        FROM legacy.sections WHERE paper_id IN (SELECT paper_id FROM legacy.papers)""", [provenance])
    target.execute("""INSERT INTO section_summaries(section_id, summary, evidence, status, provenance, revision_id)
        SELECT 'legacy_sec_' || COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)), summary,
               CAST('[]' AS JSON), 'legacy_unanchored',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'annotated_text_present', annotated_text IS NOT NULL) AS JSON),
               'legacy:' || paper_id
        FROM legacy.sections WHERE summary IS NOT NULL AND summary <> '' AND paper_id IN (SELECT paper_id FROM legacy.papers)""", [import_id])
    for table in ("claims", "keywords", "topics", "methodology", "questions"):
        target.execute(f"""INSERT INTO analysis_records(record_id, publication_id, kind, payload, status, provenance)
            SELECT 'legacy_analysis_' || ? || '_{table}_' || CAST(row_number() OVER () AS VARCHAR),
                   'legacy_pub_' || paper_id, '{table}', to_json(t), 'legacy_unverified', CAST(? AS JSON)
            FROM legacy.\"{table}\" t WHERE paper_id IN (SELECT paper_id FROM legacy.papers)""", [import_id, provenance])


LEGACY_BATCH_ID = "batch_legacy_import"
_LEGACY_SCHEMES = (("doi", "doi"), ("arxiv", "arxiv_id"), ("s2", "s2_id"), ("pmid", "pubmed_id"), ("pmcid", "pmc_id"))


def _table_names(con: Any) -> set[str]:
    return {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}


def _column_names(con: Any, table: str) -> set[str]:
    return {
        r[0] for r in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]
        ).fetchall()
    }


def _legacy_identifier_rows(con: Any, tables: set[str]) -> tuple[list[tuple[str, str, Any]], dict[str, int]]:
    """``(publication_id, scheme, raw)`` rows from ``legacy_papers`` and archived ids; plus notes."""
    notes = {"archived_ids": 0, "archived_unresolved": 0, "doi_column_arxiv": 0}
    if "legacy_papers" not in tables:
        return [], notes
    rows: list[tuple[str, str, Any]] = []
    for column_scheme, column in _LEGACY_SCHEMES:
        for paper_id, value in con.execute(
            f"SELECT paper_id, {column} FROM legacy_papers WHERE {column} IS NOT NULL ORDER BY paper_id"
        ).fetchall():
            scheme = column_scheme
            if scheme == "doi" and normalize_doi(value) is None and normalize_arxiv(value) is not None:
                scheme = "arxiv"  # an arXiv id stored in the doi column
                notes["doi_column_arxiv"] += 1
            rows.append(("legacy_pub_" + paper_id, scheme, value))
    if "legacy_papers_archive" in tables:
        live = {r[0] for r in con.execute("SELECT paper_id FROM legacy_papers").fetchall()}
        canonical = dict(con.execute(
            "SELECT paper_id, canonical_id FROM legacy_papers_archive WHERE canonical_id IS NOT NULL"
        ).fetchall())
        for archived_id in sorted(canonical):
            target, hops = canonical[archived_id], 0
            while target not in live and target in canonical and hops < 10:
                target, hops = canonical[target], hops + 1
            if target in live:
                rows.append(("legacy_pub_" + target, "legacy_id", archived_id))
                notes["archived_ids"] += 1
            else:
                notes["archived_unresolved"] += 1
    return rows, notes


def backfill_reference_links(corpus_db: Path, *, apply: bool = False) -> dict[str, Any]:
    """Backfill the v2 link layer of ``corpus_db`` from its own legacy tables.

    Writes (only with ``apply``): ``publication_identifiers`` (legacy DOI/arXiv/S2/
    PMID/PMCID plus archived ids as ``legacy_id`` of their canonical paper),
    ``publication_keys`` for every publication, ``reference_keys`` for legacy
    references (title only, from ``printed_text``), accepted ``legacy_import``
    links ``legacy_ref_<citing>_<cited>`` -> ``legacy_pub_<cited>`` and one
    ``link_batches`` row.  Idempotent: existing rows are skipped.  The dry run
    (default) opens the file read-only and reports the same counts.
    """
    store = CorpusStore(corpus_db)
    if apply:
        with store._connection() as con:
            report = _backfill(con, apply=True)
            assert_link_invariants(con)
        return report
    with store._read_connection() as con:
        return _backfill(con, apply=False)


def _backfill(con: Any, *, apply: bool) -> dict[str, Any]:
    tables = _table_names(con)
    v2 = "reference_links" in tables
    report: dict[str, Any] = {"apply": apply, "schema_version": schema_version(con)}
    provenance = {"kind": "legacy_backfill"}

    rows, notes = _legacy_identifier_rows(con, tables)
    report.update(notes)
    if apply:
        result = write_identifier_rows(con, rows, "legacy_import", provenance)
    else:
        insertable, existing, conflicts = classify_publication_identifiers(con if v2 else None, rows)
        result = {"inserted": len(insertable), "existing": existing, "conflicts": conflicts}
        report["identifiers_by_scheme"] = {}
        for _, scheme, _value in insertable:
            report["identifiers_by_scheme"][scheme] = report["identifiers_by_scheme"].get(scheme, 0) + 1
    report["identifiers"] = {"inserted" if apply else "to_insert": result["inserted"], "already_present": result["existing"], "conflicts": result["conflicts"]}
    if apply:
        report["identifiers_by_scheme"] = dict(con.execute("SELECT scheme, COUNT(*) FROM publication_identifiers GROUP BY scheme ORDER BY scheme").fetchall())

    have = {r[0] for r in con.execute("SELECT publication_id FROM publication_keys").fetchall()} if v2 else set()
    pub_rows = [
        publication_key_row(pid, title, json.loads(authors) if authors else [], year)
        for pid, title, authors, year in con.execute("SELECT publication_id, title, authors, year FROM publications ORDER BY publication_id").fetchall()
        if pid not in have
    ]
    have_refs = {r[0] for r in con.execute("SELECT reference_id FROM reference_keys").fetchall()} if v2 else set()
    ref_rows = [
        reference_key_row(rid, pid, {"title": printed})
        for rid, pid, printed in con.execute("SELECT reference_id, publication_id, printed_text FROM bibliography_references WHERE reference_id LIKE 'legacy_ref_%' ORDER BY reference_id").fetchall()
        if rid not in have_refs
    ]
    link_sql = """SELECT r.reference_id AS reference_id, p.publication_id AS target
        FROM bibliography_references r
        JOIN publications p ON p.publication_id = 'legacy_pub_' || substr(r.handle, 8)
        WHERE r.reference_id LIKE 'legacy_ref_%' AND r.handle LIKE 'legacy:%'"""
    if v2:
        link_sql += " AND r.reference_id NOT IN (SELECT reference_id FROM reference_links WHERE status = 'accepted')"
    link_count = con.execute("SELECT COUNT(*) FROM (" + link_sql + ")").fetchone()[0]
    if apply:
        written_pub = write_key_rows(con, "publication_keys", pub_rows)
        written_ref = write_key_rows(con, "reference_keys", ref_rows)
        if link_count:
            con.execute(
                "INSERT INTO link_batches(batch_id, kind, state) VALUES (?, 'legacy_import', 'committed') ON CONFLICT DO NOTHING",
                [LEGACY_BATCH_ID],
            )
            con.execute(
                """INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, status, batch_id, accepted_reference_id)
                   SELECT 'lnk_legacy_' || reference_id, reference_id, target, 'legacy_import', 'legacy_import', 'accepted', ?, reference_id
                   FROM (""" + link_sql + ")",
                [LEGACY_BATCH_ID],
            )
            total = con.execute("SELECT COUNT(*) FROM reference_links WHERE batch_id = ?", [LEGACY_BATCH_ID]).fetchone()[0]
            con.execute("UPDATE link_batches SET counts = CAST(? AS JSON) WHERE batch_id = ?", [_json({"links": total}), LEGACY_BATCH_ID])
        report["publication_keys"] = {"inserted": written_pub}
        report["reference_keys"] = {"inserted": written_ref}
        report["reference_links"] = {"inserted": link_count}
    else:
        report["publication_keys"] = {"to_insert": len(pub_rows)}
        report["reference_keys"] = {"to_insert": len(ref_rows)}
        report["reference_links"] = {"to_insert": link_count}
    return report


def backfill_author_layer(corpus_db: Path, *, apply: bool = False) -> dict[str, Any]:
    """Recompute first-author keys from cleaned names and fill ``publication_authors``.

    Fixes ``publication_keys.first_author`` rows built from raw author strings
    such as ``A Smith 1,2`` (key ``1``), fills ``publication_keys.first_author_alt``
    (an organisation's acronym key, e.g. ``bgr`` for ``... Resources (BGR)``), and
    inserts ``publication_authors`` rows (cleaned and split names, no
    affiliations) for every publication that has none, so migrated and
    pre-front-matter publications are queryable the same way.  A stored key is
    never overwritten with NULL or an empty key: a name that yields no key (e.g.
    ``Regulation (EC) No 1893/2006``) keeps what is stored.  Never touches
    ``publications.authors``.  Idempotent; the dry run (default) opens the file
    read-only and reports the same counts.
    """
    store = CorpusStore(corpus_db)
    if apply:
        with store._connection() as con:
            return _backfill_authors(con, apply=True)
    with store._read_connection() as con:
        return _backfill_authors(con, apply=False)


def _backfill_authors(con: Any, *, apply: bool) -> dict[str, Any]:
    tables = _table_names(con)
    report: dict[str, Any] = {"apply": apply, "schema_version": schema_version(con)}
    publications = [
        (pid, title, json.loads(authors) if isinstance(authors, str) and authors else (authors or []), year)
        for pid, title, authors, year in con.execute(
            "SELECT publication_id, title, authors, year FROM publications ORDER BY publication_id"
        ).fetchall()
    ]
    # A v3 corpus (dry run on a copy) has no first_author_alt column yet: stored alt keys read as NULL.
    alt_column = "first_author_alt" if "first_author_alt" in _column_names(con, "publication_keys") else "NULL"
    current = {
        pid: (first, alt)
        for pid, first, alt in con.execute(
            f"SELECT publication_id, first_author, {alt_column} FROM publication_keys"
        ).fetchall()
    } if "publication_keys" in tables else {}
    fixes: list[tuple[str, str, str | None]] = []
    alt_fills: list[tuple[str, str, str | None]] = []
    updates: dict[str, tuple[str | None, str | None]] = {}
    kept_stored = 0
    for pid, title, authors, year in publications:
        if pid not in current:
            continue
        _, _, _, new_first, _, new_alt = publication_key_row(pid, title, authors, year)
        old_first, old_alt = current[pid]
        if not new_first:
            # Never overwrite a stored key with NULL or an empty key.
            if old_first:
                kept_stored += 1
            continue
        first_change = new_first if new_first != old_first else None
        alt_change = new_alt if new_alt and new_alt != old_alt else None
        if first_change:
            fixes.append((pid, first_change, old_first))
        if alt_change:
            alt_fills.append((pid, alt_change, old_alt))
        if first_change or alt_change:
            updates[pid] = (first_change, alt_change)
    have = (
        {r[0] for r in con.execute("SELECT DISTINCT publication_id FROM publication_authors").fetchall()}
        if "publication_authors" in tables else set()
    )
    author_rows: list[list[Any]] = []
    publications_filled = 0
    for pid, _title, authors, _year in publications:
        if pid in have:
            continue
        rows = author_rows_from_names(pid, authors)
        if rows:
            author_rows.extend(rows)
            publications_filled += 1
    report["first_author_keys"] = {"to_fix" if not apply else "fixed": len(fixes), "examples": [
        {"publication_id": pid, "new": new, "old": old} for pid, new, old in fixes[:5]
    ]}
    report["first_author_alt"] = {"to_fill" if not apply else "filled": len(alt_fills), "examples": [
        {"publication_id": pid, "new": new, "old": old} for pid, new, old in alt_fills[:5]
    ]}
    report["kept_stored_keys"] = kept_stored
    report["publication_authors"] = {
        "publications_to_fill" if not apply else "publications_filled": publications_filled,
        "rows": len(author_rows),
    }
    if apply:
        # COALESCE: a NULL never replaces a stored key, whatever the recomputed value.
        for pid, (first, alt) in updates.items():
            con.execute(
                "UPDATE publication_keys SET first_author = COALESCE(?, first_author), "
                "first_author_alt = COALESCE(?, first_author_alt) WHERE publication_id = ?",
                [first, alt, pid],
            )
        for start in range(0, len(author_rows), 400):
            chunk = author_rows[start:start + 400]
            con.executemany(
                "INSERT INTO publication_authors(publication_id, position, printed_name, family_key, given, initials, orcid, email, affil_keys) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))", chunk
            )
    return report


# --- Legacy carry-over, identity-independent part (plan P2 "11a"). One-off; P7 removes it. ---
# Writes go through CorpusStore's writer connection (flock, one transaction). Nothing here
# depends on which publication an archived alias belongs to (that is 11b).

LEGACY_CARRYOVER_PARTS = ("purpose", "authors", "section_text", "flags", "abstract_venue")
MERGE_LABELS_PATH = Path(__file__).resolve().parents[2] / ".memory" / "legacy-carryover" / "merge_labels.json"
_WRONG_LABELS = ("WRONG", "JUNK")

# Legacy purpose -> corpus enum, as (enum, class). Classes: exact | synonym | uncertain (p0_verify section 2,
# uncertain defaults from the plan). Any value not listed becomes 'other' with class 'unmapped'.
LEGACY_PURPOSE_MAP: dict[str, tuple[str, str]] = {
    "background": ("background", "exact"),
    "tool_software": ("tool_software", "exact"),
    "extension": ("extension", "exact"),
    "supporting_evidence": ("support", "synonym"),
    "methodology": ("method", "synonym"),
    "data_source": ("data", "synonym"),
    "contrasting_evidence": ("contrast_critique", "synonym"),
    "contrast": ("contrast_critique", "synonym"),
    "comparison": ("result_comparison", "uncertain"),
    "motivation": ("background", "uncertain"),
    "related_work": ("background", "uncertain"),
    "application": ("other", "uncertain"),
    "sensitivity": ("other", "uncertain"),
    "future_research": ("other", "uncertain"),
}
_PLACEHOLDER_RE = re.compile(r"^\[Empty section|placeholder for|image placeholder")
_KEY_TAG_RE = re.compile(r"\[key\b[^\]]*\]")
_ELLIPSIS_RE = re.compile(r"[ \t]*\.{3}[ \t]*")
# Prose-label annotation: 2-6 tokens, first a lowercase word of 3+ letters, the rest [a-z0-9-] ("[describes data]", "[method step 1]").
_PROSE_LABEL_RE = re.compile(r"\[[a-z]{3,}(?:[ \t]+[a-z0-9-]+){1,5}\]")
_TRUNCATED_RE = re.compile(r"\[[^\[\]\n]*section\s+truncated[^\[\]\n]*\]", re.IGNORECASE)


def clean_section_text(raw: str) -> str:
    """``clean`` of a legacy annotated text: ``[key …]`` tags and ``...`` joins removed, headers kept."""
    text = _ELLIPSIS_RE.sub(" ", _KEY_TAG_RE.sub(" ", raw))
    text = re.sub(r"[ \t]{2,}", " ", text)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n[ \t]+", "\n", text)
    return text.strip()


def bracket_annotation_count(annotated: str) -> int:
    """Prose-label annotations only (``[describes data]``, ``[identifies gap]``, ``[method step 1]``).

    Not counted: numeric citations, key tags, placeholders, math glyphs (``[epsilon1]``, ``[ i ]``), dates,
    scrape remnants (``[CrossRef]``) and the truncation marker (flagged separately as ``truncated``).
    """
    count = 0
    for match in _PROSE_LABEL_RE.finditer(annotated or ""):
        text = match.group(0)
        if _KEY_TAG_RE.search(text) or _PLACEHOLDER_RE.search(text):
            continue
        count += 1
    return count


def _name_key(printed: Any) -> str:
    """Full-name key: diacritics folded, lower case, punctuation dropped (``Thurner, S.`` -> ``thurner s``)."""
    return " ".join(re.sub(r"[^a-z0-9]+", " ", ids.fold(str(printed)).lower()).split())


def _match_author(printed: Any, family: Any, candidates: list[tuple[str, str, frozenset, str]]) -> tuple[str | None, str | None]:
    """``(legacy_author_id, None)`` for one same-family, same-full-name candidate; else ``(None, reason)``."""
    key = _name_key(printed or "")
    hits = {author_id for author_id, fam, keys, _name in candidates if fam == (family or "") and key in keys}
    if len(hits) == 1:
        return hits.pop(), None
    return None, ("ambiguous_name" if hits else "no_legacy_match")


def _skipped_canonicals(labels: Iterable[Mapping[str, Any]]) -> set[str]:
    """Canonical ids with a WRONG or JUNK alias: their fields may be contaminated, so 11a leaves them alone."""
    return {str(row["canonical_id"]) for row in labels if row.get("label") in _WRONG_LABELS and row.get("canonical_id")}


def _load_merge_labels(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        raise FileNotFoundError(f"merge labels missing (needed to skip contaminated canonicals): {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def _stage(con: Any, name: str, columns: list[str], rows: list[list[Any]]) -> None:
    """Session temp table for a set-based UPDATE/INSERT; the caller drops it."""
    con.execute(f"CREATE TEMP TABLE {name} ({', '.join(columns)})")
    _bulk_insert(con, name, [column.split()[0] for column in columns], rows)


def _carry_import_id(con: Any) -> str | None:
    row = con.execute("SELECT import_id FROM corpus_imports WHERE kind = 'legacy_duckdb' ORDER BY created_at DESC LIMIT 1").fetchone()
    return row[0] if row else None


def _carry_provenance(import_id: str | None, table: str, column: str, key: str) -> dict[str, Any]:
    return {"kind": "legacy_duckdb", "import_id": import_id, "legacy_table": table, "legacy_column": column, "legacy_key": key}


def _carry_purpose(con: Any, *, apply: bool, **_: Any) -> dict[str, Any]:
    """Item 4: legacy_occ_* contexts with a NULL purpose get the mapped enum; the raw label is kept in details."""
    rows = con.execute(
        """SELECT c.occurrence_id, r.label, CAST(c.details AS VARCHAR)
           FROM citation_contexts c
           JOIN citation_relationships r ON r.occurrence_id = c.occurrence_id AND r.relationship_id LIKE 'legacy_rel_%'
           WHERE c.occurrence_id LIKE 'legacy_occ_%' AND c.purpose IS NULL AND r.label IS NOT NULL"""
    ).fetchall()
    null_total = con.execute("SELECT COUNT(*) FROM citation_contexts WHERE occurrence_id LIKE 'legacy_occ_%' AND purpose IS NULL").fetchone()[0]
    mapping: dict[str, dict[str, Any]] = {}
    updates: list[list[Any]] = []
    for occurrence_id, label, details in rows:
        enum, klass = LEGACY_PURPOSE_MAP.get(label, ("other", "unmapped"))
        slot = mapping.setdefault(label, {"enum": enum, "class": klass, "count": 0})
        slot["count"] += 1
        payload = json.loads(details) if details else {}
        payload.update({"legacy_purpose": label, "legacy_purpose_mapping": klass})
        updates.append([occurrence_id, enum, _json(payload)])
    if apply and updates:
        _stage(con, "_lc_purpose", ["occurrence_id VARCHAR", "purpose VARCHAR", "details VARCHAR"], updates)
        con.execute(
            """UPDATE citation_contexts SET purpose = t.purpose, confidence = 'legacy_unverified', details = CAST(t.details AS JSON)
               FROM _lc_purpose t
               WHERE citation_contexts.occurrence_id = t.occurrence_id AND citation_contexts.purpose IS NULL"""
        )
        con.execute("DROP TABLE _lc_purpose")
    return {
        "changed": {"contexts": len(updates)},
        "skipped": {"no_legacy_label_stays_null": null_total - len(updates)},
        "mapping": mapping,
    }


def _carry_authors(con: Any, *, apply: bool, skip: set[str], **_: Any) -> dict[str, Any]:
    """Item 5: legacy_author_id on publication_authors by full name within (publication, family_key).

    Publications without publication_authors rows get them from publications.authors (the same rows
    backfill_author_layer writes, so that backfill then skips them). Publications with no authors at all
    get the names of their legacy paper_authors appended. Excluded canonicals are untouched.
    """
    publications = con.execute(
        "SELECT publication_id, CAST(authors AS VARCHAR) FROM publications WHERE publication_id LIKE 'legacy_pub_%' ORDER BY publication_id"
    ).fetchall()
    existing: dict[str, list[tuple[int, Any, Any, Any]]] = {}
    for pid, position, printed, family, legacy_id in con.execute(
        "SELECT publication_id, position, printed_name, family_key, legacy_author_id FROM publication_authors WHERE publication_id LIKE 'legacy_pub_%' ORDER BY publication_id, position"
    ).fetchall():
        existing.setdefault(pid, []).append((position, printed, family, legacy_id))
    # Legacy links per legacy paper. legacy_authors has 3 author_ids with two rows each; both are candidates.
    candidates: dict[str, list[tuple[str, str, frozenset, str]]] = {}
    for paper_id, author_id, canonical, variants in con.execute(
        """SELECT pa.paper_id, pa.author_id, a.canonical_name, a.name_variants
           FROM legacy_paper_authors pa JOIN legacy_authors a ON a.author_id = pa.author_id"""
    ).fetchall():
        names = [canonical or ""] + [v for v in (variants or "").split("|") if v.strip()]
        keys = frozenset(_name_key(n) for n in names if _name_key(n))
        family = ids.family_key(ids.split_author_name(canonical or "")["family"])
        candidates.setdefault(paper_id, []).append((author_id, family, keys, canonical or ""))

    skip_pubs = {"legacy_pub_" + canonical for canonical in skip}
    skipped: dict[str, int] = {}
    counts = {"publication_authors_inserted": 0, "legacy_author_id_set": 0, "publications_authors_appended": 0}
    new_rows: list[list[Any]] = []
    set_rows: list[list[Any]] = []
    appended: list[list[Any]] = []
    linked: set[str] = set()
    for pid, authors_text in publications:
        paper_id = pid[len("legacy_pub_"):]
        cands = candidates.get(paper_id, [])
        names_json = json.loads(authors_text) if authors_text else []
        names_json = [str(n) for n in names_json if str(n).strip()] if isinstance(names_json, list) else []
        if not cands and not names_json:
            skipped["no_authors_and_no_legacy_links"] = skipped.get("no_authors_and_no_legacy_links", 0) + 1
            continue
        if pid in skip_pubs:
            skipped["excluded_canonical_publications"] = skipped.get("excluded_canonical_publications", 0) + 1
            continue
        linked.update(c[0] for c in cands)
        if pid in existing:
            for position, printed, family, legacy_id in existing[pid]:
                if legacy_id is not None:
                    continue
                match, reason = _match_author(printed, family, cands)
                if match:
                    set_rows.append([pid, position, match])
                else:
                    skipped[reason] = skipped.get(reason, 0) + 1
            continue
        if names_json:
            printed_names = names_json
        else:
            printed_names = list(dict.fromkeys(c[3] for c in cands if c[3]))
            appended.append([pid, _json(printed_names)])
        rows = author_rows_from_names(pid, printed_names)
        if not rows:
            skipped["no_names_after_cleaning"] = skipped.get("no_names_after_cleaning", 0) + 1
            continue
        for row in rows:
            match, reason = _match_author(row[2], row[3], cands)
            if match:
                counts["legacy_author_id_set"] += 1
            else:
                skipped[reason] = skipped.get(reason, 0) + 1
            new_rows.append(row + [match])
        counts["publication_authors_inserted"] += len(rows)
    counts["publications_authors_appended"] = len(appended)
    counts["legacy_author_id_set"] += len(set_rows)

    # Variants: one row per legacy author linked to a processed publication (replica rows are never touched).
    grouped: dict[str, dict[str, Any]] = {}
    for author_id, canonical, kind, variants, paper_count in con.execute(
        "SELECT author_id, canonical_name, type, name_variants, paper_count FROM legacy_authors ORDER BY author_id, canonical_name"
    ).fetchall():
        if author_id not in linked:
            continue
        entry = grouped.setdefault(author_id, {"canonical": canonical, "type": kind, "names": [], "count": 0, "rows": 0})
        entry["rows"] += 1
        entry["names"] = list(dict.fromkeys(entry["names"] + [v for v in (variants or "").split("|") if v]))
        entry["count"] = max(entry["count"], paper_count or 0)
    present = {r[0] for r in con.execute("SELECT legacy_author_id FROM legacy_author_variants").fetchall()}
    variant_rows = [
        [author_id, e["canonical"], e["type"], _json(e["names"]), e["count"]]
        for author_id, e in grouped.items() if author_id not in present
    ]
    duplicates = sum(1 for e in grouped.values() if e["rows"] > 1)

    if apply:
        if new_rows:
            _bulk_insert(
                con, "publication_authors",
                ["publication_id", "position", "printed_name", "family_key", "given", "initials", "orcid", "email", "affil_keys", "legacy_author_id"],
                new_rows,
            )
        if set_rows:
            _stage(con, "_lc_author_ids", ["publication_id VARCHAR", "position INTEGER", "legacy_author_id VARCHAR"], set_rows)
            con.execute(
                """UPDATE publication_authors SET legacy_author_id = t.legacy_author_id
                   FROM _lc_author_ids t
                   WHERE publication_authors.publication_id = t.publication_id AND publication_authors.position = t.position
                     AND publication_authors.legacy_author_id IS NULL"""
            )
            con.execute("DROP TABLE _lc_author_ids")
        for pid, names_text in appended:
            con.execute(
                "UPDATE publications SET authors = CAST(? AS JSON) WHERE publication_id = ? AND (authors IS NULL OR CAST(authors AS VARCHAR) = '[]')",
                [names_text, pid],
            )
        if variant_rows:
            _bulk_insert(
                con, "legacy_author_variants",
                ["legacy_author_id", "canonical_name", "type", "name_variants", "paper_count"],
                variant_rows, tail="ON CONFLICT (legacy_author_id) DO NOTHING",
            )
    counts["legacy_author_variants_inserted"] = len(variant_rows)
    return {"changed": counts, "skipped": skipped, "duplicate_legacy_author_ids": duplicates}


def _legacy_sections(con: Any) -> list[tuple[Any, ...]]:
    """(section_id, publication_id, annotated_text, summary, paper_id, uid, section_index) of live legacy sections."""
    return con.execute(
        """SELECT s.section_id, s.publication_id, ls.annotated_text, ls.summary, ls.paper_id, ls.uid, ls.section_index
           FROM sections s
           JOIN legacy_sections ls
             ON 'legacy_sec_' || COALESCE(ls.uid, ls.paper_id || ':' || CAST(ls.section_index AS VARCHAR)) = s.section_id
           WHERE s.section_id LIKE 'legacy_sec_%' AND s.publication_id = 'legacy_pub_' || ls.paper_id
           ORDER BY s.section_id"""
    ).fetchall()


def _section_key(paper_id: str, uid: Any, index: Any) -> str:
    return uid if uid is not None else f"{paper_id}:{index}"


def _carry_section_text(con: Any, *, apply: bool, import_id: str | None, **_: Any) -> dict[str, Any]:
    """Item 6: annotated_text -> section_texts.raw, cleaned copy in clean. Never touches section_summaries."""
    have = {sid: raw for sid, raw in con.execute("SELECT section_id, raw FROM section_texts").fetchall()}
    rows: list[list[Any]] = []
    skipped: dict[str, int] = {}
    for sid, _pid, annotated, _summary, paper_id, uid, index in _legacy_sections(con):
        if have.get(sid) is not None:
            continue
        if not annotated:
            skipped["no_annotated_text"] = skipped.get("no_annotated_text", 0) + 1
            continue
        provenance = _carry_provenance(import_id, "sections", "annotated_text", _section_key(paper_id, uid, index))
        rows.append([sid, annotated, clean_section_text(annotated), _json(provenance)])
    if apply and rows:
        _stage(con, "_lc_sec_text", ["section_id VARCHAR", "raw VARCHAR", "clean VARCHAR", "provenance VARCHAR"], rows)
        con.execute(
            """INSERT INTO section_texts(section_id, raw, clean, flags, provenance)
               SELECT t.section_id, t.raw, t.clean, NULL, CAST(t.provenance AS JSON) FROM _lc_sec_text t
               ON CONFLICT (section_id) DO UPDATE SET raw = excluded.raw, clean = excluded.clean,
                   provenance = COALESCE(section_texts.provenance, excluded.provenance)"""
        )
        con.execute("DROP TABLE _lc_sec_text")
    return {"changed": {"section_texts": len(rows)}, "skipped": skipped}


def _carry_flags(con: Any, *, apply: bool, import_id: str | None, **_: Any) -> dict[str, Any]:
    """Item 7: placeholder / empty_summary / markup_key_tags into section_texts.flags, plus two presence flags:
    bracket_annotation (prose-label count, only when > 0) and truncated (true when the legacy text carries the
    truncation marker). Fill-only. Raw text is never changed; annotations are flagged, not stripped."""
    have = {sid: flags for sid, flags in con.execute("SELECT section_id, CAST(flags AS VARCHAR) FROM section_texts").fetchall()}
    rows: list[list[Any]] = []
    counts = {"placeholder": 0, "empty_summary": 0, "markup_key_tags": 0, "bracket_annotation": 0, "truncated": 0}
    for sid, _pid, annotated, summary, paper_id, uid, index in _legacy_sections(con):
        if have.get(sid) is not None:
            continue
        flags: dict[str, Any] = {
            "placeholder": bool(_PLACEHOLDER_RE.search(summary or "")),
            "empty_summary": not (summary or "").strip(),
            "markup_key_tags": bool(_KEY_TAG_RE.search(annotated or "")),
        }
        for name, value in flags.items():
            if value:
                counts[name] += 1
        bracket = bracket_annotation_count(annotated or "")
        if bracket:
            flags["bracket_annotation"] = bracket
            counts["bracket_annotation"] += 1
        if _TRUNCATED_RE.search(annotated or ""):
            flags["truncated"] = True
            counts["truncated"] += 1
        provenance = _carry_provenance(import_id, "sections", "summary,annotated_text", _section_key(paper_id, uid, index))
        rows.append([sid, _json(flags), _json(provenance)])
    if apply and rows:
        _stage(con, "_lc_flags", ["section_id VARCHAR", "flags VARCHAR", "provenance VARCHAR"], rows)
        con.execute(
            """INSERT INTO section_texts(section_id, raw, clean, flags, provenance)
               SELECT t.section_id, NULL, NULL, CAST(t.flags AS JSON), CAST(t.provenance AS JSON) FROM _lc_flags t
               ON CONFLICT (section_id) DO UPDATE SET flags = excluded.flags,
                   provenance = COALESCE(section_texts.provenance, excluded.provenance)"""
        )
        con.execute("DROP TABLE _lc_flags")
    return {"changed": {"section_texts_flags": len(rows)}, "flagged": counts}


def _carry_abstract_venue(con: Any, *, apply: bool, skip: set[str], import_id: str | None, **_: Any) -> dict[str, Any]:
    """Item 8: abstract and venue (journal) from the publication's own legacy_papers row. No archive fallback."""
    rows = con.execute(
        """SELECT p.publication_id, CAST(p.manifest AS VARCHAR), p.abstract, p.venue, lp.paper_id, lp.abstract, lp.journal
           FROM publications p JOIN legacy_papers lp ON 'legacy_pub_' || lp.paper_id = p.publication_id
           WHERE p.publication_id LIKE 'legacy_pub_%' ORDER BY p.publication_id"""
    ).fetchall()
    skip_pubs = {"legacy_pub_" + canonical for canonical in skip}
    updates: list[list[Any]] = []
    skipped = {"excluded_canonical_publications": 0}
    counts = {"abstract": 0, "venue": 0}
    for pid, manifest, abstract, venue, paper_id, legacy_abstract, legacy_journal in rows:
        fill_abstract = abstract is None and bool((legacy_abstract or "").strip())
        fill_venue = venue is None and bool((legacy_journal or "").strip())
        if not (fill_abstract or fill_venue):
            continue
        if pid in skip_pubs:
            skipped["excluded_canonical_publications"] += 1
            continue
        payload = json.loads(manifest) if manifest else {}
        fields = payload.get("legacy_fields") or {}
        if fill_abstract:
            fields["abstract"] = _carry_provenance(import_id, "legacy_papers", "abstract", paper_id)
            counts["abstract"] += 1
        if fill_venue:
            fields["venue"] = _carry_provenance(import_id, "legacy_papers", "journal", paper_id)
            counts["venue"] += 1
        payload["legacy_fields"] = fields
        updates.append([pid, legacy_abstract if fill_abstract else None, legacy_journal if fill_venue else None, _json(payload)])
    if apply and updates:
        _stage(con, "_lc_abs", ["publication_id VARCHAR", "abstract VARCHAR", "venue VARCHAR", "manifest VARCHAR"], updates)
        con.execute(
            """UPDATE publications SET abstract = COALESCE(publications.abstract, t.abstract),
                   venue = COALESCE(publications.venue, t.venue), manifest = CAST(t.manifest AS JSON)
               FROM _lc_abs t WHERE publications.publication_id = t.publication_id"""
        )
        con.execute("DROP TABLE _lc_abs")
    return {"changed": {"publications": len(updates), **counts}, "skipped": skipped}


# --- 11b: archive-dependent carry-over. Uses only accepted step-10 identity decisions. One-off; P7 removes it. ---
LEGACY_CARRYOVER_11B_PARTS = ("archive_text", "archive_sections", "archive_analysis", "archive_abstract_venue", "rerun_skipped")
_11B_IMPORT_ID = "legacy_carryover_11b"
_ANALYSIS_TABLES = ("claims", "keywords", "topics", "methodology", "questions")


def _norm_text(value: Any) -> str:
    return " ".join(str(value or "").lower().split())


def _has_table(con: Any, name: str) -> bool:
    return bool(con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [name]).fetchone()[0])


def _archive_mapping(con: Any) -> tuple[dict[str, tuple[str, str]], dict[str, list[str]]]:
    """``({archive_id: (outcome, target_pub)}, {skip_reason: [archive_id]})`` from accepted step-10 decisions."""
    from .identity_review import resolve_publication  # lazy: one-off code, avoids an import cycle

    if not _has_table(con, "legacy_papers_archive") or not _has_table(con, "identity_reviews"):
        return {}, {}
    decisions: dict[str, list[tuple[str, str, str | None]]] = {}
    for a, b, decision, details in con.execute(
        """SELECT a, b, decision, CAST(details AS VARCHAR) FROM identity_reviews
           WHERE status = 'accepted' AND a LIKE 'arch:%' AND (b LIKE 'live:%' OR b LIKE 'pub:%') ORDER BY review_id"""
    ).fetchall():
        decisions.setdefault(a[len("arch:"):], []).append((b, decision, details))
    mapping: dict[str, tuple[str, str]] = {}
    skipped: dict[str, list[str]] = {}
    for (archive_id,) in con.execute("SELECT paper_id FROM legacy_papers_archive ORDER BY paper_id").fetchall():
        rows = decisions.get(archive_id, [])
        kinds = {decision for _b, decision, _d in rows}
        reason: str | None = None
        if not rows:
            reason = "no_decision"
        elif "unsure" in kinds or not kinds <= {"same", "different"}:
            reason = "unsure"
        elif len(kinds) > 1:
            reason = "conflicting"
        elif kinds == {"same"}:
            targets = {resolve_publication(con, b) for b, _dec, _d in rows}
            if None in targets:
                reason = "unresolved_target"
            elif len(targets) > 1:
                reason = "several_targets"
            else:
                mapping[archive_id] = ("same", targets.pop())
        else:
            new_pubs = {(json.loads(d) if d else {}).get("new_pub") for _b, _dec, d in rows}
            if len(new_pubs) != 1 or None in new_pubs:
                reason = "no_new_pub"
            else:
                pub = new_pubs.pop()
                if con.execute("SELECT 1 FROM publications WHERE publication_id = ?", [pub]).fetchone() is None:
                    reason = "new_pub_missing"
                else:
                    mapping[archive_id] = ("different", pub)
        if reason:
            skipped.setdefault(reason, []).append(archive_id)
    return mapping, skipped


def _manifest_update(con: Any, table: str, rows: list[list[Any]]) -> None:
    _stage(con, table, ["publication_id VARCHAR", "manifest VARCHAR"], rows)
    con.execute(f"UPDATE publications SET manifest = CAST(t.manifest AS JSON) FROM {table} t WHERE publications.publication_id = t.publication_id")
    con.execute(f"DROP TABLE {table}")


def _manifests(con: Any) -> dict[str, dict[str, Any]]:
    return {pid: (json.loads(m) if m else {}) for pid, m in con.execute("SELECT publication_id, CAST(manifest AS VARCHAR) FROM publications").fetchall()}


def _carry_archive_text(con: Any, *, apply: bool, mapping: dict, **_: Any) -> dict[str, Any]:
    """Same + canonical without any text: manifest.legacy_text_from = archive id (read path follows it). Different: the read
    path serves legacy_papers_archive.raw_text for legacy_pub_<archive id> directly. Same + canonical with text: replica only."""
    archive_text = {pid: len(raw) for pid, raw in con.execute(
        "SELECT paper_id, raw_text FROM legacy_papers_archive WHERE raw_text IS NOT NULL AND trim(raw_text) <> ''").fetchall()}
    own = {pid for (pid,) in con.execute("SELECT 'legacy_pub_' || paper_id FROM legacy_papers WHERE raw_text IS NOT NULL AND trim(raw_text) <> ''").fetchall()}
    stored = {pid for (pid,) in con.execute("SELECT DISTINCT publication_id FROM publication_texts").fetchall()}
    manifests = _manifests(con)
    by_pub: dict[str, list[str]] = {}
    counts = {"split_off_served_by_read_path": 0}
    unserved: list[str] = []
    for archive_id in sorted(archive_text):
        outcome = mapping.get(archive_id)
        if outcome and outcome[0] == "different":
            if outcome[1] == "legacy_pub_" + archive_id:
                counts["split_off_served_by_read_path"] += 1
            else:
                unserved.append(archive_id)
        elif outcome:
            by_pub.setdefault(outcome[1], []).append(archive_id)
    updates: list[list[Any]] = []
    skipped = {"alternate_kept_in_replica": 0, "already_set": 0, "non_legacy_target": 0}
    alternates: dict[str, list[str]] = {}
    for pub, ids in sorted(by_pub.items()):
        manifest = manifests.get(pub, {})
        if not pub.startswith("legacy_pub_"):
            skipped["non_legacy_target"] += 1
        elif manifest.get("legacy_text_from"):
            skipped["already_set"] += 1
        elif pub in own or pub in stored:
            skipped["alternate_kept_in_replica"] += len(ids)
        else:
            best = max(ids, key=lambda i: (archive_text[i], i))
            if len(ids) > 1:
                alternates[pub] = [i for i in ids if i != best]
            manifest["legacy_text_from"] = best
            fields = manifest.get("legacy_fields") or {}
            fields["text"] = _carry_provenance(_11B_IMPORT_ID, "legacy_papers_archive", "raw_text", best)
            manifest["legacy_fields"] = fields
            updates.append([pub, _json(manifest)])
    if apply and updates:
        _manifest_update(con, "_lc_txt", updates)
    return {"changed": {"publications": len(updates)}, "info": {**counts, "split_off_unserved": len(unserved)}, "split_off_unserved_ids": unserved,
            "skipped": skipped, "multiple_candidates": alternates}


def _carry_archive_sections(con: Any, *, apply: bool, mapping: dict, **_: Any) -> dict[str, Any]:
    rows = [r for r in con.execute(
        "SELECT uid, paper_id, section_index, heading, summary, annotated_text FROM legacy_sections "
        "WHERE paper_id IN (SELECT paper_id FROM legacy_papers_archive) ORDER BY paper_id, section_index, uid").fetchall()
        if r[1] in mapping]
    by_archive: dict[str, list[tuple]] = {}
    for r in rows:
        by_archive.setdefault(r[1], []).append(r)
    archive_sids = {"legacy_sec_" + _section_key(r[1], r[0], r[2]) for r in rows}
    existing: dict[str, set[str]] = {}
    for sid, pid in con.execute("SELECT section_id, publication_id FROM sections").fetchall():
        existing.setdefault(pid, set()).add(sid)
    chosen: list[tuple[str, str]] = []  # (archive_id, target)
    counts = {"sections_kept_replica_only": 0}
    same_by_pub: dict[str, list[str]] = {}
    for archive_id in sorted(by_archive):
        outcome, pub = mapping[archive_id]
        if outcome == "different":
            if existing.get(pub, set()) - archive_sids:
                counts["sections_kept_replica_only"] += 1
            else:
                chosen.append((archive_id, pub))
        else:
            same_by_pub.setdefault(pub, []).append(archive_id)
    for pub, ids in sorted(same_by_pub.items()):
        if existing.get(pub, set()) - archive_sids:
            counts["sections_kept_replica_only"] += len(ids)
            continue
        best = max(ids, key=lambda i: (len(by_archive[i]), i))
        chosen.append((best, pub))
        counts["sections_kept_replica_only"] += len(ids) - 1
    sec_rows: list[list[Any]] = []
    sum_rows: list[list[Any]] = []
    text_rows: list[list[Any]] = []
    seen: set[str] = set()
    for archive_id, pub in chosen:
        for uid, paper_id, index, heading, summary, annotated in by_archive[archive_id]:
            sid = "legacy_sec_" + _section_key(paper_id, uid, index)
            if sid in seen or sid in existing.get(pub, set()):
                continue
            seen.add(sid)
            key = _section_key(paper_id, uid, index)
            sec_rows.append([sid, pub, index if index is not None else 0, heading, _json(_carry_provenance(_11B_IMPORT_ID, "legacy_sections", "uid", key))])
            if summary:
                sum_rows.append([sid, summary, _json(_carry_provenance(_11B_IMPORT_ID, "legacy_sections", "summary", key))])
            flags: dict[str, Any] = {
                "placeholder": bool(_PLACEHOLDER_RE.search(summary or "")),
                "empty_summary": not (summary or "").strip(),
                "markup_key_tags": bool(_KEY_TAG_RE.search(annotated or "")),
            }
            bracket = bracket_annotation_count(annotated or "")
            if bracket:
                flags["bracket_annotation"] = bracket
            if _TRUNCATED_RE.search(annotated or ""):
                flags["truncated"] = True
            text_rows.append([sid, annotated, clean_section_text(annotated) if annotated else None, _json(flags),
                              _json(_carry_provenance(_11B_IMPORT_ID, "legacy_sections", "summary,annotated_text", key))])
    if apply and sec_rows:
        _stage(con, "_lc_asec", ["section_id VARCHAR", "publication_id VARCHAR", "ordinal INTEGER", "heading VARCHAR", "provenance VARCHAR"], sec_rows)
        con.execute("""INSERT INTO sections(section_id, publication_id, ordinal, heading, role, source_units, provenance, revision_id)
                       SELECT a.section_id, a.publication_id, a.ordinal, a.heading, NULL, NULL, CAST(a.provenance AS JSON),
                              p.representative_revision_id
                       FROM _lc_asec a LEFT JOIN publications p USING (publication_id)""")
        con.execute("DROP TABLE _lc_asec")
        if sum_rows:
            _stage(con, "_lc_asum", ["section_id VARCHAR", "summary VARCHAR", "provenance VARCHAR"], sum_rows)
            con.execute("""INSERT INTO section_summaries(section_id, summary, evidence, status, provenance, revision_id)
                           SELECT a.section_id, a.summary, CAST('[]' AS JSON), 'legacy_unanchored', CAST(a.provenance AS JSON), s.revision_id
                           FROM _lc_asum a JOIN sections s USING (section_id)
                           ON CONFLICT (section_id) DO NOTHING""")
            con.execute("DROP TABLE _lc_asum")
        _stage(con, "_lc_atxt", ["section_id VARCHAR", "raw VARCHAR", "clean VARCHAR", "flags VARCHAR", "provenance VARCHAR"], text_rows)
        con.execute("""INSERT INTO section_texts(section_id, raw, clean, flags, provenance)
                       SELECT section_id, raw, clean, CAST(flags AS JSON), CAST(provenance AS JSON) FROM _lc_atxt
                       ON CONFLICT (section_id) DO NOTHING""")
        con.execute("DROP TABLE _lc_atxt")
    return {"changed": {"sections": len(sec_rows), "section_summaries": len(sum_rows), "section_texts": len(text_rows)}, "info": counts}


def _analysis_norm(payload: dict[str, Any]) -> str:
    return _norm_text(json.dumps({k: v for k, v in payload.items() if k not in ("paper_id", "uid")}, sort_keys=True, ensure_ascii=False, default=str))


def _carry_archive_analysis(con: Any, *, apply: bool, mapping: dict, **_: Any) -> dict[str, Any]:
    targets = {pub for _o, pub in mapping.values()}
    seen: set[tuple[str, str, str]] = set()
    for pid, kind, payload in con.execute("SELECT publication_id, kind, CAST(payload AS VARCHAR) FROM analysis_records WHERE kind IN (%s)" % ",".join("?" * len(_ANALYSIS_TABLES)), list(_ANALYSIS_TABLES)).fetchall():
        if pid in targets:
            seen.add((pid, kind, _analysis_norm(json.loads(payload))))
    new_rows: list[list[Any]] = []
    by_kind = {kind: 0 for kind in _ANALYSIS_TABLES}
    duplicates = 0
    for table in _ANALYSIS_TABLES:
        if not _has_table(con, "legacy_" + table):
            continue
        for archive_id, payload in con.execute(
            f"SELECT paper_id, CAST(to_json(t) AS VARCHAR) FROM \"legacy_{table}\" t WHERE paper_id IN (SELECT paper_id FROM legacy_papers_archive) ORDER BY paper_id, 2"
        ).fetchall():
            if archive_id not in mapping:
                continue
            pub = mapping[archive_id][1]
            norm = _analysis_norm(json.loads(payload))
            if (pub, table, norm) in seen:
                duplicates += 1
                continue
            seen.add((pub, table, norm))
            by_kind[table] += 1
            record_id = "legacy_analysis_11b_" + table + "_" + hashlib.sha1(f"{pub}|{norm}".encode()).hexdigest()[:20]
            new_rows.append([record_id, pub, table, payload, _json(_carry_provenance(_11B_IMPORT_ID, "legacy_" + table, "row", archive_id))])
    if apply and new_rows:
        _stage(con, "_lc_aan", ["record_id VARCHAR", "publication_id VARCHAR", "kind VARCHAR", "payload VARCHAR", "provenance VARCHAR"], new_rows)
        con.execute("""INSERT INTO analysis_records(record_id, publication_id, kind, payload, status, provenance)
                       SELECT record_id, publication_id, kind, CAST(payload AS JSON), 'legacy_unverified', CAST(provenance AS JSON) FROM _lc_aan
                       ON CONFLICT (record_id) DO NOTHING""")
        con.execute("DROP TABLE _lc_aan")
    return {"changed": {"analysis_records": len(new_rows)}, "info": {"by_kind": by_kind}, "skipped": {"duplicates": duplicates}}


def _carry_archive_abstract_venue(con: Any, *, apply: bool, mapping: dict, skip_eff: set[str], import_id: str | None = None, **_: Any) -> dict[str, Any]:
    """Same targets with an empty abstract / venue: the archive value (one distinct -> it; several -> the longest, listed). Never overwrites."""
    pubs = {pid: (a, v) for pid, a, v in con.execute("SELECT publication_id, abstract, venue FROM publications").fetchall()}
    own = {"legacy_pub_" + pid: (a, j) for pid, a, j in con.execute("SELECT paper_id, abstract, journal FROM legacy_papers").fetchall()}
    cands: dict[str, dict[str, dict[str, list[str]]]] = {}
    for archive_id, abstract, journal in con.execute("SELECT paper_id, abstract, journal FROM legacy_papers_archive ORDER BY paper_id").fetchall():
        outcome = mapping.get(archive_id)
        if not outcome or outcome[0] != "same":
            continue
        for field, value in (("abstract", abstract), ("venue", journal)):
            if (value or "").strip():
                cands.setdefault(outcome[1], {}).setdefault(field, {}).setdefault(_norm_text(value), []).append((archive_id, " ".join(str(value).split())))
    manifests = _manifests(con)
    updates: list[list[Any]] = []
    counts = {"abstract": 0, "venue": 0}
    skipped = {"excluded_canonical_publications": 0, "own_legacy_value_takes_precedence": 0}
    multiple: dict[str, dict[str, list[str]]] = {}
    for pub in sorted(cands):
        if pub not in pubs:
            continue
        current = dict(zip(("abstract", "venue"), pubs[pub]))
        own_values = dict(zip(("abstract", "venue"), own.get(pub, (None, None))))
        manifest = manifests.get(pub, {})
        fields = manifest.get("legacy_fields") or {}
        values: dict[str, str] = {}
        for field, groups in cands[pub].items():
            if (current[field] or "").strip():
                continue
            if pub.removeprefix("legacy_pub_") in skip_eff:
                skipped["excluded_canonical_publications"] += 1
                continue
            if (own_values[field] or "").strip():
                skipped["own_legacy_value_takes_precedence"] += 1
                continue
            options = [(len(text), text, aid) for group in groups.values() for aid, text in group]
            _length, text, aid = max(options, key=lambda o: (o[0], o[2]))
            if len(groups) > 1:
                multiple.setdefault(pub, {})[field] = sorted({o[2] for o in options})
            values[field] = text
            fields[field] = _carry_provenance(_11B_IMPORT_ID, "legacy_papers_archive", "abstract" if field == "abstract" else "journal", aid)
            counts[field] += 1
        if values:
            manifest["legacy_fields"] = fields
            updates.append([pub, values.get("abstract"), values.get("venue"), _json(manifest)])
    if apply and updates:
        _stage(con, "_lc_aabs", ["publication_id VARCHAR", "abstract VARCHAR", "venue VARCHAR", "manifest VARCHAR"], updates)
        con.execute(
            """UPDATE publications SET abstract = CASE WHEN COALESCE(trim(publications.abstract), '') = '' THEN COALESCE(t.abstract, publications.abstract) ELSE publications.abstract END,
                   venue = CASE WHEN COALESCE(trim(publications.venue), '') = '' THEN COALESCE(t.venue, publications.venue) ELSE publications.venue END,
                   manifest = CAST(t.manifest AS JSON)
               FROM _lc_aabs t WHERE publications.publication_id = t.publication_id""")
        con.execute("DROP TABLE _lc_aabs")
    return {"changed": {"publications": len(updates), **counts}, "skipped": skipped, "several_distinct_values": multiple}


def _rerun_qualified(con: Any, skip: set[str]) -> tuple[set[str], dict[str, str]]:
    """Skipped (WRONG/JUNK) canonicals whose archive pairs (b = live:<canonical>) are all accepted same/different."""
    qualified: set[str] = set()
    stays: dict[str, str] = {}
    if not skip or not _has_table(con, "identity_reviews"):
        return qualified, {c: "no_identity_reviews" for c in skip}
    present = {r[0] for r in con.execute("SELECT publication_id FROM publications WHERE publication_id LIKE 'legacy_pub_%'").fetchall()}
    rows: dict[str, list[tuple[str, str]]] = {}
    for b, decision, status in con.execute("SELECT b, decision, status FROM identity_reviews WHERE b LIKE 'live:%' AND status <> 'superseded'").fetchall():
        rows.setdefault(b[len("live:"):], []).append((decision, status))
    for canonical in sorted(skip):
        pairs = rows.get(canonical, [])
        if "legacy_pub_" + canonical not in present:
            stays[canonical] = "not_in_corpus"
        elif not pairs:
            stays[canonical] = "no_pairs"
        elif all(s == "accepted" and d in ("same", "different") for d, s in pairs):
            qualified.add(canonical)
        else:
            stays[canonical] = "undecided_or_unsure"
    return qualified, stays


def _carry_rerun_skipped(con: Any, *, apply: bool, skip: set[str], import_id: str | None = None, **_: Any) -> dict[str, Any]:
    qualified, stays = _rerun_qualified(con, skip)
    changed: dict[str, int] = {}
    if qualified:
        everyone = {pid for (pid,) in con.execute("SELECT paper_id FROM legacy_papers").fetchall()}
        only = everyone - qualified  # the 11a parts skip every canonical except the qualified ones
        authors = _carry_authors(con, apply=apply, skip=only, import_id=_11B_IMPORT_ID)
        abstract = _carry_abstract_venue(con, apply=apply, skip=only, import_id=_11B_IMPORT_ID)
        changed = {f"authors.{k}": v for k, v in authors["changed"].items()} | {f"abstract_venue.{k}": v for k, v in abstract["changed"].items()}
    return {"changed": changed, "qualified": sorted(qualified), "still_skipped": stays}


def _stub_twins(con: Any) -> list[dict[str, Any]]:
    """Report only: legacy_stub / s2_stub publications sharing a title_key with a text-bearing legacy pub."""
    if not _has_table(con, "legacy_papers"):
        return []
    rows = con.execute(
        """SELECT s.publication_id, t.publication_id,
                  EXISTS (SELECT 1 FROM identity_reviews r WHERE r.a IN ('pub:' || s.publication_id, 'live:' || replace(s.publication_id, 'legacy_pub_', ''), 'arch:' || replace(s.publication_id, 'legacy_pub_', ''))
                                                          OR r.b IN ('pub:' || s.publication_id, 'live:' || replace(s.publication_id, 'legacy_pub_', ''), 'arch:' || replace(s.publication_id, 'legacy_pub_', '')))
           FROM publications s JOIN publication_keys ks ON ks.publication_id = s.publication_id
           JOIN publication_keys kt ON kt.title_key = ks.title_key AND kt.publication_id <> ks.publication_id
           JOIN publications t ON t.publication_id = kt.publication_id
           JOIN legacy_papers lp ON 'legacy_pub_' || lp.paper_id = t.publication_id AND lp.raw_text IS NOT NULL AND trim(lp.raw_text) <> ''
           WHERE s.state IN ('legacy_stub', 's2_stub') AND ks.title_key IS NOT NULL AND ks.title_key <> ''
           ORDER BY 1, 2""").fetchall() if _has_table(con, "identity_reviews") else []
    return [{"stub": s, "text_twin": t, "in_identity_reviews": bool(r)} for s, t, r in rows]


def _carryover(con: Any, *, parts: tuple[str, ...], skip: set[str], apply: bool) -> dict[str, Any]:
    version = schema_version(con)
    if version < 9:
        raise ValueError(f"corpus is schema v{version}; the legacy carry-over needs v9 (run the explicit upgrade first)")
    import_id = _carry_import_id(con)
    present = {r[0] for r in con.execute("SELECT publication_id FROM publications WHERE publication_id LIKE 'legacy_pub_%'").fetchall()}
    report: dict[str, Any] = {
        "apply": apply,
        "schema_version": version,
        "import_id": import_id,
        "excluded_canonicals": {"wrong_or_junk_labels": len(skip), "present_in_corpus": sum(1 for c in skip if "legacy_pub_" + c in present)},
        "parts": {},
    }
    runners = {
        "purpose": _carry_purpose,
        "authors": _carry_authors,
        "section_text": _carry_section_text,
        "flags": _carry_flags,
        "abstract_venue": _carry_abstract_venue,
    }
    runners.update({
        "archive_text": _carry_archive_text,
        "archive_sections": _carry_archive_sections,
        "archive_analysis": _carry_archive_analysis,
        "archive_abstract_venue": _carry_archive_abstract_venue,
        "rerun_skipped": _carry_rerun_skipped,
    })
    kwargs: dict[str, Any] = {}
    if any(part in LEGACY_CARRYOVER_11B_PARTS for part in parts):
        mapping, unmapped = _archive_mapping(con)
        qualified, _stays = _rerun_qualified(con, skip)
        kwargs = {"mapping": mapping, "skip_eff": skip - qualified}
        report["archive_mapping"] = {
            "same": sum(1 for o, _p in mapping.values() if o == "same"),
            "different": sum(1 for o, _p in mapping.values() if o == "different"),
            "skipped": {reason: len(ids) for reason, ids in sorted(unmapped.items())},
            "skipped_ids": {reason: ids for reason, ids in sorted(unmapped.items())},
        }
        report["stub_twins"] = _stub_twins(con)
    for part in (*LEGACY_CARRYOVER_PARTS, *LEGACY_CARRYOVER_11B_PARTS):
        if part not in parts:
            continue
        started = time.perf_counter()
        result = runners[part](con, apply=apply, skip=skip, import_id=import_id, **kwargs)
        result["seconds"] = round(time.perf_counter() - started, 2)
        report["parts"][part] = result
    return report


def backfill_legacy_carryover(
    corpus_db: Path,
    *,
    apply: bool,
    parts: Iterable[str] = LEGACY_CARRYOVER_PARTS,
    labels: Iterable[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Identity-independent carry-over of the legacy replicas into a v9 corpus (plan P2, items 4-8).

    ``apply=False`` (default for callers that want a plan) opens the file read-only and reports the
    counts the apply would write. ``apply=True`` writes in one transaction under the writer lock.
    Every write is fill-only (NULL or missing rows only), so a re-run changes nothing. Canonicals with a
    WRONG or JUNK alias in ``labels`` (default: ``.memory/legacy-carryover/merge_labels.json``) are
    skipped for authors and abstract/venue. Refuses a corpus below schema 9.
    """
    chosen = tuple(parts)
    unknown = [part for part in chosen if part not in (*LEGACY_CARRYOVER_PARTS, *LEGACY_CARRYOVER_11B_PARTS)]
    if unknown:
        raise ValueError(f"unknown carry-over part(s): {', '.join(unknown)}")
    label_rows = list(labels) if labels is not None else _load_merge_labels(MERGE_LABELS_PATH)
    skip = _skipped_canonicals(label_rows)
    store = CorpusStore(corpus_db)
    started = time.perf_counter()
    if apply:
        with store._connection() as con:
            report = _carryover(con, parts=chosen, skip=skip, apply=True)
    else:
        with store._read_connection() as con:
            report = _carryover(con, parts=chosen, skip=skip, apply=False)
    report["seconds"] = round(time.perf_counter() - started, 2)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Copy a legacy PaperClaw DuckDB database into a new isolated corpus DB")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--target", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="write the new target database; default is dry-run")
    args = parser.parse_args()
    print(json.dumps(migrate_legacy(source_db=args.source, target_db=args.target, dry_run=not args.apply), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

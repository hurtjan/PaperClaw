"""Read-only legacy corpus migration into a new ``CorpusStore`` database."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import duckdb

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
            target.execute("INSERT INTO corpus_imports VALUES (?, 'legacy_duckdb', ?, ?, false, 'running', CAST(? AS JSON), current_timestamp, NULL)", [import_id, str(source_db), source_hash, _json(report)])
            for table in tables:
                description = source.execute("SELECT * FROM " + table + " LIMIT 0").description
                columns = [item[0] for item in description]
                target.execute("INSERT INTO legacy_table_catalog VALUES (?, ?, CAST(? AS JSON), ?)", [import_id, table, _json(columns), counts[table]])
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
    _many(target, "INSERT INTO publications VALUES (?, ?, ?, CAST(? AS JSON), ?, ?, CAST(? AS JSON), current_timestamp, current_timestamp)", publications)
    _many(target, "INSERT INTO publication_revisions VALUES (?, ?, 'legacy_imported', NULL, ?, CAST(? AS JSON), current_timestamp)", revisions)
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
            reference_rows.append([reference_id, "legacy_pub_" + str(citing_id), "legacy:" + str(cited_id), cited_title, _json({}), _json(provenance)])
        occurrence_id = _id("legacy_occ", import_id, str(ordinal), str(citing_id), str(cited_id))
        legacy_payload = {"marker_num": marker_num, "source": source_kind, "section": section, "purpose": purpose, "quote": quote, "explanation": explanation}
        occurrence_rows.append([occurrence_id, "legacy_pub_" + str(citing_id), "legacy:" + str(citing_id), cited_title or "", _json([]), _json({**provenance, "legacy": legacy_payload})])
        link_rows.append([occurrence_id, reference_id, "legacy:" + str(cited_id)])
        if purpose is not None or explanation is not None:
            relationship_rows.append([_id("legacy_rel", occurrence_id), occurrence_id, purpose, explanation, _json({**provenance, "legacy_quote": quote})])
        if quote is not None:
            context_rows.append([occurrence_id, _json({"text": quote, "source_units": None}), _json({**provenance, "legacy_context_field": "quote"}), _json({"status": "legacy_unanchored"})])
    _many(target, "INSERT INTO bibliography_references VALUES (?, ?, ?, ?, CAST(? AS JSON), NULL, 'legacy_unanchored', CAST(? AS JSON))", reference_rows)
    _many(target, "INSERT INTO citation_occurrences VALUES (?, ?, ?, ?, CAST(? AS JSON), NULL, NULL, NULL, 'legacy_unanchored', CAST(? AS JSON))", occurrence_rows)
    _many(target, "INSERT INTO occurrence_references VALUES (?, ?, ?, 'legacy_unanchored')", link_rows)
    _many(target, "INSERT INTO citation_relationships VALUES (?, ?, ?, ?, 'legacy_unverified', 'legacy_import', CAST(? AS JSON))", relationship_rows)
    _many(target, "INSERT INTO citation_contexts VALUES (?, NULL, CAST(? AS JSON), NULL, CAST(? AS JSON), CAST(? AS JSON))", context_rows)
    for section_id, paper_id, index, heading, summary, annotated in source.execute("SELECT COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)), paper_id, section_index, heading, summary, annotated_text FROM sections").fetchall():
        if str(paper_id) not in publication_ids:
            continue
        final_id = "legacy_sec_" + str(section_id)
        target.execute("INSERT INTO sections VALUES (?, ?, ?, ?, NULL, NULL, CAST(? AS JSON))", [final_id, "legacy_pub_" + str(paper_id), index or 0, heading, _json(provenance)])
        if summary:
            target.execute("INSERT INTO section_summaries VALUES (?, ?, CAST(? AS JSON), 'legacy_unanchored', CAST(? AS JSON))", [final_id, summary, _json([]), _json({**provenance, "annotated_text_present": bool(annotated)})])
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
            target.execute("INSERT INTO analysis_records VALUES (?, ?, ?, CAST(? AS JSON), 'legacy_unverified', CAST(? AS JSON))", [_id("legacy_analysis", import_id, table, str(ordinal)), "legacy_pub_" + paper_id, table, _json(payload), _json(provenance)])


def _project_legacy_sql(target: Any, import_id: str) -> None:
    """Build projections with set-based SQL from a read-only attached source."""
    provenance = _json({"kind": "legacy_duckdb", "import_id": import_id, "source_anchors": None})
    target.execute("""INSERT INTO publications
        SELECT 'legacy_pub_' || paper_id, 'legacy:' || paper_id, title,
               CAST(CASE WHEN authors IS NULL OR authors = '' THEN '[]' ELSE to_json(string_split(authors, '; ')) END AS JSON),
               year, 'legacy_' || COALESCE(type, 'unknown'),
               CAST(json_object('legacy_extraction_meta', extraction_meta) AS JSON), current_timestamp, current_timestamp
        FROM legacy.papers""")
    target.execute("""INSERT INTO publication_revisions
        SELECT 'legacy_pub_' || paper_id, 'legacy:' || paper_id, 'legacy_imported', NULL, ?, CAST(? AS JSON), current_timestamp
        FROM legacy.papers""", [import_id, provenance])
    target.execute("""INSERT INTO bibliography_references
        SELECT 'legacy_ref_' || citing_id || '_' || cited_id, 'legacy_pub_' || citing_id,
               'legacy:' || cited_id, max(cited_title), CAST('{}' AS JSON), NULL,
               'legacy_unanchored', CAST(? AS JSON)
        FROM legacy.citations GROUP BY citing_id, cited_id""", [provenance])
    citation_rows = """WITH rows AS (SELECT *, row_number() OVER (ORDER BY citing_id, cited_id, COALESCE(marker_num, -1), source, COALESCE(section, ''), COALESCE(quote, '')) AS n FROM legacy.citations WHERE citing_id IN (SELECT paper_id FROM legacy.papers)) """
    target.execute(citation_rows + """INSERT INTO citation_occurrences
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_pub_' || citing_id, 'legacy:' || citing_id, COALESCE(cited_title, ''),
               CAST('[]' AS JSON), NULL, NULL, NULL, 'legacy_unanchored',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'source_anchors', NULL,
                   'legacy', json_object('marker_num', marker_num, 'source', source, 'section', section,
                                         'purpose', purpose, 'quote', quote, 'explanation', explanation)) AS JSON)
        FROM rows""", [import_id, import_id])
    target.execute(citation_rows + """INSERT INTO occurrence_references
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_ref_' || citing_id || '_' || cited_id, 'legacy:' || cited_id, 'legacy_unanchored'
        FROM rows""", [import_id])
    target.execute(citation_rows + """INSERT INTO citation_relationships
        SELECT 'legacy_rel_' || ? || '_' || CAST(n AS VARCHAR),
               'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR), purpose, explanation,
               'legacy_unverified', 'legacy_import',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'legacy_quote', quote) AS JSON)
        FROM rows WHERE purpose IS NOT NULL OR explanation IS NOT NULL""", [import_id, import_id, import_id])
    target.execute(citation_rows + """INSERT INTO citation_contexts
        SELECT 'legacy_occ_' || ? || '_' || CAST(n AS VARCHAR), NULL,
               CAST(json_object('text', quote, 'source_units', NULL) AS JSON), NULL,
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'legacy_context_field', 'quote') AS JSON),
               CAST(json_object('status', 'legacy_unanchored') AS JSON)
        FROM rows WHERE quote IS NOT NULL""", [import_id, import_id])
    target.execute("""INSERT INTO sections
        SELECT 'legacy_sec_' || COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)),
               'legacy_pub_' || paper_id, COALESCE(section_index, 0), heading, NULL, NULL, CAST(? AS JSON)
        FROM legacy.sections WHERE paper_id IN (SELECT paper_id FROM legacy.papers)""", [provenance])
    target.execute("""INSERT INTO section_summaries
        SELECT 'legacy_sec_' || COALESCE(uid, paper_id || ':' || CAST(section_index AS VARCHAR)), summary,
               CAST('[]' AS JSON), 'legacy_unanchored',
               CAST(json_object('kind', 'legacy_duckdb', 'import_id', ?, 'annotated_text_present', annotated_text IS NOT NULL) AS JSON)
        FROM legacy.sections WHERE summary IS NOT NULL AND summary <> '' AND paper_id IN (SELECT paper_id FROM legacy.papers)""", [import_id])
    for table in ("claims", "keywords", "topics", "methodology", "questions"):
        target.execute(f"""INSERT INTO analysis_records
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
                "INSERT INTO publication_authors VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))", chunk
            )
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

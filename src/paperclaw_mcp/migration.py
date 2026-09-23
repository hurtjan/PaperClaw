"""Read-only legacy corpus migration into a new ``CorpusStore`` database."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import duckdb

from .corpus import CorpusStore, _digest, _id, _json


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


def main() -> None:
    parser = argparse.ArgumentParser(description="Copy a legacy PaperClaw DuckDB database into a new isolated corpus DB")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--target", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="write the new target database; default is dry-run")
    args = parser.parse_args()
    print(json.dumps(migrate_legacy(source_db=args.source, target_db=args.target, dry_run=not args.apply), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

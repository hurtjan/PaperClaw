"""Separate, queryable corpus projection built from accepted ingest artifacts.

The workflow database is deliberately not a corpus database.  This module owns
the second database and imports only immutable, accepted artifacts.  It never
opens the workflow database for writing.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from typing import Any, Iterator

import duckdb


SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS corpus_schema(version INTEGER PRIMARY KEY, applied_at TIMESTAMP NOT NULL);
CREATE TABLE IF NOT EXISTS publications (
    publication_id VARCHAR PRIMARY KEY,
    representative_revision_id VARCHAR UNIQUE NOT NULL,
    title VARCHAR, authors JSON, year INTEGER,
    state VARCHAR NOT NULL, manifest JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    finalized_at TIMESTAMP NOT NULL DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS publication_revisions (
    publication_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL,
    workflow_status VARCHAR NOT NULL, source_complete BOOLEAN,
    artifact_sha256 VARCHAR NOT NULL, provenance JSON NOT NULL,
    finalized_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (publication_id, revision_id)
);
CREATE TABLE IF NOT EXISTS bibliography_references (
    reference_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
    handle VARCHAR NOT NULL, printed_text TEXT, fields JSON NOT NULL,
    source_units JSON, status VARCHAR NOT NULL, provenance JSON NOT NULL,
    UNIQUE(publication_id, handle)
);
CREATE TABLE IF NOT EXISTS sections (
    section_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
    ordinal INTEGER NOT NULL, heading VARCHAR, role VARCHAR,
    source_units JSON, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS citation_occurrences (
    occurrence_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
    revision_id VARCHAR NOT NULL, visible_text TEXT NOT NULL,
    source_units JSON NOT NULL, start_offset INTEGER, end_offset INTEGER,
    section_id VARCHAR, resolution_state VARCHAR NOT NULL, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS occurrence_references (
    occurrence_id VARCHAR NOT NULL, reference_id VARCHAR NOT NULL,
    handle VARCHAR NOT NULL, resolution_state VARCHAR NOT NULL,
    PRIMARY KEY(occurrence_id, reference_id)
);
CREATE TABLE IF NOT EXISTS citation_contexts (
    occurrence_id VARCHAR PRIMARY KEY, before_context JSON, current_context JSON,
    after_context JSON, provenance JSON NOT NULL, details JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS document_summaries (
    publication_id VARCHAR PRIMARY KEY, summary TEXT, evidence JSON NOT NULL,
    status VARCHAR NOT NULL, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS section_summaries (
    section_id VARCHAR PRIMARY KEY, summary TEXT, evidence JSON NOT NULL,
    status VARCHAR NOT NULL, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS citation_relationships (
    relationship_id VARCHAR PRIMARY KEY, occurrence_id VARCHAR NOT NULL,
    label VARCHAR, explanation TEXT, status VARCHAR NOT NULL,
    method VARCHAR NOT NULL, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS analysis_records (
    record_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL, kind VARCHAR NOT NULL,
    payload JSON NOT NULL, status VARCHAR NOT NULL, provenance JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS corpus_imports (
    import_id VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL, source_path VARCHAR NOT NULL,
    source_sha256 VARCHAR NOT NULL, dry_run BOOLEAN NOT NULL, state VARCHAR NOT NULL,
    report JSON NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    completed_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS legacy_table_catalog (
    import_id VARCHAR NOT NULL, table_name VARCHAR NOT NULL, columns_json JSON NOT NULL,
    row_count BIGINT NOT NULL, PRIMARY KEY(import_id, table_name)
);
CREATE TABLE IF NOT EXISTS legacy_rows (
    import_id VARCHAR NOT NULL, table_name VARCHAR NOT NULL, row_ordinal BIGINT NOT NULL,
    payload JSON NOT NULL, PRIMARY KEY(import_id, table_name, row_ordinal)
);
CREATE INDEX IF NOT EXISTS corpus_occurrences_publication ON citation_occurrences(publication_id);
CREATE INDEX IF NOT EXISTS corpus_references_publication ON bibliography_references(publication_id);
CREATE INDEX IF NOT EXISTS corpus_sections_publication ON sections(publication_id);
"""


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, default=str)


def _digest(path: Path) -> str:
    hasher = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
    return hasher.hexdigest()


def _id(prefix: str, *values: str) -> str:
    return prefix + "_" + sha256("\0".join(values).encode()).hexdigest()[:24]


class CorpusStore:
    """Own a corpus database at an explicit path, separate from workflow state."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def _connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(str(self.path))
        try:
            con.execute("SET TimeZone = 'UTC'")
            con.execute(_SCHEMA)
            try:
                con.execute("ALTER TABLE citation_contexts ADD COLUMN details JSON")
            except duckdb.CatalogException:
                pass
            con.execute(
                "INSERT INTO corpus_schema VALUES (?, current_timestamp) ON CONFLICT DO NOTHING",
                [SCHEMA_VERSION],
            )
            con.execute("BEGIN TRANSACTION")
            yield con
            con.execute("COMMIT")
        except BaseException:
            try:
                con.execute("ROLLBACK")
            except duckdb.TransactionException:
                pass
            raise
        finally:
            con.close()

    def finalize_revision(
        self,
        *,
        workflow_db: Path,
        artifact_root: Path,
        revision_id: str,
    ) -> dict[str, Any]:
        """Publish one ready workflow revision from immutable artifacts.

        The workflow connection is read-only.  Re-running the same revision is
        safe only when its artifact digest is unchanged.
        """
        if Path(revision_id).name != revision_id:
            raise ValueError("revision_id must be a bare identifier")
        revision_dir = artifact_root / revision_id
        required = (
            "structure.records.json", "bibliography.records.json",
            "citations.json", "citation_contexts.json", "summaries.json",
            "manifest.json",
        )
        missing = [name for name in required if not (revision_dir / name).is_file()]
        if missing:
            raise ValueError("missing accepted artifacts: " + ", ".join(missing))
        workflow = duckdb.connect(str(workflow_db), read_only=True)
        try:
            row = workflow.execute(
                "SELECT status, source_complete FROM revisions WHERE revision_id = ?",
                [revision_id],
            ).fetchone()
        finally:
            workflow.close()
        if row is None:
            raise ValueError("unknown workflow revision")
        status, source_complete = row
        if status not in {"ready_to_finalize", "ready_to_finalize_with_warnings"}:
            raise ValueError("revision is not ready to finalize")
        artifacts = {
            name: json.loads((revision_dir / name).read_text(encoding="utf-8"))
            for name in required
        }
        manifest = artifacts["manifest.json"]
        if manifest.get("revision_id") != revision_id:
            raise ValueError("manifest revision does not match requested revision")
        expected_artifacts = {"citation_contexts", "summaries"}
        if not expected_artifacts.issubset(set(manifest.get("artifacts", []))):
            raise ValueError("manifest does not declare required finalization artifacts")
        for name, stage in (("citation_contexts.json", "citation_contexts"), ("summaries.json", "summaries")):
            document = artifacts[name].get("document", {})
            if document.get("revision_id") != revision_id or document.get("stage") != stage:
                raise ValueError(f"{name} does not identify this revision and stage")
        artifact_digest = sha256(
            b"".join((revision_dir / name).read_bytes() for name in required)
        ).hexdigest()
        structure = artifacts["structure.records.json"]
        bibliography = artifacts["bibliography.records.json"]
        citations = artifacts["citations.json"]
        metadata = structure.get("metadata", {})
        publication_id = "pub_" + revision_id
        provenance = {"kind": "workflow_artifact", "revision_id": revision_id}
        with self._connection() as con:
            existing = con.execute(
                "SELECT artifact_sha256 FROM publication_revisions WHERE revision_id = ?",
                [revision_id],
            ).fetchone()
            if existing is not None:
                if existing[0] != artifact_digest:
                    raise ValueError("revision was already finalized from different artifacts")
                return {"publication_id": publication_id, "state": "already_finalized"}
            con.execute(
                "INSERT INTO publications VALUES (?, ?, ?, CAST(? AS JSON), ?, ?, CAST(? AS JSON), current_timestamp, current_timestamp)",
                [publication_id, revision_id, metadata.get("title"), _json(metadata.get("authors", [])), metadata.get("year"), status, _json(manifest)],
            )
            con.execute(
                "INSERT INTO publication_revisions VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), current_timestamp)",
                [publication_id, revision_id, status, source_complete, artifact_digest, _json(provenance)],
            )
            for ordinal, item in enumerate(structure.get("sections", []), 1):
                con.execute(
                    "INSERT INTO sections VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON))",
                    [item["section_id"], publication_id, ordinal, item.get("heading"), item.get("role"), _json(item.get("source_units")), _json(provenance)],
                )
            reference_ids = set()
            reference_by_handle: dict[str, str] = {}
            for item in bibliography.get("references", []):
                reference_ids.add(item["reference_id"])
                reference_by_handle[item["handle"]] = item["reference_id"]
                con.execute(
                "INSERT INTO bibliography_references VALUES (?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?, CAST(? AS JSON))",
                    [item["reference_id"], publication_id, item["handle"], item.get("printed_text"), _json(item.get("fields", {})), _json(item.get("source_units")), item.get("status", "indexed"), _json(provenance)],
                )
            section_ids = {item["section_id"] for item in structure.get("sections", [])}
            for item in citations.get("occurrences", []):
                if item.get("section_id") is not None and item["section_id"] not in section_ids:
                    raise ValueError("citation occurrence references unknown section")
                con.execute(
                    "INSERT INTO citation_occurrences VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, ?, ?, ?, CAST(? AS JSON))",
                    [item["occurrence_id"], publication_id, revision_id, item["visible_text"], _json(item.get("source_units", [])), item.get("start"), item.get("end"), item.get("section_id"), item["status"], _json(provenance)],
                )
                for handle in item.get("handles", []):
                    reference_id = reference_by_handle.get(handle)
                    if reference_id is None:
                        reference_id = _id("unresolved_reference", publication_id, handle)
                        if reference_id not in reference_ids:
                            reference_ids.add(reference_id)
                            con.execute("INSERT INTO bibliography_references VALUES (?, ?, ?, NULL, CAST(? AS JSON), NULL, 'unresolved', CAST(? AS JSON))", [reference_id, publication_id, handle, _json({}), _json(provenance)])
                    con.execute(
                        "INSERT INTO occurrence_references VALUES (?, ?, ?, ?)",
                        [item["occurrence_id"], reference_id, handle, item["status"]],
                    )
            self._insert_contexts(con, artifacts["citation_contexts.json"], citations, provenance)
            self._insert_summaries(con, artifacts["summaries.json"], publication_id, structure, provenance)
        return {
            "publication_id": publication_id,
            "state": "finalized",
            "references": len(bibliography.get("references", [])),
            "citation_occurrences": len(citations.get("occurrences", [])),
        }

    def _insert_contexts(self, con: Any, document: Any, citations: dict[str, Any], provenance: dict[str, Any]) -> None:
        if document is None:
            return
        known = {item["occurrence_id"] for item in citations.get("occurrences", [])}
        for item in document.get("contexts", []):
            occurrence_id = item.get("occurrence_id")
            if occurrence_id not in known:
                raise ValueError("context references unknown occurrence")
            context = item.get("context", {})
            details = {key: value for key, value in item.items() if key not in {"context", "provenance"}}
            con.execute(
                "INSERT INTO citation_contexts VALUES (?, CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON))",
                [occurrence_id, _json(context.get("before")), _json(context.get("current")), _json(context.get("after")), _json(item.get("provenance", provenance)), _json(details)],
            )

    def _insert_summaries(self, con: Any, document: Any, publication_id: str, structure: dict[str, Any], provenance: dict[str, Any]) -> None:
        if document is None:
            return
        paper = document.get("paper")
        if paper is not None:
            con.execute(
                "INSERT INTO document_summaries VALUES (?, ?, CAST(? AS JSON), ?, CAST(? AS JSON))",
                [publication_id, paper.get("summary"), _json(paper.get("evidence", [])), paper.get("status", "unknown"), _json(paper.get("provenance", provenance))],
            )
        known = {item["section_id"] for item in structure.get("sections", [])}
        for item in document.get("sections", []):
            if item.get("section_id") not in known:
                raise ValueError("summary references unknown section")
            con.execute(
                "INSERT INTO section_summaries VALUES (?, ?, CAST(? AS JSON), ?, CAST(? AS JSON))",
                [item["section_id"], item.get("summary"), _json(item.get("evidence", [])), item.get("status", "unknown"), _json(item.get("provenance", provenance))],
            )

    def publication(self, publication_id: str) -> dict[str, Any] | None:
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            row = con.execute("SELECT publication_id, representative_revision_id, title, authors, year, state, manifest FROM publications WHERE publication_id = ?", [publication_id]).fetchone()
            if row is None:
                return None
            return dict(zip(("publication_id", "revision_id", "title", "authors", "year", "state", "manifest"), row, strict=True))
        finally:
            con.close()

    def search_publications(self, query: str, limit: int = 25) -> list[dict[str, Any]]:
        """Find publications by a case-insensitive title or identifier substring."""
        query = query.strip()
        if not query:
            raise ValueError("query must not be empty")
        if not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            rows = con.execute(
                """SELECT publication_id, representative_revision_id, title, authors, year, state
                   FROM publications
                   WHERE contains(lower(publication_id), lower(?))
                      OR contains(lower(representative_revision_id), lower(?))
                      OR contains(lower(COALESCE(title, '')), lower(?))
                   ORDER BY title NULLS LAST, publication_id
                   LIMIT ?""",
                [query, query, query, limit],
            ).fetchall()
        finally:
            con.close()
        keys = ("publication_id", "revision_id", "title", "authors", "year", "state")
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def citations_for(self, publication_id: str) -> list[dict[str, Any]]:
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            rows = con.execute("SELECT occurrence_id, visible_text, source_units, start_offset, end_offset, section_id, resolution_state FROM citation_occurrences WHERE publication_id = ? ORDER BY occurrence_id", [publication_id]).fetchall()
        finally:
            con.close()
        keys = ("occurrence_id", "visible_text", "source_units", "start_offset", "end_offset", "section_id", "resolution_state")
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def summaries_for(self, publication_id: str) -> dict[str, Any]:
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            paper = con.execute("SELECT summary, evidence, status, provenance FROM document_summaries WHERE publication_id = ?", [publication_id]).fetchone()
            sections = con.execute("SELECT s.section_id, s.heading, x.summary, x.evidence, x.status, x.provenance FROM sections s LEFT JOIN section_summaries x USING(section_id) WHERE s.publication_id = ? ORDER BY s.ordinal", [publication_id]).fetchall()
        finally:
            con.close()
        return {"paper": paper, "sections": sections}

    def analysis_for(self, publication_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        con = duckdb.connect(str(self.path), read_only=True)
        try:
            if kind is None:
                rows = con.execute("SELECT record_id, kind, payload, status, provenance FROM analysis_records WHERE publication_id = ? ORDER BY kind, record_id", [publication_id]).fetchall()
            else:
                rows = con.execute("SELECT record_id, kind, payload, status, provenance FROM analysis_records WHERE publication_id = ? AND kind = ? ORDER BY record_id", [publication_id, kind]).fetchall()
        finally:
            con.close()
        return [dict(zip(("record_id", "kind", "payload", "status", "provenance"), row, strict=True)) for row in rows]

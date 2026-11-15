"""Separate, queryable corpus projection built from accepted ingest artifacts.

The workflow database is deliberately not a corpus database.  This module owns
the second database and imports only immutable, accepted artifacts.  It never
opens the workflow database for writing.
"""
from __future__ import annotations

import fcntl
import json
import re
import shutil
import time
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from typing import Any, Iterator

import duckdb

from . import identifiers as ids
from . import matching
from .citations import cut_context
from .database import locked_connection
from .markup import strip_markers
from .patch import addressed_units
from .structure import own_identifiers_for


SCHEMA_VERSION = 10
# Highest version ``_migrate`` applies on its own to an EXISTING corpus when connecting.
# v9 rebuilds ``publication_relations``; a shared live corpus is upgraded only through
# ``CorpusStore.upgrade_schema`` (backup first).  v10 (revision scoping) is likewise explicit-only.
# Fresh databases are created at v10.
AUTO_MIGRATE_MAX = 8

_SCHEMA_V1 = """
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
    status VARCHAR DEFAULT 'active', previous_state JSON,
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

# Schema v2: the reference-link layer.  Link-only: these tables point at
# ``publications`` / ``bibliography_references`` and never rewrite them.
# DuckDB has no partial unique indexes, so "at most one accepted link per
# reference" is enforced by ``accepted_reference_id``: it equals
# ``reference_id`` while the link is accepted and is NULL once superseded, and
# a plain UNIQUE constraint ignores NULLs.
_SCHEMA_V2 = [
    """CREATE TABLE IF NOT EXISTS link_batches (
        batch_id VARCHAR PRIMARY KEY,
        kind VARCHAR NOT NULL CHECK (kind IN ('finalize', 'legacy_import', 'correction', 'relink')),
        revision_id VARCHAR, state VARCHAR NOT NULL DEFAULT 'committed',
        counts JSON, created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
    )""",
    """CREATE TABLE IF NOT EXISTS publication_identifiers (
        publication_id VARCHAR NOT NULL,
        scheme VARCHAR NOT NULL CHECK (scheme IN ('doi', 'arxiv', 's2', 'pmid', 'pmcid', 'legacy_id')),
        value VARCHAR NOT NULL, source VARCHAR, provenance JSON,
        UNIQUE(scheme, value)
    )""",
    """CREATE TABLE IF NOT EXISTS publication_keys (
        publication_id VARCHAR PRIMARY KEY, title_key VARCHAR, title_prefix VARCHAR,
        first_author VARCHAR, year INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS reference_keys (
        reference_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
        title_key VARCHAR, title_prefix VARCHAR, first_author VARCHAR, year INTEGER,
        doi VARCHAR, arxiv VARCHAR
    )""",
    """CREATE TABLE IF NOT EXISTS reference_links (
        link_id VARCHAR PRIMARY KEY,
        reference_id VARCHAR NOT NULL, publication_id VARCHAR NOT NULL,
        method VARCHAR NOT NULL CHECK (method IN ('doi', 'arxiv', 'title_author_year', 'worker_judged', 'legacy_import', 'manual')),
        score DOUBLE,
        origin VARCHAR NOT NULL CHECK (origin IN ('auto', 'worker', 'degraded', 'legacy_import', 'manual', 's2')),
        confidence VARCHAR CHECK (confidence IN ('exact', 'probable')),
        status VARCHAR NOT NULL CHECK (status IN ('accepted', 'superseded')),
        supersedes VARCHAR, batch_id VARCHAR,
        created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        accepted_reference_id VARCHAR UNIQUE
    )""",
    """CREATE TABLE IF NOT EXISTS publication_relations (
        publication_id VARCHAR NOT NULL, related_publication_id VARCHAR NOT NULL,
        kind VARCHAR NOT NULL CHECK (kind IN ('same_work')),
        batch_id VARCHAR, provenance JSON,
        PRIMARY KEY(publication_id, related_publication_id, kind)
    )""",
    "CREATE INDEX IF NOT EXISTS pubid_publication ON publication_identifiers(publication_id)",
    "CREATE INDEX IF NOT EXISTS pubkeys_title_key ON publication_keys(title_key)",
    "CREATE INDEX IF NOT EXISTS pubkeys_title_prefix ON publication_keys(title_prefix)",
    "CREATE INDEX IF NOT EXISTS pubkeys_author_year ON publication_keys(first_author, year)",
    "CREATE INDEX IF NOT EXISTS refkeys_publication ON reference_keys(publication_id)",
    "CREATE INDEX IF NOT EXISTS refkeys_title_key ON reference_keys(title_key)",
    "CREATE INDEX IF NOT EXISTS refkeys_title_prefix ON reference_keys(title_prefix)",
    "CREATE INDEX IF NOT EXISTS refkeys_author_year ON reference_keys(first_author, year)",
    "CREATE INDEX IF NOT EXISTS refkeys_doi ON reference_keys(doi)",
    "CREATE INDEX IF NOT EXISTS refkeys_arxiv ON reference_keys(arxiv)",
    "CREATE INDEX IF NOT EXISTS links_reference ON reference_links(reference_id)",
    "CREATE INDEX IF NOT EXISTS links_publication ON reference_links(publication_id)",
    "CREATE INDEX IF NOT EXISTS links_batch ON reference_links(batch_id)",
    "CREATE INDEX IF NOT EXISTS relations_related ON publication_relations(related_publication_id)",
    """CREATE OR REPLACE VIEW citation_edges AS
       SELECT o.occurrence_id, o.publication_id AS citing_publication_id,
              r.reference_id, orf.handle, l.publication_id AS cited_publication_id,
              l.link_id, l.method, l.origin, l.confidence, l.score
       FROM citation_occurrences o
       JOIN occurrence_references orf ON orf.occurrence_id = o.occurrence_id
       JOIN bibliography_references r ON r.reference_id = orf.reference_id
       JOIN reference_links l ON l.reference_id = r.reference_id AND l.status = 'accepted'
       JOIN publications p ON p.publication_id = l.publication_id""",
]

# Schema v3: authors and affiliations as queryable rows.  ``publications.authors``
# keeps its JSON; these tables are derived from the accepted front_matter
# artifact (or, for revisions without one and for legacy rows, from the cleaned
# author strings, without affiliations).  No foreign keys (DuckDB), one row set
# per publication.
_SCHEMA_V3 = [
    """CREATE TABLE IF NOT EXISTS publication_authors (
        publication_id VARCHAR NOT NULL, position INTEGER NOT NULL,
        printed_name VARCHAR NOT NULL, family_key VARCHAR,
        given VARCHAR, initials VARCHAR, orcid VARCHAR, email VARCHAR,
        affil_keys JSON,
        PRIMARY KEY(publication_id, position)
    )""",
    """CREATE TABLE IF NOT EXISTS publication_affiliations (
        publication_id VARCHAR NOT NULL, affil_key VARCHAR NOT NULL,
        printed_text VARCHAR NOT NULL, norm_key VARCHAR,
        PRIMARY KEY(publication_id, affil_key)
    )""",
    "CREATE INDEX IF NOT EXISTS pubauthors_family ON publication_authors(family_key)",
    "CREATE INDEX IF NOT EXISTS pubaffils_norm ON publication_affiliations(norm_key)",
]

# Schema v4: an organisation first author may also match by its acronym
# (``... Resources (BGR)`` vs ``BGR``).  ``first_author_alt`` is the acronym key
# of the first author, NULL otherwise.  Additive: existing rows stay NULL until
# ``migration.backfill_author_layer`` fills them; nothing is rewritten here.
_SCHEMA_V4 = [
    "ALTER TABLE publication_keys ADD COLUMN IF NOT EXISTS first_author_alt VARCHAR",
    "CREATE INDEX IF NOT EXISTS pubkeys_alt_author_year ON publication_keys(first_author_alt, year)",
]

# Schema v5: Semantic Scholar (S2) evidence, kept apart from printed data and
# written only by the explicit ``s2_fetch`` entry points.  ``s2_records`` is one
# row per (publication|reference); ``request_key`` is a hash of the DOI and title
# key used for the lookup, so a not_found stays cached only while those inputs
# are unchanged.  ``s2_citing`` is S2's list of papers citing a publication.  Links
# derived from it use ``reference_links.origin = 's2'`` (the origin CHECK is
# widened by rebuilding the table, see ``_rebuild_reference_links``).
_SCHEMA_V5 = [
    """CREATE TABLE IF NOT EXISTS s2_records (
        subject_kind VARCHAR NOT NULL CHECK (subject_kind IN ('publication', 'reference')),
        subject_id VARCHAR NOT NULL,
        s2_id VARCHAR, external_ids JSON, oa_pdf_url VARCHAR, citation_count INTEGER,
        match_method VARCHAR CHECK (match_method IN ('doi', 'title')),
        match_score DOUBLE,
        status VARCHAR NOT NULL CHECK (status IN ('found', 'not_found', 'error')),
        fetched_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        request_key VARCHAR,
        PRIMARY KEY(subject_kind, subject_id)
    )""",
    """CREATE TABLE IF NOT EXISTS s2_citing (
        cited_publication_id VARCHAR NOT NULL, s2_id VARCHAR NOT NULL,
        title VARCHAR, year INTEGER, authors JSON, doi VARCHAR,
        fetched_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        PRIMARY KEY(cited_publication_id, s2_id)
    )""",
    "CREATE INDEX IF NOT EXISTS s2_records_s2_id ON s2_records(s2_id)",
]


# Schema v6: S2 citers in the citation graph.  ``s2_citer_links`` identifies each S2
# citer (``s2_id``) with a publication the way ``reference_links`` identifies a
# reference: append-only rows (method, score, origin, confidence, status, supersedes,
# batch); at most one accepted row per s2_id (``accepted_s2_id``, UNIQUE ignores NULL).
# A citer matching no publication gets an ``s2_stub`` publication (id ``s2_<s2_id>``) that
# is never edited, merged or promoted; a later better target supersedes the row and the
# stub, left without accepted rows, is hidden.  ``s2_records.citing_unresolvable`` counts
# citing entries S2 returned without a paperId (they cannot be stored).  Additive only.
_SCHEMA_V6 = [
    "ALTER TABLE s2_records ADD COLUMN IF NOT EXISTS citing_unresolvable INTEGER",
    """CREATE TABLE IF NOT EXISTS s2_citer_links (
        link_id VARCHAR PRIMARY KEY,
        s2_id VARCHAR NOT NULL, publication_id VARCHAR NOT NULL,
        method VARCHAR NOT NULL CHECK (method IN ('doi', 's2_id', 'title_author_year', 'stub')),
        score DOUBLE,
        origin VARCHAR NOT NULL CHECK (origin IN ('s2')),
        confidence VARCHAR CHECK (confidence IN ('exact', 'probable')),
        status VARCHAR NOT NULL CHECK (status IN ('accepted', 'superseded')),
        supersedes VARCHAR, batch_id VARCHAR,
        created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        accepted_s2_id VARCHAR UNIQUE
    )""",
    "CREATE INDEX IF NOT EXISTS s2links_s2_id ON s2_citer_links(s2_id)",
    "CREATE INDEX IF NOT EXISTS s2links_publication ON s2_citer_links(publication_id)",
    # One edge view: printed rows (one per in-text occurrence of an accepted link) plus S2 rows
    # (one per citing/cited pair, only where the citer has no printed edge (linked, cited in text) to the cited paper;
    # occurrence_id/reference_id/handle NULL, link_id = the s2_citer_links row).  Edge-less
    # stubs have no accepted row and so no edge.
    """CREATE OR REPLACE VIEW citation_edges AS
       SELECT o.occurrence_id, o.publication_id AS citing_publication_id,
              r.reference_id, orf.handle, l.publication_id AS cited_publication_id,
              l.link_id, l.method, l.origin, l.confidence, l.score, 'printed' AS source
       FROM citation_occurrences o
       JOIN occurrence_references orf ON orf.occurrence_id = o.occurrence_id
       JOIN bibliography_references r ON r.reference_id = orf.reference_id
       JOIN reference_links l ON l.reference_id = r.reference_id AND l.status = 'accepted'
       JOIN publications p ON p.publication_id = l.publication_id
       UNION ALL
       SELECT NULL, k.publication_id, NULL, NULL, c.cited_publication_id,
              k.link_id, k.method, k.origin, k.confidence, k.score, 's2'
       FROM (SELECT DISTINCT cited_publication_id, s2_id FROM s2_citing) c
       JOIN s2_citer_links k ON k.accepted_s2_id = c.s2_id AND k.status = 'accepted'
       WHERE k.publication_id <> c.cited_publication_id
         -- printed edges are occurrence-based; a linked reference without in-text occurrence keeps its edge via the s2 row
         AND NOT EXISTS (SELECT 1 FROM reference_links l2 JOIN bibliography_references r2 ON r2.reference_id = l2.reference_id
                         JOIN occurrence_references f2 ON f2.reference_id = r2.reference_id
                         WHERE l2.status = 'accepted' AND r2.publication_id = k.publication_id
                           AND l2.publication_id = c.cited_publication_id)""",
    """CREATE OR REPLACE VIEW s2_citer_overlap AS
       SELECT citing_publication_id AS citer, COUNT(DISTINCT cited_publication_id) AS n_seeds,
              list(DISTINCT cited_publication_id ORDER BY cited_publication_id) AS seeds
       FROM citation_edges
       WHERE cited_publication_id IN (SELECT cited_publication_id FROM s2_citing)
       GROUP BY citing_publication_id""",
]


def _rebuild_reference_links(con: Any) -> None:
    """Widen the ``origin`` CHECK of an existing ``reference_links`` table (DuckDB cannot alter a CHECK)."""
    ddl = next(s for s in _SCHEMA_V2 if s.lstrip().startswith("CREATE TABLE IF NOT EXISTS reference_links"))
    con.execute("DROP VIEW IF EXISTS citation_edges")
    for index in ("links_reference", "links_publication", "links_batch"):
        con.execute(f"DROP INDEX IF EXISTS {index}")
    con.execute("ALTER TABLE reference_links RENAME TO reference_links_old")
    con.execute(ddl)
    con.execute("INSERT INTO reference_links SELECT * FROM reference_links_old")
    con.execute("DROP TABLE reference_links_old")
    for s in _SCHEMA_V2:
        if "links_" in s.split("(")[0] and s.startswith("CREATE INDEX") or s.startswith("CREATE OR REPLACE VIEW citation_edges"):
            con.execute(s)


# cited_by(include_contexts=True) returns at most this many contexts per citing reference.
MAX_CONTEXTS_PER_REFERENCE = 3
_LOCK_RETRY_SECONDS = 3.0


S2_TITLE_AGREE = 0.90  # matching.title_sim_band "high" and above
S2_YEAR_WINDOW = matching.YEAR_WINDOW


def _request_key(doi: Any, title_key: Any) -> str:
    return sha256(f"{ids.normalize_doi(doi) or ''}\0{title_key or ''}".encode()).hexdigest()[:16]


def request_key(doi: Any, title: Any) -> str:
    """Hash of the inputs an S2 lookup used; a changed DOI or title invalidates a cached not_found."""
    return _request_key(doi, ids.title_key(title))


def works_agree(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """The one forgiving title rule for S2 evidence: titles agree and nothing contradicts.

    Each side is ``{title, year, authors}`` (authors: printed names, may be empty).
    Titles agree on an equal title key or a high normalized-title similarity.  Only a
    known year further than the matching window or disjoint first-author keys
    contradict; a missing year or author never does.
    """
    left_key, right_key = ids.title_key(left.get("title")), ids.title_key(right.get("title"))
    if not left_key or not right_key:
        return False
    if left_key != right_key:
        best, _ = matching.title_similarity(ids.normalize_title(left.get("title")), ids.normalize_title(right.get("title")))
        if best < S2_TITLE_AGREE:
            return False
    left_year, right_year = ids.year_value(left.get("year")), ids.year_value(right.get("year"))
    if left_year is not None and right_year is not None and abs(left_year - right_year) > S2_YEAR_WINDOW:
        return False
    left_author = set(ids.author_keys(ids.clean_authors(left.get("authors"))))
    right_author = set(ids.author_keys(ids.clean_authors(right.get("authors"))))
    if left_author and right_author and not left_author & right_author:
        return False
    return True


class LinkInvariantError(ValueError):
    """Raised by ``assert_link_invariants`` when the link layer is inconsistent."""


def _rev_publication(target: str, rev_targets: dict[str, str] | None) -> str:
    """Publication a ``rev:<id>`` target publishes as: the revision's re-run target, else ``pub_<id>``."""
    revision = target[4:]
    return (rev_targets or {}).get(revision) or "pub_" + revision


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, default=str)


def _digest(path: Path) -> str:
    hasher = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
    return hasher.hexdigest()


def undo_target_revision(con: Any, publication_id: str, revision_id: str) -> dict[str, Any]:
    """Undo a target-mode finalize: restore the snapshot and mark the revision retired (nothing is deleted)."""
    row = con.execute(
        "SELECT status, CAST(previous_state AS VARCHAR), json_extract_string(provenance, '$.origin') "
        "FROM publication_revisions WHERE publication_id = ? AND revision_id = ?", [publication_id, revision_id],
    ).fetchone()
    if row is None or row[2] != "legacy_rerun":
        raise ValueError(f"{revision_id} is not a legacy_rerun revision of {publication_id}")
    status, previous, _ = row
    if status == "retired":
        return {"undone": False, "reason": "already retired", "publication_id": publication_id, "revision_id": revision_id}
    current = con.execute("SELECT representative_revision_id FROM publications WHERE publication_id = ?", [publication_id]).fetchone()
    if current is None or current[0] != revision_id:
        raise ValueError(f"{revision_id} is not the representative revision of {publication_id}")
    if previous is None:
        raise ValueError(f"{revision_id} has no previous_state snapshot")
    snap = json.loads(previous)
    con.execute(
        "UPDATE publications SET representative_revision_id = ?, state = ?, manifest = CAST(? AS JSON) WHERE publication_id = ?",
        [snap["representative_revision_id"], snap["state"], _json(snap["manifest"]), publication_id],
    )
    con.execute(
        "UPDATE publication_revisions SET status = 'retired' WHERE publication_id = ? AND revision_id = ?",
        [publication_id, revision_id],
    )
    counts = {
        table: con.execute(f"SELECT COUNT(*) FROM {table} WHERE publication_id = ? AND revision_id = ?", [publication_id, revision_id]).fetchone()[0]
        for table in ("sections", "bibliography_references", "citation_occurrences")
    }
    return {"undone": True, "publication_id": publication_id, "revision_id": revision_id,
            "restored_revision_id": snap["representative_revision_id"], "kept_rows": counts}


def _id(prefix: str, *values: str) -> str:
    return prefix + "_" + sha256("\0".join(values).encode()).hexdigest()[:24]


def schema_version(con: Any) -> int:
    """Highest applied schema version, or 0 for a database without ``corpus_schema``."""
    exists = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'corpus_schema'"
    ).fetchone()[0]
    if not exists:
        return 0
    return con.execute("SELECT COALESCE(MAX(version), 0) FROM corpus_schema").fetchone()[0]


REVISION_SCOPE_VERSION = 10


def revision_scope_sql(version: int, alias: str, pub_col: str = "publication_id",
                       revision: str | None = None, publications: str = "publications") -> tuple[str, list[Any]]:
    """The one revision-scope predicate (step 5b reader rule) for rows of ``alias``.

    Below schema v10 it is ``TRUE`` (strict no-op).  At v10 a row is shown only when
    ``alias.revision_id`` equals its publication's (``alias.pub_col``) representative revision,
    or ``revision`` when given (audit override).  ``pub_col`` may be qualified (``o.publication_id``)
    for tables without their own publication_id (section_summaries, citation_contexts).  NULL revision_ids are hidden.
    ``publications`` names the publications table (e.g. ``c.publications`` on an attached corpus).
    Returns ``(sql, params)``; ``params`` belongs at the predicate's position.
    """
    if version < REVISION_SCOPE_VERSION:
        return "TRUE", []
    if revision is not None:
        return f"{alias}.revision_id = ?", [revision]
    return (f"{alias}.revision_id = (SELECT rs_p.representative_revision_id FROM {publications} rs_p "
            f"WHERE rs_p.publication_id = {pub_col if '.' in pub_col else f'{alias}.{pub_col}'})"), []


# Schema v7: everything S2 returns.  ``raw`` holds the full S2 paper object; typed columns
# mirror the useful fields.  ``s2_records`` rows also exist for ``s2_stub`` publications
# (filled from ``s2_citing``; ``match_method`` stays NULL because the v5 CHECK cannot be
# widened without a rebuild).  Additive only.
_S2_PAPER_COLUMNS = (
    ("raw", "JSON"), ("is_open_access", "BOOLEAN"), ("oa_status", "VARCHAR"), ("venue", "VARCHAR"),
    ("publication_date", "VARCHAR"), ("publication_types", "JSON"), ("fields_of_study", "JSON"),
    ("reference_count", "INTEGER"), ("abstract", "VARCHAR"), ("s2_url", "VARCHAR"),
)
_S2_JSON_COLUMNS = ("external_ids", "raw", "publication_types", "fields_of_study")
_S2_VALUE_COLUMNS = ("oa_pdf_url", "citation_count") + tuple(c for c, _ in _S2_PAPER_COLUMNS)
_SCHEMA_V7 = (
    [f"ALTER TABLE s2_records ADD COLUMN IF NOT EXISTS {c} {t}" for c, t in _S2_PAPER_COLUMNS]
    + [f"ALTER TABLE s2_citing ADD COLUMN IF NOT EXISTS {c} {t}"
       for c, t in (("external_ids", "JSON"), ("oa_pdf_url", "VARCHAR"), ("citation_count", "INTEGER")) + _S2_PAPER_COLUMNS]
)


# Schema v8: publications.state was written with the workflow status; backfill it once.
_SCHEMA_V8 = [
    "UPDATE publications SET state = 'finalized' WHERE state IN ('ready_to_finalize', 'ready_to_finalize_with_warnings')",
]


# Schema v9: legacy carry-over and identity review (see .memory/legacy-carryover-plan.md
# "Schema v9" and legacy-identity-review-plan.md section 2d).  Applied to an existing
# corpus ONLY by ``CorpusStore.upgrade_schema`` (backup first); fresh databases get it at
# creation.  Keys:
# - Full text (user decision 2026-11-09, option A): ``publication_lines`` holds ONE ROW PER
#   LINE, PK(publication_id, revision_id, line_no); lines are exactly
#   ``patch.addressed_units(normalized.txt)`` (1-based, ``line_no`` = the ``L<n>`` anchor of
#   source_units), raw with markers kept (readers strip them).  ``publication_texts`` is a
#   small header per stored text, PK(publication_id, revision_id): source, n_lines, sha256 of
#   the whole file, provenance.  Legacy texts are NOT copied: ``read_publication_lines`` serves
#   ``legacy_pub_<id>`` from the ``legacy_papers`` replica (split on "\n" like
#   addressed_units).  Only ``store_publication_text`` / ``read_publication_lines`` /
#   ``publication_text_info`` touch these tables (plus ``remove_publication``'s delete).
# - ``section_texts``: PK ``section_id`` (one raw/clean text per section).
# - ``identity_reviews``: surrogate ``review_id``; ``pair_id`` repeats across batches and
#   superseded rows.  ``identifier_history``: surrogate ``history_id`` (append-only).
# - ``publication_relations`` is rebuilt (DuckDB cannot alter a CHECK): the first five
#   columns keep their v8 order; new ``relation_id`` PK, ``status`` ('accepted'|'superseded'),
#   ``supersedes``, ``origin``, ``confidence``, ``created_at``, and ``accepted_key``
#   (= publication_id|related|kind while accepted, NULL once superseded; UNIQUE ignores NULL,
#   like ``reference_links.accepted_reference_id``).  Existing rows become accepted,
#   origin = provenance.origin or 'legacy'.
# - ``publications.state`` and ``section_summaries.status`` have no CHECK, so 'retired' and
#   'legacy_placeholder' need no DDL.  ``link_batches`` is rebuilt to allow 'identity_review'.
_PUBLICATION_RELATIONS_V9 = """CREATE TABLE publication_relations (
        publication_id VARCHAR NOT NULL, related_publication_id VARCHAR NOT NULL,
        kind VARCHAR NOT NULL CHECK (kind IN ('same_work', 'not_same_work', 'legacy_alias_reviewed')),
        batch_id VARCHAR, provenance JSON,
        relation_id VARCHAR PRIMARY KEY DEFAULT ('rel_' || CAST(gen_random_uuid() AS VARCHAR)),
        status VARCHAR NOT NULL DEFAULT 'accepted' CHECK (status IN ('accepted', 'superseded')),
        supersedes VARCHAR, origin VARCHAR, confidence VARCHAR,
        created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        accepted_key VARCHAR UNIQUE
    )"""
_LINK_BATCHES_V9 = """CREATE TABLE link_batches (
        batch_id VARCHAR PRIMARY KEY,
        kind VARCHAR NOT NULL CHECK (kind IN ('finalize', 'legacy_import', 'correction', 'relink', 'identity_review')),
        revision_id VARCHAR, state VARCHAR NOT NULL DEFAULT 'committed',
        counts JSON, created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
    )"""
_SCHEMA_V9 = [
    """CREATE TABLE IF NOT EXISTS publication_texts (
        publication_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL,
        source VARCHAR NOT NULL CHECK (source IN ('pipeline')),
        n_lines INTEGER NOT NULL, sha256 VARCHAR NOT NULL, provenance JSON,
        created_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
        PRIMARY KEY(publication_id, revision_id)
    )""",
    """CREATE TABLE IF NOT EXISTS publication_lines (
        publication_id VARCHAR NOT NULL, revision_id VARCHAR NOT NULL,
        line_no INTEGER NOT NULL, text VARCHAR NOT NULL,
        PRIMARY KEY(publication_id, revision_id, line_no)
    )""",
    """CREATE TABLE IF NOT EXISTS section_texts (
        section_id VARCHAR PRIMARY KEY, raw VARCHAR, clean VARCHAR, flags JSON, provenance JSON
    )""",
    "ALTER TABLE publications ADD COLUMN IF NOT EXISTS abstract VARCHAR",
    "ALTER TABLE publications ADD COLUMN IF NOT EXISTS venue VARCHAR",
    "ALTER TABLE publication_authors ADD COLUMN IF NOT EXISTS legacy_author_id VARCHAR",
    # Section hierarchy from structure.records.json (level 1 = body heading, 2 = its subsection,
    # NULL = unknown; parent_section_id = corpus section_id of the parent, NULL for level 1/unknown).
    "ALTER TABLE sections ADD COLUMN IF NOT EXISTS level INTEGER",
    "ALTER TABLE sections ADD COLUMN IF NOT EXISTS parent_section_id VARCHAR",
    """CREATE TABLE IF NOT EXISTS legacy_author_variants (
        legacy_author_id VARCHAR PRIMARY KEY, canonical_name VARCHAR, type VARCHAR,
        name_variants JSON, paper_count INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS identity_reviews (
        review_id VARCHAR PRIMARY KEY, pair_id VARCHAR NOT NULL,
        a VARCHAR NOT NULL, b VARCHAR NOT NULL, band VARCHAR, decision VARCHAR,
        confidence VARCHAR, reason TEXT, origin VARCHAR, batch_id VARCHAR,
        status VARCHAR NOT NULL CHECK (status IN ('accepted', 'superseded')),
        supersedes VARCHAR, details JSON,
        created_at TIMESTAMP NOT NULL DEFAULT current_timestamp
    )""",
    "CREATE INDEX IF NOT EXISTS idreviews_pair ON identity_reviews(pair_id)",
    "CREATE INDEX IF NOT EXISTS idreviews_batch ON identity_reviews(batch_id)",
    """CREATE TABLE IF NOT EXISTS identifier_history (
        history_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
        scheme VARCHAR NOT NULL, value VARCHAR NOT NULL, action VARCHAR NOT NULL,
        batch_id VARCHAR, "at" TIMESTAMP NOT NULL DEFAULT current_timestamp
    )""",
    "CREATE INDEX IF NOT EXISTS idhistory_publication ON identifier_history(publication_id)",
]


_REVISION_STATUS_DDL = (
    "ALTER TABLE publication_revisions ADD COLUMN IF NOT EXISTS status VARCHAR DEFAULT 'active'",
    "ALTER TABLE publication_revisions ADD COLUMN IF NOT EXISTS previous_state JSON",
)
_V10_SCOPED_TABLES = ("sections", "section_summaries", "citation_contexts")
_BIBLIOGRAPHY_REFERENCES_V10 = """CREATE TABLE bibliography_references (
        reference_id VARCHAR PRIMARY KEY, publication_id VARCHAR NOT NULL,
        handle VARCHAR NOT NULL, printed_text TEXT, fields JSON NOT NULL,
        source_units JSON, status VARCHAR NOT NULL, provenance JSON NOT NULL,
        revision_id VARCHAR,
        UNIQUE(publication_id, revision_id, handle)
    )"""
_BIBLIOGRAPHY_REFERENCES_COPY_V10 = """INSERT INTO bibliography_references
       SELECT r.reference_id, r.publication_id, r.handle, r.printed_text, r.fields, r.source_units, r.status,
              r.provenance, p.representative_revision_id
       FROM bibliography_references_v9 r LEFT JOIN publications p USING (publication_id)"""
_DOCUMENT_SUMMARIES_V10 = """CREATE TABLE document_summaries (
        publication_id VARCHAR NOT NULL, summary TEXT, evidence JSON NOT NULL,
        status VARCHAR NOT NULL, provenance JSON NOT NULL, revision_id VARCHAR NOT NULL,
        PRIMARY KEY (publication_id, revision_id)
    )"""
# Backfill: every row gets its publication's representative_revision_id (section_summaries via
# sections, citation_contexts via its occurrence's publication).  Run in this order.
_V10_BACKFILL = [
    """UPDATE sections SET revision_id = p.representative_revision_id FROM publications p
       WHERE p.publication_id = sections.publication_id AND sections.revision_id IS NULL""",
    """UPDATE section_summaries SET revision_id = s.revision_id FROM sections s
       WHERE s.section_id = section_summaries.section_id AND section_summaries.revision_id IS NULL""",
    """UPDATE citation_contexts SET revision_id = p.representative_revision_id
       FROM citation_occurrences o JOIN publications p ON p.publication_id = o.publication_id
       WHERE o.occurrence_id = citation_contexts.occurrence_id AND citation_contexts.revision_id IS NULL""",
]
_DOCUMENT_SUMMARIES_COPY_V10 = """INSERT INTO document_summaries(publication_id, summary, evidence, status, provenance, revision_id)
       SELECT d.publication_id, d.summary, d.evidence, d.status, d.provenance,
              COALESCE(p.representative_revision_id, 'unscoped:' || d.publication_id)
       FROM document_summaries_v9 d LEFT JOIN publications p USING (publication_id)"""


def _view_ddl(name: str) -> str:
    """Latest ``CREATE OR REPLACE VIEW <name>`` statement from the v2..v8 schema lists."""
    found = [st for lst in (_SCHEMA_V2, _SCHEMA_V6, list(_SCHEMA_V7), _SCHEMA_V8)
             for st in lst if st.lstrip().startswith(f"CREATE OR REPLACE VIEW {name} ")]
    return found[-1]


def _citation_edges_v10() -> str:
    """citation_edges restricted to the citing publication's representative revision's references."""
    ddl = _view_ddl("citation_edges")
    ddl = ddl.replace(
        "JOIN publications p ON p.publication_id = l.publication_id\n       UNION ALL",
        "JOIN publications p ON p.publication_id = l.publication_id\n"
        "       JOIN publications cp ON cp.publication_id = o.publication_id AND r.revision_id = cp.representative_revision_id\n"
        "       UNION ALL", 1)
    ddl = ddl.replace(
        "AND r2.publication_id = k.publication_id",
        "AND r2.publication_id = k.publication_id\n"
        "                           AND r2.revision_id = (SELECT kp.representative_revision_id FROM publications kp WHERE kp.publication_id = k.publication_id)", 1)
    assert ddl.count("representative_revision_id") == 2, "citation_edges DDL changed; update _citation_edges_v10"
    return ddl


def _schema_v10_plan() -> list[str]:
    return [
        "DROP VIEW s2_citer_overlap, citation_edges",
        *(f"ALTER TABLE {t} ADD COLUMN IF NOT EXISTS revision_id VARCHAR" for t in _V10_SCOPED_TABLES),
        *_REVISION_STATUS_DDL,
        "-- backfill revision_id from the publication's representative_revision_id", *_V10_BACKFILL,
        "-- rebuild bibliography_references (UNIQUE becomes publication_id, revision_id, handle; copy all rows)",
        _BIBLIOGRAPHY_REFERENCES_V10, _BIBLIOGRAPHY_REFERENCES_COPY_V10,
        "-- rebuild document_summaries (PK becomes publication_id, revision_id; copy all rows)",
        _DOCUMENT_SUMMARIES_V10, _DOCUMENT_SUMMARIES_COPY_V10,
        "-- recreate citation_edges (revision-aware) and s2_citer_overlap",
        _citation_edges_v10(), _view_ddl("s2_citer_overlap"),
        "INSERT INTO corpus_schema VALUES (10, current_timestamp)",
    ]


def _apply_v10(con: Any) -> None:
    """The v10 step inside the caller's transaction; copy-rebuilds keep every row.

    The views over bibliography_references are dropped first and recreated (revision-aware) at the end.
    """
    con.execute("DROP VIEW IF EXISTS s2_citer_overlap")
    con.execute("DROP VIEW IF EXISTS citation_edges")
    for table in _V10_SCOPED_TABLES:
        con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS revision_id VARCHAR")
    for statement in _REVISION_STATUS_DDL:
        con.execute(statement)
    for statement in _V10_BACKFILL:
        con.execute(statement)
    con.execute("DROP INDEX IF EXISTS corpus_references_publication")
    con.execute("ALTER TABLE bibliography_references RENAME TO bibliography_references_v9")
    con.execute(_BIBLIOGRAPHY_REFERENCES_V10)
    con.execute(_BIBLIOGRAPHY_REFERENCES_COPY_V10)
    con.execute("DROP TABLE bibliography_references_v9")
    con.execute("CREATE INDEX IF NOT EXISTS corpus_references_publication ON bibliography_references(publication_id)")
    con.execute("ALTER TABLE document_summaries RENAME TO document_summaries_v9")
    con.execute(_DOCUMENT_SUMMARIES_V10)
    con.execute(_DOCUMENT_SUMMARIES_COPY_V10)
    con.execute("DROP TABLE document_summaries_v9")
    con.execute(_citation_edges_v10())
    con.execute(_view_ddl("s2_citer_overlap"))
    con.execute("INSERT INTO corpus_schema VALUES (10, current_timestamp) ON CONFLICT DO NOTHING")


def _schema_v9_plan() -> list[str]:
    """Every statement the v9 step runs, in order (for ``--dry-run``)."""
    return list(_SCHEMA_V9) + [
        "-- rebuild publication_relations (copy existing rows as accepted)", _PUBLICATION_RELATIONS_V9,
        "CREATE INDEX relations_related ON publication_relations(related_publication_id)",
        "-- rebuild link_batches (kind CHECK gains 'identity_review')", _LINK_BATCHES_V9,
        "INSERT INTO corpus_schema VALUES (9, current_timestamp)",
    ]


def _apply_v9(con: Any) -> None:
    """The v9 step inside the caller's transaction; copy-rebuilds keep every row."""
    for statement in _SCHEMA_V9:
        con.execute(statement)
    con.execute("DROP INDEX IF EXISTS relations_related")
    con.execute("ALTER TABLE publication_relations RENAME TO publication_relations_v8")
    con.execute(_PUBLICATION_RELATIONS_V9)
    con.execute(
        """INSERT INTO publication_relations(publication_id, related_publication_id, kind, batch_id, provenance,
                                             relation_id, status, origin, accepted_key)
           SELECT publication_id, related_publication_id, kind, batch_id, provenance,
                  'rel_' || substr(sha256(publication_id || chr(0) || related_publication_id || chr(0) || kind), 1, 24),
                  'accepted', COALESCE(json_extract_string(provenance, '$.origin'), 'legacy'),
                  publication_id || '|' || related_publication_id || '|' || kind
           FROM publication_relations_v8"""
    )
    con.execute("DROP TABLE publication_relations_v8")
    con.execute("CREATE INDEX relations_related ON publication_relations(related_publication_id)")
    con.execute("ALTER TABLE link_batches RENAME TO link_batches_v8")
    con.execute(_LINK_BATCHES_V9)
    con.execute("INSERT INTO link_batches SELECT * FROM link_batches_v8")
    con.execute("DROP TABLE link_batches_v8")
    con.execute("INSERT INTO corpus_schema VALUES (9, current_timestamp) ON CONFLICT DO NOTHING")


# Characters ``str.strip()`` removes (ASCII/Latin-1 part): a legacy text of only these is "no text".
_STRIP_CHARS_SQL = "chr(32)||chr(9)||chr(10)||chr(11)||chr(12)||chr(13)||chr(28)||chr(29)||chr(30)||chr(31)||chr(133)||chr(160)"


_RERUN_SQL = ("EXISTS (SELECT 1 FROM publication_revisions rr WHERE rr.publication_id = {pub} "
              "AND json_extract_string(rr.provenance, '$.origin') = 'legacy_rerun')")


def _ensure_text_lines_view(con: Any) -> None:
    """(Re)create ``text_lines(publication_id, revision_id, line_no, text)`` on a v9 corpus.

    Serves exactly what ``read_publication_lines`` serves: per publication the one stored
    revision ``publication_text_info`` picks (pipeline ``publication_lines``), plus, for
    ``legacy_pub_<id>`` without stored text, the ``legacy_papers.raw_text`` lines (one trailing
    "\\n" dropped, split on "\\n" only, whitespace-only texts absent).  The legacy branch exists
    only while ``legacy_papers`` does.  Called on every migrate at schema >= 9.
    """
    chosen = """
        SELECT l.publication_id, l.revision_id, CAST(l.line_no AS INTEGER) AS line_no, l.text
        FROM publication_lines l
        JOIN (
            SELECT publication_id, revision_id FROM (
                SELECT t.publication_id, t.revision_id, row_number() OVER (
                    PARTITION BY t.publication_id
                    ORDER BY (t.revision_id = p.representative_revision_id) DESC, t.created_at DESC) AS rn
                FROM publication_texts t LEFT JOIN publications p USING (publication_id)
            ) WHERE rn = 1
        ) c USING (publication_id, revision_id)"""
    branches = [chosen]
    if con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'legacy_papers'").fetchone()[0]:
        branches.append(f"""
        SELECT s.publication_id, s.revision_id, CAST(generate_subscripts(s.parts, 1) AS INTEGER), unnest(s.parts)
        FROM (
            SELECT 'legacy_pub_' || lp.paper_id AS publication_id, 'legacy:' || lp.paper_id AS revision_id,
                   string_split(CASE WHEN suffix(lp.raw_text, chr(10))
                                     THEN left(lp.raw_text, length(lp.raw_text) - 1) ELSE lp.raw_text END, chr(10)) AS parts
            FROM legacy_papers lp
            LEFT JOIN publications p ON p.publication_id = 'legacy_pub_' || lp.paper_id
            WHERE lp.paper_id IS NOT NULL AND lp.raw_text IS NOT NULL
              AND trim(lp.raw_text, {_STRIP_CHARS_SQL}) <> ''
              AND (NOT EXISTS (SELECT 1 FROM publication_texts t WHERE t.publication_id = 'legacy_pub_' || lp.paper_id)
                   OR {_RERUN_SQL.format(pub="'legacy_pub_' || lp.paper_id")})
        ) s""")
    has_own = bool(branches[1:])
    if con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'legacy_papers_archive'").fetchone()[0]:
        # Archive fallbacks, same order as _legacy_raw_text: manifest.legacy_text_from, then the archive row with the same id.
        own_blank = (f"AND NOT EXISTS (SELECT 1 FROM legacy_papers lp WHERE 'legacy_pub_' || lp.paper_id = p.publication_id "
                     f"AND lp.raw_text IS NOT NULL AND trim(lp.raw_text, {_STRIP_CHARS_SQL}) <> '')") if has_own else ""
        branches.append(f"""
        SELECT s.publication_id, s.revision_id, CAST(generate_subscripts(s.parts, 1) AS INTEGER), unnest(s.parts)
        FROM (
            SELECT q.publication_id, q.revision_id,
                   string_split(CASE WHEN suffix(q.raw, chr(10)) THEN left(q.raw, length(q.raw) - 1) ELSE q.raw END, chr(10)) AS parts
            FROM (
                SELECT p.publication_id,
                       COALESCE((SELECT min(v.revision_id) FROM publication_revisions v
                                 WHERE v.publication_id = p.publication_id AND v.revision_id LIKE 'legacy:%'),
                                p.representative_revision_id) AS revision_id,
                       CASE WHEN a1.raw_text IS NOT NULL AND trim(a1.raw_text, {_STRIP_CHARS_SQL}) <> '' THEN a1.raw_text
                            WHEN a2.raw_text IS NOT NULL AND trim(a2.raw_text, {_STRIP_CHARS_SQL}) <> '' THEN a2.raw_text END AS raw
                FROM publications p
                LEFT JOIN legacy_papers_archive a1 ON a1.paper_id = json_extract_string(p.manifest, '$.legacy_text_from')
                LEFT JOIN legacy_papers_archive a2 ON 'legacy_pub_' || a2.paper_id = p.publication_id
                WHERE p.publication_id LIKE 'legacy_pub_%' {own_blank}
                  AND (NOT EXISTS (SELECT 1 FROM publication_texts t WHERE t.publication_id = p.publication_id)
                       OR {_RERUN_SQL.format(pub="p.publication_id")})
            ) q WHERE q.raw IS NOT NULL
        ) s""")
    con.execute("CREATE OR REPLACE VIEW text_lines AS " + " UNION ALL ".join(branches))


def s2_paper_columns(paper: dict[str, Any]) -> dict[str, Any]:
    """Typed columns (plus ``raw``) for one S2 paper object; absent fields stay None."""
    oa = paper.get("openAccessPdf") if isinstance(paper.get("openAccessPdf"), dict) else {}
    venue = paper.get("venue") or (paper.get("publicationVenue") or {}).get("name") or (paper.get("journal") or {}).get("name")
    return {
        "external_ids": paper.get("externalIds") or {}, "oa_pdf_url": oa.get("url") or None,
        "citation_count": paper.get("citationCount"), "is_open_access": paper.get("isOpenAccess"),
        "oa_status": oa.get("status"), "venue": venue or None, "publication_date": paper.get("publicationDate"),
        "publication_types": paper.get("publicationTypes"), "fields_of_study": paper.get("fieldsOfStudy"),
        "reference_count": paper.get("referenceCount"), "abstract": paper.get("abstract"),
        "s2_url": paper.get("url"), "raw": paper,
    }


def _s2_values(cols: dict[str, Any], names: tuple[str, ...]) -> list[Any]:
    out = []
    for name in names:
        value = cols.get(name)
        out.append(_json(value) if name in _S2_JSON_COLUMNS and value is not None else value)
    return out


def _s2_placeholders(names: tuple[str, ...]) -> str:
    return ", ".join("CAST(? AS JSON)" if n in _S2_JSON_COLUMNS else "?" for n in names)


_SECTION_SUFFIX = re.compile(r"_(\d+)$")


def _section_ordinal(items: list[dict[str, Any]], position: int) -> int:
    """Ordinal of ``items[position - 1]``, independent of list position where ids allow it.

    ``sec_<rev>_<n>`` gives n (headings 1..n; the front_matter section ``sec_<rev>_0`` gives 0).
    Without a parsable id: position - 1 when the list starts with a front_matter section, else
    position (the rule before front_matter existed).
    """
    item = items[position - 1]
    if (match := _SECTION_SUFFIX.search(str(item.get("section_id") or ""))) is not None:
        return int(match.group(1))
    if items and items[0].get("role") == "front_matter":
        return position - 1
    return position


def _migrate(con: Any, target: int | None = None) -> None:
    """Idempotent, version-gated upgrade (v1 tables unchanged).

    ``target=None`` is the connect path: a fresh database goes to ``SCHEMA_VERSION``,
    an existing one only up to ``AUTO_MIGRATE_MAX`` (never v9 behind the user's back).
    """
    current = schema_version(con)
    if current > SCHEMA_VERSION:
        raise RuntimeError(f"corpus schema v{current} is newer than supported v{SCHEMA_VERSION}")
    if target is None:
        target = SCHEMA_VERSION if current == 0 else max(current, AUTO_MIGRATE_MAX)
    con.execute(_SCHEMA_V1)
    for column in ("details JSON", "purpose VARCHAR", "stance VARCHAR", "claim TEXT", "confidence VARCHAR"):
        try:
            con.execute(f"ALTER TABLE citation_contexts ADD COLUMN {column}")
        except duckdb.CatalogException:
            pass
    con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp) ON CONFLICT DO NOTHING")
    if current >= target:
        if current >= 9:
            _ensure_text_lines_view(con)
        return
    con.execute("BEGIN TRANSACTION")
    try:
        if current < 2:
            for statement in _SCHEMA_V2:
                con.execute(statement)
            con.execute("INSERT INTO corpus_schema VALUES (2, current_timestamp) ON CONFLICT DO NOTHING")
        for statement in _SCHEMA_V3:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (3, current_timestamp) ON CONFLICT DO NOTHING")
        for statement in _SCHEMA_V4:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (4, current_timestamp) ON CONFLICT DO NOTHING")
        if 2 <= current < 5:
            _rebuild_reference_links(con)
        for statement in _SCHEMA_V5:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (5, current_timestamp) ON CONFLICT DO NOTHING")
        for statement in _SCHEMA_V6:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (6, current_timestamp) ON CONFLICT DO NOTHING")
        for statement in _SCHEMA_V7:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (7, current_timestamp) ON CONFLICT DO NOTHING")
        for statement in _SCHEMA_V8:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (8, current_timestamp) ON CONFLICT DO NOTHING")
        if target >= 9 and current < 9:
            _apply_v9(con)
        if target >= 10 and current < 10:
            _apply_v10(con)
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    if target >= 9:
        _ensure_text_lines_view(con)


def text_lines(text: str) -> list[str]:
    """Lines of a text exactly as ``patch.addressed_units`` gives them (``[L#] `` removed).

    Unaddressed (legacy) text is split the same way: one trailing newline dropped, then "\n".
    """
    try:
        return addressed_units(text)
    except Exception:  # legacy raw text has no [L#] addresses
        return text.removesuffix("\n").split("\n") if text else []


def store_publication_text(
    con: Any, publication_id: str, revision_id: str, role: str, source: str,
    legacy_key: str | None, text: str, provenance: dict[str, Any] | None = None, *, replace: bool = True,
) -> bool:
    """Store one pipeline text (v9) as lines in the caller's transaction; True if written.

    The ONLY writer of text storage.  ``role`` must be 'primary' and ``source`` 'pipeline';
    ``legacy_key`` must be None (legacy text is read from the replica, never copied).
    An existing (publication_id, revision_id) text is replaced, or kept with ``replace=False``.
    """
    if role != "primary" or source != "pipeline" or legacy_key is not None:
        raise ValueError("only primary pipeline texts are stored; legacy text is read from legacy_papers")
    key = [publication_id, revision_id]
    if con.execute("SELECT 1 FROM publication_texts WHERE publication_id = ? AND revision_id = ?", key).fetchone():
        if not replace:
            return False
        con.execute("DELETE FROM publication_lines WHERE publication_id = ? AND revision_id = ?", key)
        con.execute("DELETE FROM publication_texts WHERE publication_id = ? AND revision_id = ?", key)
    lines = text_lines(text)
    con.execute(
        """INSERT INTO publication_texts(publication_id, revision_id, source, n_lines, sha256, provenance)
           VALUES (?, ?, ?, ?, ?, CAST(? AS JSON))""",
        [publication_id, revision_id, source, len(lines), sha256(text.encode()).hexdigest(), _json(provenance or {})],
    )
    _batched(con, "INSERT INTO publication_lines(publication_id, revision_id, line_no, text)", "(?, ?, ?, ?)",
             [[publication_id, revision_id, n, line] for n, line in enumerate(lines, 1)])
    return True


def _legacy_raw_text(con: Any, publication_id: str) -> str | None:
    """Legacy text of ``legacy_pub_<id>``: its own legacy_papers.raw_text; else the archive row named by
    manifest.legacy_text_from; else the archive row with the same id (a split-off publication)."""
    if not publication_id.startswith("legacy_pub_"):
        return None
    tables = {r[0] for r in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_name IN ('legacy_papers', 'legacy_papers_archive')").fetchall()}
    paper_id = publication_id.removeprefix("legacy_pub_")
    if "legacy_papers" in tables:
        row = con.execute("SELECT raw_text FROM legacy_papers WHERE paper_id = ?", [paper_id]).fetchone()
        if row and row[0] and str(row[0]).strip():
            return row[0]
    if "legacy_papers_archive" not in tables:
        return None
    pointer = con.execute("SELECT json_extract_string(manifest, '$.legacy_text_from') FROM publications WHERE publication_id = ?",
                          [publication_id]).fetchone()
    for archive_id in ([pointer[0]] if pointer and pointer[0] else []) + [paper_id]:
        row = con.execute("SELECT raw_text FROM legacy_papers_archive WHERE paper_id = ?", [archive_id]).fetchone()
        if row and row[0] and str(row[0]).strip():
            return row[0]
    return None


def publication_text_info(con: Any, publication_id: str, *, revision_id: str | None = None,
                          role: str = "primary") -> dict[str, Any] | None:
    """Which text ``read_publication_lines`` serves: {revision_id, source, n_lines}, or None.

    Stored pipeline text first (the given revision, else the representative one, else the
    latest); then, for ``legacy_pub_<id>``, the legacy_papers replica.  None before v9.
    """
    if role != "primary" or schema_version(con) < 9:
        return None
    row = con.execute(
        """SELECT t.revision_id, t.source, t.n_lines FROM publication_texts t
           LEFT JOIN publications p USING(publication_id)
           WHERE t.publication_id = ? AND (? IS NULL OR t.revision_id = ?)
             -- a pub whose representative is a legacy revision (e.g. after a re-run undo) reads its legacy text,
             -- never a retired pipeline revision's
             AND (? IS NOT NULL OR p.representative_revision_id IS NULL
                  OR NOT starts_with(p.representative_revision_id, 'legacy:') OR t.revision_id = p.representative_revision_id)
           ORDER BY (t.revision_id = p.representative_revision_id) DESC, t.created_at DESC LIMIT 1""",
        [publication_id, revision_id, revision_id, revision_id],
    ).fetchone()
    if row is not None:
        return dict(zip(("revision_id", "source", "n_lines"), row))
    legacy_ok = revision_id is None or revision_id.startswith("legacy:")
    raw = _legacy_raw_text(con, publication_id) if legacy_ok else None
    if raw is None:
        return None
    rep = con.execute("SELECT representative_revision_id FROM publications WHERE publication_id = ?",
                      [publication_id]).fetchone()
    rev = revision_id or (rep[0] if rep else None)
    return {"revision_id": rev, "source": "legacy_papers", "n_lines": len(text_lines(raw))}


def read_publication_lines(
    con: Any, publication_id: str, start: int | None = None, end: int | None = None, *,
    revision_id: str | None = None, role: str = "primary",
) -> list[tuple[int, str]]:
    """``[(line_no, raw line)]`` for lines start..end (1-based, inclusive); [] when there is no text.

    The ONLY reader of text storage: a BETWEEN over ``publication_lines``, or the legacy replica.
    """
    info = publication_text_info(con, publication_id, revision_id=revision_id, role=role)
    if info is None:
        return []
    lo, hi = start or 1, end or info["n_lines"]
    if info["source"] == "legacy_papers":
        lines = text_lines(_legacy_raw_text(con, publication_id) or "")
        return [(n, lines[n - 1]) for n in range(max(lo, 1), min(hi, len(lines)) + 1)]
    return [tuple(r) for r in con.execute(
        """SELECT line_no, text FROM publication_lines
           WHERE publication_id = ? AND revision_id = ? AND line_no BETWEEN ? AND ? ORDER BY line_no""",
        [publication_id, info["revision_id"], lo, hi],
    ).fetchall()]

def add_reference_link(
    con: Any,
    *,
    reference_id: str,
    publication_id: str,
    method: str,
    origin: str,
    score: float | None = None,
    confidence: str | None = None,
    batch_id: str | None = None,
    link_id: str | None = None,
    supersede: bool = False,
) -> str:
    """Insert an accepted link inside the caller's transaction and return its ``link_id``.

    If the reference already has an accepted link, ``supersede=True`` marks it
    superseded (never edited otherwise or deleted) and records it in
    ``supersedes``; without it a ``ValueError`` is raised.
    """
    existing = con.execute(
        "SELECT link_id FROM reference_links WHERE accepted_reference_id = ?", [reference_id]
    ).fetchone()
    superseded = None
    if existing is not None:
        if not supersede:
            raise ValueError(f"reference {reference_id} already has an accepted link")
        superseded = existing[0]
        con.execute(
            "UPDATE reference_links SET status = 'superseded', accepted_reference_id = NULL WHERE link_id = ?",
            [superseded],
        )
    link_id = link_id or _id("link", reference_id, publication_id, batch_id or "", superseded or "")
    con.execute(
        """INSERT INTO reference_links(link_id, reference_id, publication_id, method, score, origin,
                                       confidence, status, supersedes, batch_id, accepted_reference_id)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'accepted', ?, ?, ?)""",
        [link_id, reference_id, publication_id, method, score, origin, confidence, superseded, batch_id, reference_id],
    )
    return link_id


_CITER_RANK = {"doi": 3, "s2_id": 3, "title_author_year": 2, "stub": 1}


def add_s2_citer_link(
    con: Any, *, s2_id: str, publication_id: str, method: str, confidence: str | None,
    score: float | None = None, batch_id: str | None = None, supersede: bool = False,
) -> str:
    """Insert an accepted ``s2_citer_links`` row in the caller's transaction (append-only, like ``add_reference_link``)."""
    existing = con.execute("SELECT link_id FROM s2_citer_links WHERE accepted_s2_id = ?", [s2_id]).fetchone()
    superseded = None
    if existing is not None:
        if not supersede:
            raise ValueError(f"S2 citer {s2_id} already has an accepted identification")
        superseded = existing[0]
        con.execute("UPDATE s2_citer_links SET status = 'superseded', accepted_s2_id = NULL WHERE link_id = ?", [superseded])
    link_id = _id("s2link", s2_id, publication_id, batch_id or "", superseded or "")
    con.execute(
        """INSERT INTO s2_citer_links(link_id, s2_id, publication_id, method, score, origin, confidence,
                                      status, supersedes, batch_id, accepted_s2_id)
           VALUES (?, ?, ?, ?, ?, 's2', ?, 'accepted', ?, ?, ?)""",
        [link_id, s2_id, publication_id, method, score, confidence, superseded, batch_id, s2_id],
    )
    return link_id


_ID_SCHEMES = ("doi", "arxiv", "s2", "pmid", "pmcid", "legacy_id")


def _normalize_identifier(scheme: str, value: Any) -> str | None:
    if scheme == "doi":
        return ids.normalize_doi(value)
    if scheme == "arxiv":
        return ids.normalize_arxiv(value)
    if scheme not in _ID_SCHEMES:
        raise ValueError(f"unknown identifier scheme: {scheme}")
    text = str(value).strip() if value is not None else ""
    if scheme in {"s2", "pmcid"}:
        text = text.lower()
    return text or None


def _batched(con: Any, insert_sql: str, row_template: str, rows: list[list[Any]], size: int = 400) -> None:
    """Multi-row ``INSERT ... VALUES``; ``executemany`` allocates a chunk per row and exhausts memory."""
    for start in range(0, len(rows), size):
        chunk = rows[start:start + size]
        con.execute(
            insert_sql + " VALUES " + ", ".join([row_template] * len(chunk)),
            [value for row in chunk for value in row],
        )


def _with_sidecar_identifiers(
    own: tuple[dict[str, str], str], revision_dir: Path
) -> tuple[dict[str, str], str]:
    """Add the arXiv and S2 ids of an ``arxiv_fetch`` sidecar (``source.meta.json``) to the own identifiers."""
    found, source = own
    path = revision_dir / "source.meta.json"
    if not path.is_file():
        return own
    try:
        meta = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return own
    extra: dict[str, str] = {}
    if arxiv := ids.normalize_arxiv(meta.get("arxiv_id")):
        extra["arxiv"] = arxiv
    if meta.get("s2_id"):
        extra["s2"] = str(meta["s2_id"])
    return {**extra, **found}, source


def classify_publication_identifiers(
    con: Any | None, rows: list[tuple[str, str, Any]]
) -> tuple[list[tuple[str, str, str]], int, list[dict[str, Any]]]:
    """Split ``(publication_id, scheme, raw_value)`` rows into insertable, existing and conflicting.

    Values are normalized; empty ones are dropped.  The first row for a
    ``(scheme, value)`` wins; a later row for another publication, or a row
    that collides with a stored identifier of another publication, is a
    conflict (reported, never raised).  ``con`` may be ``None`` or lack the v2
    tables (a dry run on a v1 file).  Returns ``(insertable, existing_count, conflicts)``.
    """
    stored: dict[tuple[str, str], str] = {}
    if con is not None and "publication_identifiers" in {
        r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()
    }:
        for scheme, value, publication_id in con.execute(
            "SELECT scheme, value, publication_id FROM publication_identifiers"
        ).fetchall():
            stored[(scheme, value)] = publication_id
    seen: dict[tuple[str, str], str] = {}
    insertable: list[tuple[str, str, str]] = []
    existing = 0
    conflicts: list[dict[str, Any]] = []
    for publication_id, scheme, raw in rows:
        value = _normalize_identifier(scheme, raw)
        if value is None:
            continue
        key = (scheme, value)
        owner = stored.get(key) or seen.get(key)
        if owner is None:
            seen[key] = publication_id
            insertable.append((publication_id, scheme, value))
        elif owner == publication_id:
            if key in stored:
                existing += 1
        else:
            conflicts.append({"scheme": scheme, "value": value, "publication_id": publication_id, "existing_publication_id": owner})
    return insertable, existing, conflicts


def write_publication_identifiers(
    con: Any,
    publication_id: str,
    identifiers: dict[str, Any],
    source: str | None = None,
    provenance: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Store ``{scheme: value | [values]}`` for one publication (normalized, idempotent).

    A value already owned by another publication is not stored; it is returned
    under ``conflicts`` instead of raising.  Returns ``{"inserted": n, "existing": n, "conflicts": [...]}``.
    """
    return write_identifier_rows(
        con,
        [(publication_id, scheme, v) for scheme, value in identifiers.items()
         for v in (value if isinstance(value, (list, tuple, set)) else [value])],
        source,
        provenance,
    )


def write_identifier_rows(
    con: Any, rows: list[tuple[str, str, Any]], source: str | None = None, provenance: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Bulk form of ``write_publication_identifiers`` over ``(publication_id, scheme, raw_value)`` rows."""
    insertable, existing, conflicts = classify_publication_identifiers(con, rows)
    _batched(
        con,
        "INSERT INTO publication_identifiers",
        "(?, ?, ?, ?, CAST(? AS JSON))",
        [[pid, scheme, value, source, _json(provenance) if provenance is not None else None] for pid, scheme, value in insertable],
    )
    return {"inserted": len(insertable), "existing": existing, "conflicts": conflicts}


PUBLICATION_KEY_COLUMNS = (
    "publication_id", "title_key", "title_prefix", "first_author", "year", "first_author_alt",
)


def publication_key_row(publication_id: str, title: Any, authors: Any, year: Any) -> list[Any]:
    """``publication_keys`` row in ``PUBLICATION_KEY_COLUMNS`` order (first author: primary key, then acronym key)."""
    keys = ids.author_keys(ids.clean_authors(authors))
    return [
        publication_id,
        ids.title_key(title) or None,
        ids.title_prefix(title) or None,
        keys[0] if keys else None,
        ids.year_value(year) if not isinstance(year, int) else year,
        keys[1] if len(keys) > 1 else None,
    ]


def norm_affiliation_key(text: Any) -> str:
    """Diacritic-folded, lower-case, punctuation-free form of an affiliation text."""
    folded = ids._ascii(ids.fold(text)).lower()
    return re.sub(r"[^a-z0-9]+", " ", folded).strip()


def author_rows_from_names(publication_id: str, names: Any) -> list[list[Any]]:
    """``publication_authors`` rows from plain author strings (no affiliations)."""
    rows: list[list[Any]] = []
    for printed in ids.clean_authors(names):
        parts = ids.split_author_name(printed)
        rows.append([
            publication_id, len(rows) + 1, printed, ids.family_key(parts["family"]) or None,
            parts["given"] or None, parts["initials"] or None, None, None, _json([]),
        ])
    return rows


def author_rows_from_front_matter(
    publication_id: str, front_matter: dict[str, Any]
) -> tuple[list[list[Any]], list[list[Any]]]:
    """``(author rows, affiliation rows)`` of an accepted ``front_matter.records.json``."""
    authors = [
        [
            publication_id, int(item["position"]), item["printed"], item.get("family_key") or None,
            item.get("given") or None, item.get("initials") or None,
            item.get("orcid"), item.get("email"), _json(item.get("affil_keys") or []),
        ]
        for item in front_matter.get("authors", [])
    ]
    affiliations = [
        [publication_id, item["key"], item["printed"], norm_affiliation_key(item["printed"]) or None]
        for item in front_matter.get("affiliations", [])
    ]
    return authors, affiliations


def write_author_rows(
    con: Any, publication_id: str, authors: list[list[Any]], affiliations: list[list[Any]]
) -> bool:
    """Insert one publication's author and affiliation rows; no-op (False) if it already has authors."""
    if con.execute("SELECT 1 FROM publication_authors WHERE publication_id = ? LIMIT 1", [publication_id]).fetchone():
        return False
    _batched(con, "INSERT INTO publication_authors(publication_id, position, printed_name, family_key, given, initials, orcid, email, affil_keys)", "(?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON))", authors)
    _batched(con, "INSERT INTO publication_affiliations", "(?, ?, ?, ?)", affiliations)
    return bool(authors)


def write_publication_keys(con: Any, publication_id: str, title: Any, authors: Any, year: Any) -> bool:
    """Insert the blocking keys of one publication; no-op (False) if it already has a row."""
    return write_key_rows(con, "publication_keys", [publication_key_row(publication_id, title, authors, year)]) > 0


def reference_key_row(reference_id: str, publication_id: str, fields: dict[str, Any]) -> list[Any]:
    """One `reference_keys` row from a reference's fields: reference_id, publication_id, title key,
    title prefix, author key, year, normalized DOI, normalized arXiv id."""
    year = fields.get("year")
    return [
        reference_id, publication_id,
        ids.title_key(fields.get("title")) or None,
        ids.title_prefix(fields.get("title")) or None,
        ids.author_key(fields.get("authors") or fields.get("author")),
        year if isinstance(year, int) else ids.year_value(year),
        ids.normalize_doi(fields.get("doi")),
        ids.normalize_arxiv(fields.get("arxiv")),
    ]


def write_reference_keys(con: Any, reference_id: str, publication_id: str, fields: dict[str, Any]) -> bool:
    """Insert the blocking keys of one reference from its (parsed or worker) fields; no-op if present."""
    return write_key_rows(con, "reference_keys", [reference_key_row(reference_id, publication_id, fields)]) > 0


def write_key_rows(con: Any, table: str, rows: list[list[Any]]) -> int:
    """Bulk insert prebuilt rows into ``publication_keys`` / ``reference_keys``, skipping existing ids."""
    if table not in {"publication_keys", "reference_keys"}:
        raise ValueError("unknown key table")
    if table == "publication_keys":
        columns = ", ".join(PUBLICATION_KEY_COLUMNS)
        width = len(PUBLICATION_KEY_COLUMNS)
    else:
        columns, width = "", 8
    key = "publication_id" if table == "publication_keys" else "reference_id"
    present = {r[0] for r in con.execute(f"SELECT {key} FROM {table}").fetchall()}
    fresh: list[list[Any]] = []
    for row in rows:
        if row[0] not in present:
            present.add(row[0])
            fresh.append(row)
    target = f"INSERT INTO {table} ({columns})" if columns else f"INSERT INTO {table}"
    _batched(con, target, "(" + ", ".join("?" * width) + ")", fresh)
    return len(fresh)


_INVARIANTS: tuple[tuple[str, str], ...] = (
    ("multiple_accepted_links",
     "SELECT reference_id FROM reference_links WHERE status = 'accepted' GROUP BY reference_id HAVING COUNT(*) > 1"),
    ("accepted_marker_mismatch",
     """SELECT link_id FROM reference_links
        WHERE (status = 'accepted' AND accepted_reference_id IS DISTINCT FROM reference_id)
           OR (status <> 'accepted' AND accepted_reference_id IS NOT NULL)"""),
    ("duplicate_identifier",
     "SELECT scheme || ':' || value FROM publication_identifiers GROUP BY scheme, value HAVING COUNT(*) > 1"),
    ("identifier_unknown_publication",
     "SELECT i.scheme || ':' || i.value FROM publication_identifiers i LEFT JOIN publications p USING(publication_id) WHERE p.publication_id IS NULL"),
    ("link_unknown_reference",
     "SELECT l.link_id FROM reference_links l LEFT JOIN bibliography_references r USING(reference_id) WHERE r.reference_id IS NULL"),
    ("link_unknown_publication",
     "SELECT l.link_id FROM reference_links l LEFT JOIN publications p USING(publication_id) WHERE p.publication_id IS NULL"),
    ("link_unknown_supersedes",
     "SELECT l.link_id FROM reference_links l LEFT JOIN reference_links o ON o.link_id = l.supersedes WHERE l.supersedes IS NOT NULL AND (o.link_id IS NULL OR o.status <> 'superseded' OR o.reference_id <> l.reference_id)"),
    ("link_unknown_batch",
     "SELECT l.link_id FROM reference_links l LEFT JOIN link_batches b USING(batch_id) WHERE l.batch_id IS NOT NULL AND b.batch_id IS NULL"),
    ("publication_key_unknown_publication",
     "SELECT k.publication_id FROM publication_keys k LEFT JOIN publications p USING(publication_id) WHERE p.publication_id IS NULL"),
    ("reference_key_unknown_reference",
     "SELECT k.reference_id FROM reference_keys k LEFT JOIN bibliography_references r USING(reference_id) WHERE r.reference_id IS NULL"),
    ("s2_citer_multiple_accepted",
     "SELECT s2_id FROM s2_citer_links WHERE status = 'accepted' GROUP BY s2_id HAVING COUNT(*) > 1"),
    ("s2_citer_marker_mismatch",
     """SELECT link_id FROM s2_citer_links
        WHERE (status = 'accepted' AND accepted_s2_id IS DISTINCT FROM s2_id)
           OR (status <> 'accepted' AND accepted_s2_id IS NOT NULL)"""),
    ("s2_citer_unknown_publication",
     "SELECT l.link_id FROM s2_citer_links l LEFT JOIN publications p USING(publication_id) WHERE p.publication_id IS NULL"),
    ("s2_citer_unknown_supersedes",
     "SELECT l.link_id FROM s2_citer_links l LEFT JOIN s2_citer_links o ON o.link_id = l.supersedes WHERE l.supersedes IS NOT NULL AND (o.link_id IS NULL OR o.status <> 'superseded' OR o.s2_id <> l.s2_id)"),
    ("s2_citer_unknown_batch",
     "SELECT l.link_id FROM s2_citer_links l LEFT JOIN link_batches b USING(batch_id) WHERE l.batch_id IS NOT NULL AND b.batch_id IS NULL"),
    ("relation_unknown_publication",
     """SELECT r.publication_id || '>' || r.related_publication_id FROM publication_relations r
        WHERE r.publication_id NOT IN (SELECT publication_id FROM publications)
           OR r.related_publication_id NOT IN (SELECT publication_id FROM publications)
           OR r.publication_id = r.related_publication_id"""),
)


def check_link_invariants(con: Any) -> dict[str, list[str]]:
    """Return ``{check_name: offending ids}`` for every violated link invariant (empty if sound).

    Safe to call on a read or write connection, inside a transaction.
    """
    violations: dict[str, list[str]] = {}
    for name, sql in _INVARIANTS:
        found = [row[0] for row in con.execute(sql + " LIMIT 20").fetchall()]
        if found:
            violations[name] = found
    return violations


def assert_link_invariants(con: Any) -> None:
    """Raise ``LinkInvariantError`` if ``check_link_invariants`` finds anything."""
    violations = check_link_invariants(con)
    if violations:
        raise LinkInvariantError("link invariants violated: " + json.dumps(violations, sort_keys=True))


class _DryRun(Exception):
    """Rolls back a dry-run removal after its exact counts were computed."""

    def __init__(self, result: dict[str, Any]) -> None:
        self.result = result


class CorpusStore:
    """Own a corpus database at an explicit path, separate from workflow state."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def _connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Writer connection: file-locked, schema-migrated, one transaction."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.path.with_suffix(self.path.suffix + ".lock")
        with lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                con = duckdb.connect(str(self.path))
                try:
                    con.execute("SET TimeZone = 'UTC'")
                    _migrate(con)
                    con.execute("BEGIN TRANSACTION")
                    yield con
                    con.execute("COMMIT")
                except BaseException:
                    try:
                        con.execute("ROLLBACK")
                    except (duckdb.TransactionException, duckdb.InvalidInputException):
                        pass
                    raise
                finally:
                    con.close()
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    def upgrade_schema(self, backup_dir: Path, target: int = SCHEMA_VERSION, dry_run: bool = False) -> dict[str, Any]:
        """Explicit upgrade of an existing corpus to ``target`` (the only path to v9 and v10).

        Under the writer file lock: checkpoint, copy the file to
        ``backup_dir/corpus-<UTC ts>-before-v<target>.duckdb``, then migrate in one
        transaction.  Idempotent: at ``target`` already it returns without a backup.
        ``dry_run`` only reports the planned statements.
        """
        if target != SCHEMA_VERSION:
            raise ValueError(f"only target v{SCHEMA_VERSION} is supported")
        if not self.path.is_file():
            raise FileNotFoundError(f"corpus database does not exist: {self.path}")
        lock_path = self.path.with_suffix(self.path.suffix + ".lock")
        with lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                con = duckdb.connect(str(self.path), read_only=dry_run)
                try:
                    before = schema_version(con)
                    if before >= target:
                        return {"from": before, "to": before, "upgraded": False, "backup": None, "planned": []}
                    planned = ([] if before >= 9 else _schema_v9_plan()) + _schema_v10_plan()
                    if dry_run:
                        return {"from": before, "to": target, "upgraded": False, "backup": None, "planned": planned}
                    con.execute("CHECKPOINT")
                finally:
                    con.close()
                backup_dir = Path(backup_dir)
                backup_dir.mkdir(parents=True, exist_ok=True)
                stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
                backup = backup_dir / f"corpus-{stamp}-before-v{target}.duckdb"
                shutil.copy2(self.path, backup)
                con = duckdb.connect(str(self.path))
                try:
                    con.execute("SET TimeZone = 'UTC'")
                    _migrate(con, target=target)
                    con.execute("CHECKPOINT")
                    after = schema_version(con)
                finally:
                    con.close()
                return {"from": before, "to": after, "upgraded": True, "backup": str(backup), "planned": planned}
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    @contextmanager
    def _read_connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Read-only connection for planners and queries; never runs DDL.

        Retries briefly when a writer holds the database file.  A v1 database
        is read as-is (link tables absent); use ``schema_version`` to check.
        """
        con = self._open_read()
        try:
            yield con
        finally:
            con.close()

    def published_revisions(self, revision_ids: list[str]) -> dict[str, tuple[str, str]]:
        """revision_id -> (publication_id, status) for those of the given revisions that are in
        the corpus; status is 'active', or 'retired' after an undo."""
        if not revision_ids or not self.path.is_file():
            return {}
        with self._read_connection() as con:
            columns = {row[0] for row in con.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'publication_revisions'"
            ).fetchall()}
            if not columns:
                return {}
            status = "status" if "status" in columns else "'active'"
            marks = ",".join("?" * len(revision_ids))
            rows = con.execute(
                f"SELECT revision_id, publication_id, {status} FROM publication_revisions WHERE revision_id IN ({marks})",
                revision_ids,
            ).fetchall()
        return {revision: (publication, state or "active") for revision, publication, state in rows}

    def source_hashes(self) -> set[str]:
        """SHA-256 of every source file a published revision came from (import skips these).
        Empty when the corpus does not exist yet."""
        if not self.path.is_file():
            return set()
        with self._read_connection() as con:
            if not con.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = 'publication_revisions'"
            ).fetchone():
                return set()
            rows = con.execute(
                "SELECT DISTINCT json_extract_string(provenance, '$.source.sha256') FROM publication_revisions"
            ).fetchall()
        return {row[0] for row in rows if row[0]}

    def _open_read(self) -> duckdb.DuckDBPyConnection:
        if not self.path.is_file():
            raise FileNotFoundError(f"corpus database does not exist: {self.path}")
        deadline = time.monotonic() + _LOCK_RETRY_SECONDS
        while True:
            try:
                return duckdb.connect(str(self.path), read_only=True)
            except (duckdb.IOException, duckdb.ConnectionException) as error:
                text = str(error).lower()
                if ("lock" not in text and "different configuration" not in text) or time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

    def finalize_revision(
        self,
        *,
        workflow_db: Path,
        artifact_root: Path,
        revision_id: str,
        on_duplicate: str | None = None,
        target_publication_id: str | None = None,
        provenance_extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Publish one ready workflow revision from immutable artifacts.

        ``provenance_extra`` (source file, run, software, stages, models) is stored with
        the revision in ``publication_revisions.provenance``.

        The workflow connection is read-only.  Re-running the same revision is
        safe only when its artifact digest is unchanged.

        Besides the publication, the same transaction commits the reference
        link layer from the write-once ``matches.json`` (link-only: it adds
        identifier, key, link and batch rows and never rewrites a publication
        or reference row).  A self-match to an *owned* publication blocks
        unless ``on_duplicate`` is ``'skip'`` (nothing is written) or
        ``'separate'`` (publish and record a ``same_work`` relation).

        With ``target_publication_id`` (schema >= 10) the revision becomes a NEW
        revision of that existing publication: scoped rows are written under it,
        the representative switches to the new revision (previous one kept in
        ``publication_revisions.previous_state``), and the unscoped identity rows
        (metadata, authors, keys, identifiers) are left alone.  A duplicate match
        to any other publication raises whatever ``on_duplicate`` says.
        """
        if Path(revision_id).name != revision_id:
            raise ValueError("revision_id must be a bare identifier")
        if on_duplicate not in (None, "skip", "separate"):
            raise ValueError("on_duplicate must be 'skip' or 'separate'")
        revision_dir = artifact_root / revision_id
        required = (
            "structure.records.json", "bibliography.records.json",
            "citations.json", "citation_contexts.json", "summaries.json",
            "manifest.json",
        )
        # Optional: revisions finished before the front_matter stage lack it.
        optional = ("front_matter.records.json",)
        missing = [name for name in required if not (revision_dir / name).is_file()]
        if missing:
            raise ValueError("missing accepted artifacts: " + ", ".join(missing))
        if not (revision_dir / "matches.json").is_file():
            raise ValueError(
                "matches.json is missing: reference matching has not completed for this revision"
            )
        matches = json.loads((revision_dir / "matches.json").read_text(encoding="utf-8"))
        match_document = matches.get("document", {})
        if match_document.get("revision_id") != revision_id or match_document.get("stage") != "matching":
            raise ValueError("matches.json does not identify this revision and stage")
        with locked_connection(Path(workflow_db)) as workflow:
            row = workflow.execute(
                "SELECT status, source_complete FROM revisions WHERE revision_id = ?",
                [revision_id],
            ).fetchone()
            # Decisions of other revisions that wait for this one (``rev:<this>``).
            waiting = workflow.execute(
                """SELECT revision_id, item_id, origin, confidence, score, signals
                   FROM match_decisions
                   WHERE direction = 'forward' AND decision = 'match'
                     AND target_id = ? AND revision_id <> ?
                   ORDER BY revision_id, item_id""",
                ["rev:" + revision_id, revision_id],
            ).fetchall()
            # ``rev:<id>`` targets resolve to the publication that revision publishes as (its target in re-run mode).
            rev_targets = {
                r[0]: r[1]
                for r in workflow.execute(
                    "SELECT revision_id, target_publication_id FROM revisions WHERE target_publication_id IS NOT NULL"
                ).fetchall()
            }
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
        front_matter = None
        if (revision_dir / optional[0]).is_file():
            front_matter = json.loads((revision_dir / optional[0]).read_text(encoding="utf-8"))
            document = front_matter.get("document", {})
            if document.get("revision_id") != revision_id or document.get("stage") != "front_matter":
                raise ValueError("front_matter.records.json does not identify this revision and stage")
        artifact_digest = sha256(
            b"".join(
                (revision_dir / name).read_bytes()
                for name in (*required, *(n for n in optional if (revision_dir / n).is_file()))
            )
        ).hexdigest()
        structure = artifacts["structure.records.json"]
        bibliography = artifacts["bibliography.records.json"]
        citations = artifacts["citations.json"]
        self._fill_missing_contexts(citations, structure, revision_dir)
        metadata = structure.get("metadata", {})
        target_mode = target_publication_id is not None
        publication_id = target_publication_id if target_mode else "pub_" + revision_id
        provenance = {**(provenance_extra or {}), "kind": "workflow_artifact", "revision_id": revision_id}
        if target_mode:
            provenance["origin"] = "legacy_rerun"
        with self._connection() as con:
            # A `rev:` target that is already published resolves through the corpus: its row may
            # have left the ingestion database (archived after its run).
            wanted = sorted({str(i.get("target_id"))[4:] for i in matches.get("decisions", [])
                             if str(i.get("target_id") or "").startswith("rev:")})
            if wanted:
                marks = ",".join("?" * len(wanted))
                rev_targets.update(con.execute(
                    f"SELECT revision_id, publication_id FROM publication_revisions WHERE revision_id IN ({marks})",
                    wanted).fetchall())
            if target_mode:
                if schema_version(con) < 10:
                    raise ValueError("target_publication_id needs schema v10")
                if con.execute("SELECT 1 FROM publications WHERE publication_id = ?", [publication_id]).fetchone() is None:
                    raise ValueError(f"unknown target publication: {publication_id}")
            existing = con.execute(
                "SELECT artifact_sha256 FROM publication_revisions WHERE revision_id = ?",
                [revision_id],
            ).fetchone()
            if existing is not None:
                if existing[0] != artifact_digest:
                    raise ValueError("revision was already finalized from different artifacts")
                return {"publication_id": publication_id, "state": "already_finalized"}
            duplicate_of = self._duplicate_target(con, matches, ignore=publication_id if target_mode else None, rev_targets=rev_targets)
            if duplicate_of is not None and target_mode:
                raise ValueError(
                    f"revision {revision_id} is a duplicate of publication {duplicate_of}, not the target {publication_id}; "
                    "a person must decide (target mode never publishes a separate publication)"
                )
            if duplicate_of is not None:
                if on_duplicate is None:
                    raise ValueError(
                        f"revision {revision_id} is a duplicate of {'owned' if self._owned(con, duplicate_of) else 'legacy'} publication {duplicate_of}; "
                        "finalize again with on_duplicate='skip' (publish nothing) or "
                        "on_duplicate='separate' (publish as a separate publication related as same_work)"
                    )
                if on_duplicate == "skip":
                    return {
                        "publication_id": None,
                        "state": "skipped_duplicate",
                        "duplicate_of": duplicate_of,
                    }
            previous_state = None
            if target_mode:
                previous_state = self._switch_representative(con, publication_id, revision_id, manifest)
            else:
                con.execute(
                    "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, ?, CAST(? AS JSON), current_timestamp, current_timestamp)",
                    [publication_id, revision_id, metadata.get("title"), _json(metadata.get("authors", [])), metadata.get("year"), "finalized", _json(manifest)],
                )
            if target_mode:
                pass  # legacy metadata, authors, keys and identifiers stay as they are
            elif front_matter is not None and front_matter.get("authors"):
                author_rows, affiliation_rows = author_rows_from_front_matter(publication_id, front_matter)
            else:
                author_rows, affiliation_rows = author_rows_from_names(publication_id, metadata.get("authors")), []
                if front_matter is not None:
                    affiliation_rows = author_rows_from_front_matter(publication_id, front_matter)[1]
            if not target_mode:
                write_author_rows(con, publication_id, author_rows, affiliation_rows)
            con.execute(
                "INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at"
                + (", status, previous_state" if target_mode else "") + ") VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), current_timestamp"
                + (", 'active', CAST(? AS JSON)" if target_mode else "") + ")",
                [publication_id, revision_id, status, source_complete, artifact_digest, _json(provenance),
                 *([_json(previous_state)] if target_mode else [])],
            )
            section_items = structure.get("sections", [])
            section_ids = {item["section_id"] for item in section_items}
            hierarchy = schema_version(con) >= 9
            scoped = schema_version(con) >= 10
            rev_col, rev_val = (", revision_id", ", ?") if scoped else ("", "")
            for position, item in enumerate(section_items, 1):
                columns = "section_id, publication_id, ordinal, heading, role, source_units, provenance"
                values = "?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON)"
                params: list[Any] = [item["section_id"], publication_id, _section_ordinal(section_items, position),
                                     item.get("heading"), item.get("role"), _json(item.get("source_units")), _json(provenance)]
                if hierarchy:
                    # Record ids are the corpus section_ids verbatim (no remapping anywhere in finalize),
                    # so the parent maps to itself; a parent outside this revision is a structure bug.
                    parent = item.get("parent")
                    if parent is not None and parent not in section_ids:
                        raise ValueError("section parent references unknown section")
                    columns += ", level, parent_section_id"
                    values += ", ?, ?"
                    params += [item.get("level"), parent]
                if scoped:
                    columns += ", revision_id"
                    values += ", ?"
                    params.append(revision_id)
                con.execute(f"INSERT INTO sections({columns}) VALUES ({values})", params)
            reference_ids = set()
            reference_by_handle: dict[str, str] = {}
            for item in bibliography.get("references", []):
                reference_ids.add(item["reference_id"])
                reference_by_handle[item["handle"]] = item["reference_id"]
                con.execute(
                f"INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance{rev_col}) VALUES (?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?, CAST(? AS JSON){rev_val})",
                    [item["reference_id"], publication_id, item["handle"], item.get("printed_text"), _json(item.get("fields", {})), _json(item.get("source_units")), item.get("status", "indexed"), _json(provenance), *([revision_id] if scoped else [])],
                )
            for item in citations.get("occurrences", []):
                if item.get("section_id") is not None and item["section_id"] not in section_ids:
                    raise ValueError("citation occurrence references unknown section")
                con.execute(
                    "INSERT INTO citation_occurrences VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, ?, ?, ?, CAST(? AS JSON))",
                    [item["occurrence_id"], publication_id, revision_id, item["visible_text"], _json(item.get("source_units", [])), item.get("start"), item.get("end"), item.get("section_id"), item["status"], _json(provenance)],
                )
                linked_references: set[str] = set()  # PK (occurrence_id, reference_id): first handle wins
                for handle in item.get("handles", []):
                    reference_id = reference_by_handle.get(handle)
                    if reference_id is None:
                        reference_id = _id("unresolved_reference", publication_id, revision_id, handle)
                        if reference_id not in reference_ids:
                            reference_ids.add(reference_id)
                            con.execute(f"INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance{rev_col}) VALUES (?, ?, ?, NULL, CAST(? AS JSON), NULL, 'unresolved', CAST(? AS JSON){rev_val})", [reference_id, publication_id, handle, _json({}), _json(provenance), *([revision_id] if scoped else [])])
                    if reference_id in linked_references:
                        continue
                    linked_references.add(reference_id)
                    con.execute(
                        "INSERT INTO occurrence_references VALUES (?, ?, ?, ?)",
                        [item["occurrence_id"], reference_id, handle, item["status"]],
                    )
            self._insert_contexts(con, artifacts["citation_contexts.json"], citations, provenance, revision_id)
            self._insert_summaries(con, artifacts["summaries.json"], publication_id, structure, provenance, revision_id)
            link_report = self._commit_links(
                con,
                revision_id=revision_id,
                publication_id=publication_id,
                metadata=(
                    {**metadata, "authors": [item["printed"] for item in front_matter["authors"]]}
                    if front_matter is not None and front_matter.get("authors")
                    else metadata
                ),
                own_identifiers=_with_sidecar_identifiers(
                    own_identifiers_for(
                        structure,
                        (revision_dir / "normalized.txt").read_text(encoding="utf-8")
                        if (revision_dir / "normalized.txt").is_file() else None,
                    ),
                    revision_dir,
                ),
                bibliography=bibliography,
                matches=matches,
                waiting=waiting,
                duplicate_of=duplicate_of if on_duplicate == "separate" else None,
                artifact_digest=artifact_digest,
                target_mode=target_mode,
                rev_targets=rev_targets,
            )
            normalized = revision_dir / "normalized.txt"
            if schema_version(con) >= 9 and normalized.is_file():
                store_publication_text(
                    con, publication_id, revision_id, "primary", "pipeline", None,
                    normalized.read_text(encoding="utf-8"), {**provenance, "artifact": "normalized.txt"},
                )
            assert_link_invariants(con)
        return {
            "publication_id": publication_id,
            "state": "finalized",
            "references": len(bibliography.get("references", [])),
            "citation_occurrences": len(citations.get("occurrences", [])),
            "links": link_report,
        }

    def remove_publication(
        self,
        publication_id: str,
        reason: str,
        *,
        dry_run: bool = True,
        repoint_to: str | None = None,
        backup: bool = True,
    ) -> dict[str, Any]:
        """Remove an owned publication that was finalized by mistake (destructive).

        Deletes every row finalize wrote for it (own references, occurrences,
        contexts, summaries, identifiers, keys, authors, relations, S2 rows,
        own outbound links).  Rows of *other* papers that point at it
        (reference links, S2 citer links) are repointed to ``repoint_to``
        (link-only, never a merge) or, without it, deleted; the references
        themselves stay.  ``dry_run`` runs the same statements and rolls back,
        so counts are exact.  A real run backs up the database file first,
        appends a ``publication_removals`` audit row and is one transaction.
        """
        if not reason or not reason.strip():
            raise ValueError("reason is required")
        if publication_id.startswith("legacy_pub_"):
            raise ValueError("legacy publications cannot be removed")
        if repoint_to == publication_id:
            raise ValueError("repoint_to must differ from publication_id")
        backup_path: Path | None = None
        try:
            with self._connection() as con:
                row = con.execute(
                    "SELECT representative_revision_id, state FROM publications WHERE publication_id = ?", [publication_id]
                ).fetchone()
                if row is None:
                    raise ValueError(f"unknown publication: {publication_id}")
                revision_id, state = row
                if state == "s2_stub" or not self._owned(con, publication_id):
                    raise ValueError(f"{publication_id} is not an owned finalized publication (legacy or S2 stub)")
                if repoint_to is not None and con.execute(
                    "SELECT 1 FROM publications WHERE publication_id = ?", [repoint_to]
                ).fetchone() is None:
                    raise ValueError(f"unknown repoint_to publication: {repoint_to}")
                if not dry_run and backup and self.path.is_file():
                    con.execute("COMMIT")
                    con.execute("CHECKPOINT")
                    backup_dir = self.path.parent / "backups"
                    backup_dir.mkdir(parents=True, exist_ok=True)
                    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
                    backup_path = backup_dir / f"{self.path.stem}-{stamp}-before-remove-{publication_id}{self.path.suffix}"
                    shutil.copy2(self.path, backup_path)
                    con.execute("BEGIN TRANSACTION")
                con.execute(
                    """CREATE TABLE IF NOT EXISTS publication_removals (
                        publication_id VARCHAR NOT NULL, revision_id VARCHAR, reason VARCHAR NOT NULL,
                        removed_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
                        counts_json JSON, repoint_to VARCHAR)"""
                )
                counts: dict[str, int] = {}
                refs = "SELECT reference_id FROM bibliography_references WHERE publication_id = ?"
                # Inbound first: other papers' links that point at this publication.
                inbound = {
                    "reference_links": con.execute(
                        f"SELECT COUNT(*) FROM reference_links WHERE publication_id = ? AND reference_id NOT IN ({refs})",
                        [publication_id, publication_id],
                    ).fetchone()[0],
                    "s2_citer_links": con.execute(
                        "SELECT COUNT(*) FROM s2_citer_links WHERE publication_id = ?", [publication_id]
                    ).fetchone()[0],
                }
                sample = [
                    {"reference_id": r[0], "citing_publication_id": r[1], "status": r[2]}
                    for r in con.execute(
                        f"""SELECT l.reference_id, b.publication_id, l.status FROM reference_links l
                            JOIN bibliography_references b USING(reference_id)
                            WHERE l.publication_id = ? AND l.reference_id NOT IN ({refs}) ORDER BY 1 LIMIT 50""",
                        [publication_id, publication_id],
                    ).fetchall()
                ]
                if repoint_to is not None:
                    con.execute(
                        f"UPDATE reference_links SET publication_id = ? WHERE publication_id = ? AND reference_id NOT IN ({refs})",
                        [repoint_to, publication_id, publication_id],
                    )
                    con.execute("UPDATE s2_citer_links SET publication_id = ? WHERE publication_id = ?", [repoint_to, publication_id])
                else:
                    con.execute(
                        f"DELETE FROM reference_links WHERE publication_id = ? AND reference_id NOT IN ({refs})",
                        [publication_id, publication_id],
                    )
                    con.execute("DELETE FROM s2_citer_links WHERE publication_id = ?", [publication_id])
                occs = "SELECT occurrence_id FROM citation_occurrences WHERE publication_id = ?"
                secs = "SELECT section_id FROM sections WHERE publication_id = ?"
                steps = [
                    ("citation_relationships", f"occurrence_id IN ({occs})", 1),
                    ("citation_contexts", f"occurrence_id IN ({occs})", 1),
                    ("occurrence_references", f"occurrence_id IN ({occs})", 1),
                    ("citation_occurrences", "publication_id = ?", 1),
                    ("section_summaries", f"section_id IN ({secs})", 1),
                    ("sections", "publication_id = ?", 1),
                    ("document_summaries", "publication_id = ?", 1),
                    ("analysis_records", "publication_id = ?", 1),
                    ("reference_links", f"reference_id IN ({refs})", 1),
                    ("reference_keys", "publication_id = ?", 1),
                    ("s2_records", f"(subject_kind = 'publication' AND subject_id = ?) OR (subject_kind = 'reference' AND subject_id IN ({refs}))", 2),
                    ("bibliography_references", "publication_id = ?", 1),
                    ("s2_citing", "cited_publication_id = ?", 1),
                    ("publication_relations", "publication_id = ? OR related_publication_id = ?", 2),
                    ("publication_identifiers", "publication_id = ?", 1),
                    ("publication_keys", "publication_id = ?", 1),
                    ("publication_authors", "publication_id = ?", 1),
                    ("publication_affiliations", "publication_id = ?", 1),
                    ("publication_revisions", "publication_id = ?", 1),
                    ("publications", "publication_id = ?", 1),
                ]
                if schema_version(con) >= 9:
                    steps.insert(0, ("section_texts", f"section_id IN ({secs})", 1))
                    steps.insert(0, ("publication_texts", "publication_id = ?", 1))
                    steps.insert(0, ("publication_lines", "publication_id = ?", 1))
                for table, where, n in steps:
                    counts[table] = con.execute(f"DELETE FROM {table} WHERE {where}", [publication_id] * n).fetchone()[0]
                counts["link_batches"] = con.execute(
                    """DELETE FROM link_batches WHERE revision_id = ?
                       AND batch_id NOT IN (SELECT batch_id FROM reference_links WHERE batch_id IS NOT NULL)
                       AND batch_id NOT IN (SELECT batch_id FROM s2_citer_links WHERE batch_id IS NOT NULL)""",
                    [revision_id],
                ).fetchone()[0]
                counts = {k: v for k, v in counts.items() if v}
                result = {
                    "publication_id": publication_id,
                    "revision_id": revision_id,
                    "dry_run": dry_run,
                    "delete_counts": counts,
                    "inbound_links": {
                        **inbound,
                        "action": f"repoint to {repoint_to}" if repoint_to else "delete (references stay, unlinked)",
                        "sample": sample,
                    },
                    "repoint_to": repoint_to,
                    "backup": str(backup_path) if backup_path else None,
                }
                if dry_run:
                    raise _DryRun(result)
                con.execute(
                    "INSERT INTO publication_removals(publication_id, revision_id, reason, counts_json, repoint_to) VALUES (?, ?, ?, CAST(? AS JSON), ?)",
                    [publication_id, revision_id, reason.strip(), _json({"deleted": counts, "inbound": inbound}), repoint_to],
                )
                assert_link_invariants(con)
        except _DryRun as dry:
            return dry.result
        return result

    def apply_identity_batch(self, decisions: list[dict[str, Any]], *, batch_id: str, dry_run: bool = False) -> dict[str, Any]:
        """Apply identity-review decision records (link-only) in one writer transaction.

        Thin wrapper around ``identity_review.apply_batch``; needs schema v9.  Returns counts per kind
        (relations, reviews, new_pubs, identifiers_moved, links_repointed, links_flagged, skipped_noop, ...).
        ``dry_run`` runs the same statements and rolls back.
        """
        from . import identity_review

        return self._identity_batch(lambda con: identity_review.apply_batch(con, decisions, batch_id=batch_id, dry_run=dry_run))

    def undo_identity_batch(self, batch_id: str, *, dry_run: bool = False) -> dict[str, Any]:
        """Supersede everything one identity-review batch wrote (new publications become ``retired``)."""
        from . import identity_review

        return self._identity_batch(lambda con: identity_review.undo_batch(con, batch_id, dry_run=dry_run))

    def _identity_batch(self, work: Any) -> dict[str, Any]:
        from . import identity_review

        try:
            with self._connection() as con:
                if schema_version(con) < 9:
                    raise ValueError("identity review needs corpus schema v9 (run upgrade_schema first)")
                return work(con)
        except identity_review.DryRun as stop:
            return stop.result

    @staticmethod
    def _owned(con: Any, publication_id: str) -> bool:
        """True for a publication ingested by this pipeline; legacy imports are not owned.

        Legacy rows are marked three ways: ``publication_id`` ``legacy_pub_*``,
        ``representative_revision_id`` ``legacy:*`` and a ``publication_revisions``
        row with ``workflow_status = 'legacy_imported'``.  An owned publication has
        a non-legacy workflow revision.
        """
        return con.execute(
            """SELECT 1 FROM publication_revisions
               WHERE publication_id = ? AND workflow_status <> 'legacy_imported'""",
            [publication_id],
        ).fetchone() is not None

    def _duplicate_target(
        self, con: Any, matches: dict[str, Any], ignore: str | None = None, rev_targets: dict[str, str] | None = None
    ) -> str | None:
        """Existing publication (owned or legacy) the paper itself was matched to, else None (``ignore`` is skipped)."""
        for item in matches.get("decisions", []):
            if item.get("direction") != "self" or item.get("decision") != "match":
                continue
            target = str(item.get("target_id") or "")
            if target.startswith("rev:"):
                target = _rev_publication(target, rev_targets)
            if target == ignore:
                continue
            exists = con.execute("SELECT 1 FROM publications WHERE publication_id = ?", [target]).fetchone()
            if exists is not None:
                return target
        return None

    @staticmethod
    def _switch_representative(con: Any, publication_id: str, revision_id: str, manifest: Any) -> dict[str, Any]:
        """Point the publication at a new revision; return the snapshot undo restores.

        Also makes sure the history is complete (a ``legacy`` row for the current
        revision when ``publication_revisions`` has none).  Nothing is deleted.
        """
        old_rev, old_state, old_manifest = con.execute(
            "SELECT representative_revision_id, state, CAST(manifest AS VARCHAR) FROM publications WHERE publication_id = ?",
            [publication_id],
        ).fetchone()
        snapshot = {"representative_revision_id": old_rev, "state": old_state, "manifest": json.loads(old_manifest)}
        if con.execute(
            "SELECT 1 FROM publication_revisions WHERE publication_id = ? AND revision_id = ?", [publication_id, old_rev]
        ).fetchone() is None:
            con.execute(
                "INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at, status) "
                "VALUES (?, ?, 'legacy_imported', NULL, '', CAST(? AS JSON), current_timestamp, 'active')",
                [publication_id, old_rev, _json({"kind": "legacy", "origin": "legacy"})],
            )
        con.execute(
            "UPDATE publications SET representative_revision_id = ?, state = 'finalized', manifest = CAST(? AS JSON), finalized_at = current_timestamp "
            "WHERE publication_id = ?",
            [revision_id, _json(manifest), publication_id],
        )
        return snapshot

    def undo_target_revision(self, con: Any, publication_id: str, revision_id: str) -> dict[str, Any]:
        """Switch a publication back from a ``legacy_rerun`` revision and retire that revision.

        Caller supplies the connection and transaction.  Deletes nothing: scoped rows
        and links stay.  A second call on a retired revision is a no-op.
        """
        return undo_target_revision(con, publication_id, revision_id)

    @staticmethod
    def _method(origin: str, signals: Any) -> str:
        if isinstance(signals, str):
            signals = json.loads(signals)
        flags = set(signals.get("flags") or ()) if isinstance(signals, dict) else set(signals or ())
        if origin == "worker":
            return "worker_judged"
        if "doi_match" in flags:
            return "doi"
        if "arxiv_match" in flags:
            return "arxiv"
        return "title_author_year"

    def _commit_links(
        self,
        con: Any,
        *,
        revision_id: str,
        publication_id: str,
        metadata: dict[str, Any],
        own_identifiers: tuple[dict[str, str], str],
        bibliography: dict[str, Any],
        matches: dict[str, Any],
        waiting: list[Any],
        duplicate_of: str | None,
        artifact_digest: str,
        target_mode: bool = False,
        rev_targets: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Identifier, key and link rows for a freshly written publication (caller's transaction)."""
        provenance = {"kind": "finalize", "revision_id": revision_id}
        found_identifiers, identifier_source = own_identifiers
        if target_mode:  # the publication's own identifiers and keys stay as they are
            identifiers = {"conflicts": [], "skipped": "target_mode"}
        else:
            identifiers = write_publication_identifiers(
                con, publication_id, found_identifiers, identifier_source,
                {**provenance, "identifier_source": identifier_source},
            )
            write_publication_keys(con, publication_id, metadata.get("title"), metadata.get("authors") or [], metadata.get("year"))
        batch_id = _id("batch", revision_id, artifact_digest)
        merged: dict[str, dict[str, Any]] = {}
        key_rows = []
        for item in bibliography.get("references", []):
            fields, _ = ids.merge_fields(item.get("fields"), item.get("printed_text"))
            merged[item["reference_id"]] = fields
            key_rows.append(reference_key_row(item["reference_id"], publication_id, fields))
        write_key_rows(con, "reference_keys", key_rows)

        by_method: dict[str, int] = {}
        by_origin: dict[str, int] = {}
        deferred: list[dict[str, Any]] = []
        dropped: list[dict[str, Any]] = []
        created = 0

        def link(reference_id: str, target: str, method: str, origin: str, confidence: Any, score: Any) -> None:
            nonlocal created
            add_reference_link(
                con, reference_id=reference_id, publication_id=target, method=method,
                origin=origin, confidence=confidence, score=score, batch_id=batch_id,
            )
            created += 1
            by_method[method] = by_method.get(method, 0) + 1
            by_origin[origin] = by_origin.get(origin, 0) + 1

        def exact_hit(fields: dict[str, Any]) -> tuple[str, str] | None:
            hits: dict[str, str] = {}
            for scheme, value in (("doi", ids.normalize_doi(fields.get("doi"))), ("arxiv", ids.normalize_arxiv(fields.get("arxiv")))):
                if not value:
                    continue
                row = con.execute(
                    "SELECT publication_id FROM publication_identifiers WHERE scheme = ? AND value = ?",
                    [scheme, value],
                ).fetchone()
                if row is not None and row[0] != publication_id:
                    hits.setdefault(row[0], scheme)
            if not hits:  # s2_stub ids live in s2_records; a real publication wins
                for stub, found in matching.stub_identifier_hits(
                    con, dois=[ids.normalize_doi(fields.get("doi"))] if fields.get("doi") else [],
                    arxivs=[ids.normalize_arxiv(fields.get("arxiv"))] if fields.get("arxiv") else [],
                ).items():
                    if stub != publication_id:
                        hits.setdefault(stub, next(iter(found)))
            return next(iter(hits.items())) if len(hits) == 1 else None

        for item in matches.get("decisions", []):
            if item.get("direction") != "forward":
                continue
            reference_id = item.get("item_id")
            if reference_id not in merged:
                dropped.append({"reference_id": reference_id, "reason": "unknown_reference"})
                continue
            if item.get("decision") == "match":
                target = str(item.get("target_id") or "")
                if target.startswith("rev:"):
                    pending = _rev_publication(target, rev_targets)
                    present = con.execute("SELECT 1 FROM publications WHERE publication_id = ?", [pending]).fetchone()
                    if present is None:
                        deferred.append({"reference_id": reference_id, "target_id": target})
                        continue
                    target = pending
                if target != publication_id and con.execute(
                    "SELECT 1 FROM publications WHERE publication_id = ?", [target]
                ).fetchone() is not None:
                    link(reference_id, target, self._method(item["origin"], item.get("signals")),
                         item["origin"], item.get("confidence"), item.get("score"))
                    continue
                dropped.append({"reference_id": reference_id, "target_id": target, "reason": "target_missing"})
            hit = exact_hit(merged[reference_id])
            if hit is not None:
                link(reference_id, hit[0], hit[1], "auto", "exact", None)

        resolved_waiting = 0
        for waiting_revision, reference_id, origin, confidence, score, signals in waiting:
            reference = con.execute(
                "SELECT publication_id FROM bibliography_references WHERE reference_id = ?", [reference_id]
            ).fetchone()
            if reference is None:
                continue  # that revision is not finalized yet; it links when it does
            if con.execute(
                "SELECT 1 FROM reference_links WHERE accepted_reference_id = ?", [reference_id]
            ).fetchone() is not None:
                continue
            link(reference_id, publication_id, self._method(origin, signals), origin, confidence, score)
            resolved_waiting += 1

        if duplicate_of is not None and not target_mode:
            values = [publication_id, duplicate_of, batch_id, _json({**provenance, "reason": "on_duplicate=separate"})]
            if schema_version(con) >= 9:
                con.execute(
                    "INSERT INTO publication_relations(publication_id, related_publication_id, kind, batch_id, provenance, "
                    "relation_id, status, origin, accepted_key) VALUES (?, ?, 'same_work', ?, CAST(? AS JSON), ?, 'accepted', 'auto', ?)",
                    values + [_id("rel", publication_id, duplicate_of, "same_work", batch_id or ""),
                              f"{publication_id}|{duplicate_of}|same_work"],
                )
            else:
                con.execute(
                    "INSERT INTO publication_relations(publication_id, related_publication_id, kind, batch_id, provenance) "
                    "VALUES (?, ?, 'same_work', ?, CAST(? AS JSON))",
                    values,
                )
        counts = {
            "created": created, "by_method": by_method, "by_origin": by_origin,
            "resolved_deferred": resolved_waiting, "deferred": len(deferred),
        }
        con.execute(
            "INSERT INTO link_batches(batch_id, kind, revision_id, counts) VALUES (?, 'finalize', ?, CAST(? AS JSON))",
            [batch_id, revision_id, _json(counts)],
        )
        report = {
            **{k: v for k, v in counts.items() if v or k not in {"by_method", "by_origin"}},
            "batch_id": batch_id,
            "identifiers": identifiers,
            "identifier_conflicts": identifiers["conflicts"],
            "duplicate_of": duplicate_of,
        }
        if deferred:
            report["deferred_links"] = deferred
        if dropped:
            report["dropped"] = dropped
        return report

    @staticmethod
    def _fill_missing_contexts(citations: dict[str, Any], structure: dict[str, Any], revision_dir: Path) -> None:
        """Cut the text context of occurrences that lack one (revisions made before server-side cutting).

        Uses the revision's own normalized text and structure records, so the
        result matches what ``accept_citations`` would have produced. Without a
        normalized text file nothing is filled and the context stays missing.
        """
        missing = [item for item in citations.get("occurrences", []) if not item.get("context") and item.get("source_units")]
        normalized = revision_dir / "normalized.txt"
        if not missing or not normalized.is_file():
            return
        lines = [strip_markers(unit) for unit in addressed_units(normalized.read_text(encoding="utf-8"))]
        for item in missing:
            item["context"] = cut_context(lines, item, structure)

    def _insert_contexts(self, con: Any, document: Any, citations: dict[str, Any], provenance: dict[str, Any], revision_id: str | None = None) -> None:
        if document is None:
            return
        occurrences = {item["occurrence_id"]: item for item in citations.get("occurrences", [])}
        for item in document.get("contexts", []):
            occurrence_id = item.get("occurrence_id")
            if occurrence_id not in occurrences:
                raise ValueError("context references unknown occurrence")
            context = item.get("context") or occurrences[occurrence_id].get("context") or {}
            judged = ("purpose", "stance", "claim", "confidence")
            details = {key: value for key, value in item.items() if key not in {"context", "provenance", *judged}}
            scoped = revision_id is not None and schema_version(con) >= 10
            con.execute(
                "INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details, purpose, stance, claim, confidence"
                + (", revision_id" if scoped else "") + ") "
                "VALUES (?, CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON), CAST(? AS JSON), ?, ?, ?, ?" + (", ?" if scoped else "") + ")",
                [occurrence_id, _json(context.get("before")), _json(context.get("current")), _json(context.get("after")), _json(item.get("provenance", provenance)), _json(details), *(item.get(key) for key in judged), *([revision_id] if scoped else [])],
            )

    def _insert_summaries(self, con: Any, document: Any, publication_id: str, structure: dict[str, Any], provenance: dict[str, Any], revision_id: str | None = None) -> None:
        if document is None:
            return
        scoped = revision_id is not None and schema_version(con) >= 10
        paper = document.get("paper")
        if paper is not None:
            con.execute(
                "INSERT INTO document_summaries(publication_id, summary, evidence, status, provenance" + (", revision_id" if scoped else "") + ") VALUES (?, ?, CAST(? AS JSON), ?, CAST(? AS JSON)" + (", ?" if scoped else "") + ")",
                [publication_id, paper.get("summary"), _json(paper.get("evidence", [])), paper.get("status", "unknown"), _json(paper.get("provenance", provenance)), *([revision_id] if scoped else [])],
            )
        known = {item["section_id"] for item in structure.get("sections", [])}
        for item in document.get("sections", []):
            if item.get("section_id") not in known:
                raise ValueError("summary references unknown section")
            con.execute(
                "INSERT INTO section_summaries(section_id, summary, evidence, status, provenance" + (", revision_id" if scoped else "") + ") VALUES (?, ?, CAST(? AS JSON), ?, CAST(? AS JSON)" + (", ?" if scoped else "") + ")",
                [item["section_id"], item.get("summary"), _json(item.get("evidence", [])), item.get("status", "unknown"), _json(item.get("provenance", provenance)), *([revision_id] if scoped else [])],
            )

    def publication(self, publication_id: str) -> dict[str, Any] | None:
        """The publication's row as a dict (authors and manifest decoded; venue and abstract when the
        schema has them), or None if unknown."""
        con = self._open_read()
        try:
            have = {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'publications'").fetchall()}
            extra = [c for c in ("venue", "abstract") if c in have]
            row = con.execute("SELECT publication_id, representative_revision_id, title, authors, year, state, manifest"
                              + "".join(f", {c}" for c in extra) + " FROM publications WHERE publication_id = ?", [publication_id]).fetchone()
            if row is None:
                return None
            item = dict(zip(("publication_id", "revision_id", "title", "authors", "year", "state", "manifest", *extra), row, strict=True))
            item["authors"] = self._loads(item["authors"])
            item["manifest"] = self._loads(item["manifest"])
            return item
        finally:
            con.close()

    @staticmethod
    def _drop_nulls(item: dict[str, Any]) -> dict[str, Any]:
        return {key: value for key, value in item.items() if value is not None}

    def search_columnar(self, queries: str | list[str], limit: int = 25, exclude_states: list[str] | None = None) -> dict[str, Any]:
        """Compact search: ``columns``/``rows`` for the union of one or more substring terms."""
        terms = [queries] if isinstance(queries, str) else list(queries)
        terms = [t.strip() for t in terms if isinstance(t, str) and t.strip()]
        if not terms:
            raise ValueError("query must not be empty")
        if not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        clause = " OR ".join(
            "contains(lower(publication_id), lower(?)) OR contains(lower(representative_revision_id), lower(?)) "
            "OR contains(lower(COALESCE(title, '')), lower(?))" for _ in terms)
        params: list[Any] = [t for t in terms for _ in range(3)]
        con = self._open_read()
        try:
            hidden = ""
            if self._has_table(con, "s2_citer_links"):  # stubs without an accepted identification are hidden
                hidden = (" AND NOT (state = 's2_stub' AND NOT EXISTS (SELECT 1 FROM s2_citer_links k "
                          "WHERE k.publication_id = publications.publication_id AND k.status = 'accepted'))")
            if exclude_states:
                hidden += " AND state NOT IN (SELECT unnest(?))"
                params.append(list(exclude_states))
            where = f"FROM publications WHERE ({clause}){hidden}"
            total = con.execute(f"SELECT COUNT(*) {where}", params).fetchone()[0]
            rows = con.execute(
                f"SELECT publication_id, year, authors, state, title {where} ORDER BY title NULLS LAST, publication_id LIMIT ?",
                [*params, limit]).fetchall()
        finally:
            con.close()
        out = []
        for pid, year, authors, state, title in rows:
            names = self._loads(authors) or []
            first = names[0] if names else None
            out.append([pid, year, first, len(names), state, title])
        return {"columns": ["id", "year", "first_author", "n_authors", "state", "title"],
                "rows": out, "total": total, "truncated": total > len(out)}

    @staticmethod
    def _has_links(con: Any) -> bool:
        return "reference_links" in {
            r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()
        }

    @staticmethod
    def _has_judgments(con: Any) -> bool:
        return bool(con.execute(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'citation_contexts' AND column_name = 'purpose'"
        ).fetchone()[0])

    @staticmethod
    def _loads(value: Any) -> Any:
        return json.loads(value) if isinstance(value, str) else value

    def _context_rows(self, con: Any, where: str, params: list[Any]) -> list[tuple[Any, ...]]:
        """Rows (occurrence_id, before, current, after, purpose, stance, claim, confidence) for occurrences matching ``where``."""
        if not self._has_judgments(con):
            if "citation_contexts" not in {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}:
                return []
            return [(*row, None, None, None, None) for row in con.execute(
                "SELECT x.occurrence_id, x.before_context, x.current_context, x.after_context FROM citation_contexts x "
                "JOIN citation_occurrences o ON o.occurrence_id = x.occurrence_id WHERE " + where, params).fetchall()]
        return con.execute(
            "SELECT x.occurrence_id, x.before_context, x.current_context, x.after_context, x.purpose, x.stance, x.claim, x.confidence "
            "FROM citation_contexts x JOIN citation_occurrences o ON o.occurrence_id = x.occurrence_id WHERE " + where, params).fetchall()

    def _judgment(self, row: tuple[Any, ...]) -> dict[str, Any]:
        _, before, current, after, purpose, stance, claim, confidence = row
        return {
            "context": {"before": self._loads(before), "current": self._loads(current), "after": self._loads(after)},
            "purpose": purpose, "stance": stance, "claim": claim, "confidence": confidence,
        }

    def citations_for(self, publication_id: str, revision: str | None = None) -> list[dict[str, Any]]:
        """Citation occurrences, each with its references and their accepted link target (or ``None``).

        A v1 corpus (no link tables) yields ``None`` targets rather than an error.  At schema v10 only
        the representative revision's rows (or ``revision``'s) are read.
        """
        con = self._open_read()
        try:
            version = schema_version(con)
            oscope, oparams = revision_scope_sql(version, "o", revision=revision)
            xscope, xparams = revision_scope_sql(version, "x", "o.publication_id", revision=revision)
            rows = con.execute(f"SELECT occurrence_id, visible_text, source_units, start_offset, end_offset, section_id, resolution_state FROM citation_occurrences o WHERE publication_id = ? AND {oscope} ORDER BY occurrence_id", [publication_id, *oparams]).fetchall()
            if self._has_links(con):
                targets = con.execute(
                    """SELECT orf.occurrence_id, orf.reference_id, orf.handle, orf.resolution_state,
                              l.publication_id, l.method, l.origin, l.confidence, l.score
                       FROM occurrence_references orf
                       JOIN citation_occurrences o ON o.occurrence_id = orf.occurrence_id
                       LEFT JOIN reference_links l ON l.reference_id = orf.reference_id AND l.status = 'accepted'
                       WHERE o.publication_id = ? AND """ + oscope + """
                       ORDER BY orf.occurrence_id, orf.handle""", [publication_id, *oparams]).fetchall()
            else:
                targets = con.execute(
                    """SELECT orf.occurrence_id, orf.reference_id, orf.handle, orf.resolution_state,
                              NULL, NULL, NULL, NULL, NULL
                       FROM occurrence_references orf
                       JOIN citation_occurrences o ON o.occurrence_id = orf.occurrence_id
                       WHERE o.publication_id = ? AND """ + oscope + """
                       ORDER BY orf.occurrence_id, orf.handle""", [publication_id, *oparams]).fetchall()
            judgments = {row[0]: self._judgment(row) for row in self._context_rows(
                con, f"o.publication_id = ? AND {oscope} AND {xscope}", [publication_id, *oparams, *xparams])}
        finally:
            con.close()
        by_occurrence: dict[str, list[dict[str, Any]]] = {}
        for occurrence_id, reference_id, handle, state, target, method, origin, confidence, score in targets:
            by_occurrence.setdefault(occurrence_id, []).append({
                "reference_id": reference_id, "handle": handle, "resolution_state": state,
                "target_publication_id": target, "method": method, "origin": origin,
                "confidence": confidence, "score": score,
            })
        keys = ("occurrence_id", "visible_text", "source_units", "start_offset", "end_offset", "section_id", "resolution_state")
        result = []
        for row in rows:
            item = dict(zip(keys, row, strict=True))
            item["source_units"] = self._loads(item["source_units"])
            item["references"] = [self._drop_nulls(r) for r in by_occurrence.get(item["occurrence_id"], [])]
            item.update(judgments.get(item["occurrence_id"], {}))
            result.append(self._drop_nulls(item))
        return result

    def references_for(self, publication_id: str, revision: str | None = None) -> list[dict[str, Any]]:
        """The publication's bibliography; ``link`` is the accepted link target or ``None``.
        At schema v10 only the representative revision's rows (or ``revision``'s) are read."""
        con = self._open_read()
        try:
            version = schema_version(con)
            rscope, rparams = revision_scope_sql(version, "r", revision=revision)
            xscope = revision_scope_sql(version, "x", "o.publication_id", revision=revision)
            has_links = self._has_links(con)
            select = """SELECT r.reference_id, r.handle, r.printed_text, r.fields, r.status,
                               l.link_id, l.publication_id, p.title, l.method, l.origin, l.confidence, l.score
                        FROM bibliography_references r """
            if has_links:
                select += """LEFT JOIN reference_links l ON l.reference_id = r.reference_id AND l.status = 'accepted'
                              LEFT JOIN publications p ON p.publication_id = l.publication_id """
            else:
                select = select.replace("l.link_id, l.publication_id, p.title, l.method, l.origin, l.confidence, l.score",
                                        "NULL, NULL, NULL, NULL, NULL, NULL, NULL")
            rows = con.execute(select + f"WHERE r.publication_id = ? AND {rscope} ORDER BY length(r.handle), r.handle",
                               [publication_id, *rparams]).fetchall()
            mentions = self._mentions(con, f"r.publication_id = ? AND {rscope}", [publication_id, *rparams], xscope)
        finally:
            con.close()
        result = []
        for ref_id, handle, printed, fields, status, link_id, target, title, method, origin, confidence, score in rows:
            item = {
                "reference_id": ref_id, "handle": handle, "printed_text": printed,
                "fields": self._loads(fields), "status": status,
                "contexts": [self._drop_nulls(m) for m in mentions.get(ref_id, [])],
            }
            if link_id is not None:
                item["link"] = self._drop_nulls({
                    "link_id": link_id, "publication_id": target, "title": title,
                    "method": method, "origin": origin, "confidence": confidence, "score": score,
                })
            result.append(self._drop_nulls(item))
        return result

    def _mentions(self, con: Any, where: str, params: list[Any],
                  ctx_scope: tuple[str, list[Any]] = ("TRUE", [])) -> dict[str, list[dict[str, Any]]]:
        """Per reference_id: its in-text occurrences with context and purpose/stance/claim where stored."""
        rows = con.execute(
            "SELECT orf.reference_id, o.occurrence_id FROM occurrence_references orf "
            "JOIN citation_occurrences o ON o.occurrence_id = orf.occurrence_id "
            "JOIN bibliography_references r ON r.reference_id = orf.reference_id "
            "WHERE " + where + " ORDER BY orf.reference_id, o.occurrence_id", params).fetchall()
        ctx_where = "o.occurrence_id IN (SELECT o2.occurrence_id FROM citation_occurrences o2 JOIN occurrence_references f ON f.occurrence_id = o2.occurrence_id JOIN bibliography_references r ON r.reference_id = f.reference_id WHERE " + where + ")"
        if ctx_scope[0] != "TRUE":  # v10: only contexts of the scoped revision (citation_contexts x)
            ctx_where += " AND " + ctx_scope[0]
        judgments = {row[0]: self._judgment(row) for row in self._context_rows(con, ctx_where, [*params, *ctx_scope[1]])}
        empty = {"context": None, "purpose": None, "stance": None, "claim": None, "confidence": None}
        result: dict[str, list[dict[str, Any]]] = {}
        for reference_id, occurrence_id in rows:
            result.setdefault(reference_id, []).append({"occurrence_id": occurrence_id, **judgments.get(occurrence_id, empty)})
        return result

    def _citing_mentions(self, con: Any, reference_ids: list[str], include_contexts: bool) -> dict[str, list[dict[str, Any]]]:
        """Per given reference_id: its in-text mentions.

        Compact rows carry ``occurrence_id``, ``purpose`` and ``stance``; with
        ``include_contexts`` they also carry the text context, claim and
        confidence. Only the listed references are read.
        """
        if not reference_ids:
            return {}
        marks = ", ".join("?" for _ in reference_ids)
        scope = f"orf.reference_id IN ({marks})"
        rows = con.execute(
            "SELECT orf.reference_id, o.occurrence_id FROM occurrence_references orf "
            "JOIN citation_occurrences o ON o.occurrence_id = orf.occurrence_id "
            f"WHERE {scope} ORDER BY orf.reference_id, o.occurrence_id", reference_ids).fetchall()
        judgments = {row[0]: self._judgment(row) for row in self._context_rows(
            con, f"o.occurrence_id IN (SELECT orf.occurrence_id FROM occurrence_references orf WHERE {scope})", reference_ids)}
        empty = {"context": None, "purpose": None, "stance": None, "claim": None, "confidence": None}
        result: dict[str, list[dict[str, Any]]] = {}
        for reference_id, occurrence_id in rows:
            judged = judgments.get(occurrence_id, empty)
            if include_contexts:
                entry = {"occurrence_id": occurrence_id, **judged}
            else:
                entry = {"occurrence_id": occurrence_id, "purpose": judged["purpose"], "stance": judged["stance"]}
            result.setdefault(reference_id, []).append(entry)
        return result

    def _judged_counts(self, con: Any, publication_id: str) -> dict[str, dict[str, int]]:
        """Judged mentions of every accepted citing reference, counted by purpose and by stance."""
        counts: dict[str, dict[str, int]] = {"purpose": {}, "stance": {}}
        if not self._has_judgments(con):
            return counts
        rscope = revision_scope_sql(schema_version(con), "r")[0]
        scoped, scope_where = ("", "") if rscope == "TRUE" else (
            "\n               JOIN bibliography_references r ON r.reference_id = l.reference_id", " AND " + rscope)
        rows = con.execute(
            """SELECT x.purpose, x.stance, COUNT(*)
               FROM reference_links l
               JOIN occurrence_references orf ON orf.reference_id = l.reference_id
               JOIN citation_occurrences o ON o.occurrence_id = orf.occurrence_id
               JOIN citation_contexts x ON x.occurrence_id = o.occurrence_id""" + scoped + """
               WHERE l.publication_id = ? AND l.status = 'accepted'""" + scope_where + """
               GROUP BY x.purpose, x.stance""", [publication_id]).fetchall()
        for purpose, stance, count in rows:
            if purpose is not None:
                counts["purpose"][purpose] = counts["purpose"].get(purpose, 0) + count
            if stance is not None:
                counts["stance"][stance] = counts["stance"].get(stance, 0) + count
        return counts

    # -- citation ranking (computed per call, nothing stored) ---------------------------------

    def _graph_edges(self, con: Any, include_s2: bool) -> list[tuple[str, str]]:
        if not self._has_table(con, "citation_edges"):
            return []
        flt = "" if include_s2 else " WHERE source = 'printed'"
        return con.execute(
            "SELECT DISTINCT citing_publication_id, cited_publication_id FROM citation_edges" + flt).fetchall()

    @staticmethod
    def _check_seeds(con: Any, seeds: list[str]) -> list[str]:
        seeds = list(dict.fromkeys(seeds))
        known = {r[0] for r in con.execute(
            "SELECT publication_id FROM publications WHERE publication_id IN (SELECT unnest(?))", [seeds]).fetchall()}
        missing = [s for s in seeds if s not in known]
        if missing:
            raise ValueError("unknown seed publication ids: " + ", ".join(missing))
        return seeds

    def _pub_rows(self, con: Any, ids: list[str]) -> dict[str, tuple]:
        if not ids:
            return {}
        out = {}
        for pid, year, authors, state, title in con.execute(
                "SELECT publication_id, year, authors, state, title FROM publications "
                "WHERE publication_id IN (SELECT unnest(?))", [ids]).fetchall():
            names = self._loads(authors) or []
            out[pid] = (state, year, names[0] if names else None, title)
        return out

    def rank(
        self, seeds: list[str] | None = None, limit: int = 50, reverse: bool = False,
        include_s2: bool = True, exclude_seeds: bool = True, states: list[str] | None = None,
        exclude_states: list[str] | None = None,
    ) -> dict[str, Any]:
        """PageRank over the citation graph (citing -> cited, DISTINCT pairs, unweighted).

        Teleport (and dangling mass) is uniform over ``seeds`` (personalized) or over all nodes.
        ``reverse`` flips the edges (forward = works the seeds build on; reverse = newer works building on the seeds).  Zero-score nodes are dropped.  ``states`` filters after ranking.  Scores sum to 1 per call.
        """
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        alpha, max_iter, tol = 0.85, 300, 1e-8  # L1 error contracts by alpha per step: 1e-8 needs ~115 steps from a point-mass start
        con = self._open_read()
        try:
            seeds = self._check_seeds(con, seeds) if seeds else []
            edges = self._graph_edges(con, include_s2)
            index: dict[str, int] = {}
            for a, b in edges:
                index.setdefault(a, len(index))
                index.setdefault(b, len(index))
            for sd in seeds:
                index.setdefault(sd, len(index))
            n = len(index)
            ids = list(index)
            out: list[list[int]] = [[] for _ in range(n)]
            in_printed = [0] * n
            in_s2 = [0] * n
            for a, b in edges:
                u, v = (index[b], index[a]) if reverse else (index[a], index[b])
                out[u].append(v)
            if edges:
                for cited, source, cnt in con.execute(
                        "SELECT cited_publication_id, source, COUNT(DISTINCT citing_publication_id) "
                        "FROM citation_edges GROUP BY cited_publication_id, source").fetchall():
                    i = index.get(cited)
                    if i is None:
                        continue
                    if source == "printed":
                        in_printed[i] = cnt
                    elif include_s2:
                        in_s2[i] = cnt
            if n == 0:
                return {"columns": [], "rows": [], "iterations": 0, "converged": True, "nodes": 0, "edges": 0,
                        "source": "printed+s2" if include_s2 else "printed", "total": 0, "truncated": False}
            if seeds:
                tele = [0.0] * n
                for sd in seeds:
                    tele[index[sd]] = 1.0 / len(seeds)
            else:
                tele = [1.0 / n] * n
            tele_nodes = [(i, w) for i, w in enumerate(tele) if w]
            outdeg = [len(o) for o in out]
            dangling = [i for i in range(n) if outdeg[i] == 0]
            r = tele[:]
            iterations, converged = 0, False
            for iterations in range(1, max_iter + 1):
                dmass = sum(r[i] for i in dangling)
                new = [0.0] * n
                for u in range(n):
                    if outdeg[u]:
                        share = alpha * r[u] / outdeg[u]
                        for v in out[u]:
                            new[v] += share
                base = alpha * dmass + (1 - alpha)
                for i, w in tele_nodes:
                    new[i] += base * w
                diff = sum(abs(new[i] - r[i]) for i in range(n))
                r = new
                if diff < tol:
                    converged = True
                    break
            order = sorted(range(n), key=lambda i: (-r[i], ids[i]))
            if exclude_seeds and seeds:
                skip = {index[sd] for sd in seeds}
                order = [i for i in order if i not in skip]
            info = self._pub_rows(con, ids)
        finally:
            con.close()
        wanted = set(states) if states else None
        unwanted = set(exclude_states or ())
        rows = []
        total = 0
        for i in order:
            meta = info.get(ids[i], (None, None, None, None))
            if r[i] <= 0.0 or (wanted is not None and meta[0] not in wanted) or meta[0] in unwanted:
                continue
            total += 1
            if len(rows) < limit:
                rows.append([len(rows) + 1, ids[i], r[i], *meta, in_printed[i], in_s2[i]])
        return {"columns": ["rank", "id", "score", "state", "year", "first_author", "title", "in_printed", "in_s2"],
                "rows": rows, "iterations": iterations, "converged": converged, "nodes": n, "edges": len(edges),
                "source": "printed+s2" if include_s2 else "printed", "reverse": reverse, "seeds": seeds,
                "total": total, "truncated": total > len(rows)}

    def related(self, seeds: list[str], method: str = "cocited", limit: int = 50, include_s2: bool = True,
                exclude_states: list[str] | None = None) -> dict[str, Any]:
        """Papers sharing links with ALL ``seeds``: ``cocited`` (cited by the same papers that cite a seed)
        or ``coupling`` (citing the same works a seed cites).  ``shared`` counts the shared linking papers
        (cocited) or shared cited works (coupling) per candidate; ``seeds`` lists which seeds it relates to."""
        if method not in ("cocited", "coupling"):
            raise ValueError("method must be 'cocited' or 'coupling'")
        if not seeds:
            raise ValueError("seeds must not be empty")
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        con = self._open_read()
        try:
            seeds = self._check_seeds(con, seeds)
            edges = self._graph_edges(con, include_s2)
            sset = set(seeds)
            by_citing: dict[str, set[str]] = {}
            by_cited: dict[str, set[str]] = {}
            for a, b in edges:
                by_citing.setdefault(a, set()).add(b)
                by_cited.setdefault(b, set()).add(a)
            shared: dict[str, int] = {}
            which: dict[str, set[str]] = {}
            if method == "cocited":
                # linker c cites seed(s) and candidate x
                for c, cited in by_citing.items():
                    hit = cited & sset
                    if not hit:
                        continue
                    for x in cited - sset:
                        shared[x] = shared.get(x, 0) + 1
                        which.setdefault(x, set()).update(hit)
            else:
                # linker w cited by seed(s) and candidate x
                for w, citers in by_cited.items():
                    hit = citers & sset
                    if not hit:
                        continue
                    for x in citers - sset:
                        shared[x] = shared.get(x, 0) + 1
                        which.setdefault(x, set()).update(hit)
            order = sorted(shared, key=lambda x: (-shared[x], x))
            if exclude_states:
                allinfo = self._pub_rows(con, order)
                order = [x for x in order if allinfo.get(x, (None,))[0] not in set(exclude_states)]
            info = self._pub_rows(con, order[:limit])
        finally:
            con.close()
        rows = []
        for x in order[:limit]:
            meta = info.get(x, (None, None, None, None))
            rows.append([len(rows) + 1, x, shared[x], sorted(which[x]), *meta])
        return {"columns": ["rank", "id", "shared", "seeds", "state", "year", "first_author", "title"],
                "rows": rows, "method": method, "seeds": seeds, "source": "printed+s2" if include_s2 else "printed",
                "total": len(order), "truncated": len(order) > len(rows)}

    def cited_by(
        self, publication_id: str, limit: int = 200, include_contexts: bool = False,
        include_s2: bool = True, offset: int = 0,
    ) -> dict[str, Any]:
        """Publications citing ``publication_id``: printed links first, then S2-only citers.

        Printed rows (``source`` "printed"): one per citing reference with an accepted link;
        ``occurrences`` counts its in-text mentions.  Compact rows carry ``mentions``
        (occurrence_id, purpose, stance); with ``include_contexts`` they carry ``contexts``
        instead (context, purpose, stance, claim, confidence), at most
        ``MAX_CONTEXTS_PER_REFERENCE`` per row, with ``contexts_truncated``.  With
        ``include_s2`` (default) publications that S2 says cite this one, and that have no
        printed link to it, follow as rows with ``source`` "s2" (``state`` "s2_stub" for
        stubs).  ``total_printed`` / ``total_s2_only`` split ``total``; ``offset``/``limit``
        page through both.  ``by_purpose``/``by_stance`` count all judged printed mentions.
        Empty on a v1 corpus.
        """
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if offset < 0:
            raise ValueError("offset must be >= 0")
        con = self._open_read()
        try:
            if not self._has_links(con):
                return {"publication_id": publication_id, "total": 0, "truncated": False, "citing": []}
            rscope, _ = revision_scope_sql(schema_version(con), "r")
            total = con.execute(
                "SELECT COUNT(*) FROM reference_links l JOIN bibliography_references r ON r.reference_id = l.reference_id "
                f"WHERE l.publication_id = ? AND l.status = 'accepted' AND {rscope}", [publication_id]).fetchone()[0] \
                if rscope != "TRUE" else \
                con.execute("SELECT COUNT(*) FROM reference_links WHERE publication_id = ? AND status = 'accepted'", [publication_id]).fetchone()[0]
            rows = con.execute(
                """SELECT r.publication_id, c.title, c.year, r.reference_id, r.handle,
                          l.method, l.origin, l.confidence, l.score,
                          (SELECT COUNT(*) FROM occurrence_references orf WHERE orf.reference_id = r.reference_id)
                   FROM reference_links l
                   JOIN bibliography_references r ON r.reference_id = l.reference_id
                   LEFT JOIN publications c ON c.publication_id = r.publication_id
                   WHERE l.publication_id = ? AND l.status = 'accepted' AND """ + rscope + """
                   ORDER BY r.publication_id, r.reference_id LIMIT ? OFFSET ?""", [publication_id, limit, offset]).fetchall()
            mentions = self._citing_mentions(con, [row[3] for row in rows], include_contexts)
            counts = self._judged_counts(con, publication_id)
            s2_total, s2_rows = 0, []
            if include_s2 and self._has_table(con, "s2_citer_links"):
                where = """FROM s2_citing c JOIN s2_citer_links k ON k.accepted_s2_id = c.s2_id
                           JOIN publications p ON p.publication_id = k.publication_id
                           WHERE c.cited_publication_id = ? AND k.publication_id <> ?
                             AND NOT EXISTS (SELECT 1 FROM reference_links l JOIN bibliography_references r ON r.reference_id = l.reference_id
                                             WHERE l.status = 'accepted' AND l.publication_id = ? AND r.publication_id = k.publication_id
                                               AND """ + rscope + ")"
                scope = [publication_id, publication_id, publication_id]
                s2_total = con.execute(f"SELECT COUNT(DISTINCT k.publication_id) {where}", scope).fetchone()[0]
                room = limit - len(rows)
                if room > 0:
                    s2_rows = con.execute(
                        f"""SELECT k.publication_id, p.title, p.year, p.state, MIN(k.method), MIN(k.confidence), MIN(k.score), MIN(k.s2_id),
                                   (SELECT MIN(sr.oa_pdf_url) FROM s2_records sr WHERE sr.subject_kind = 'publication' AND sr.subject_id = k.publication_id)
                            {where} GROUP BY k.publication_id, p.title, p.year, p.state
                            ORDER BY p.year DESC NULLS LAST, k.publication_id LIMIT ? OFFSET ?""",
                        [*scope, room, max(0, offset - total)]).fetchall()
        finally:
            con.close()
        keys = ("citing_publication_id", "citing_title", "citing_year", "reference_id", "handle", "method", "origin", "confidence", "score", "occurrences")
        citing = []
        for row in rows:
            item = self._drop_nulls(dict(zip(keys, row, strict=True)))
            item["source"] = "printed"
            found = [self._drop_nulls(m) for m in mentions.get(item["reference_id"], [])]
            if include_contexts:
                item["contexts_truncated"] = len(found) > MAX_CONTEXTS_PER_REFERENCE
                item["contexts"] = found[:MAX_CONTEXTS_PER_REFERENCE]
            else:
                item["mentions"] = found
            citing.append(item)
        for pid, title, year, state, method, confidence, score, s2_id, oa_url in s2_rows:
            citing.append(self._drop_nulls({
                "citing_publication_id": pid, "citing_title": title, "citing_year": year, "source": "s2",
                "state": state, "method": method, "origin": "s2", "confidence": confidence, "score": score, "s2_id": s2_id,
                "oa_pdf_url": oa_url}))
        grand = total + s2_total
        result = {
            "publication_id": publication_id, "total": grand, "total_printed": total,
            "offset": offset, "truncated": offset + len(citing) < grand,
            "by_purpose": counts["purpose"], "by_stance": counts["stance"],
            "citing": citing,
        }
        if include_s2:
            result["total_s2_only"] = s2_total
        return result

    def summaries_for(self, publication_id: str, revision: str | None = None) -> dict[str, Any]:
        """The document summary (`paper`, or None) and the per-section summaries in section order
        (`sections`, summary fields None for sections without one), for the given or current revision."""
        con = self._open_read()
        try:
            version = schema_version(con)
            dscope, dparams = revision_scope_sql(version, "d", revision=revision)
            sscope, sparams = revision_scope_sql(version, "s", revision=revision)
            paper = con.execute(f"SELECT summary, evidence, status, provenance FROM document_summaries d WHERE publication_id = ? AND {dscope}",
                                [publication_id, *dparams]).fetchone()
            level = "s.level" if version >= 9 else "NULL"
            sections = con.execute(f"SELECT s.section_id, s.heading, x.summary, x.evidence, x.status, x.provenance, {level} FROM sections s LEFT JOIN section_summaries x ON x.section_id = s.section_id AND {revision_scope_sql(version, 'x', 's.publication_id', revision=revision)[0]} WHERE s.publication_id = ? AND {sscope} ORDER BY s.ordinal",
                                   [*revision_scope_sql(version, 'x', 's.publication_id', revision=revision)[1], publication_id, *sparams]).fetchall()
        finally:
            con.close()
        paper_out = None
        if paper is not None:
            paper_out = {"summary": paper[0], "evidence": self._loads(paper[1]), "status": paper[2], "provenance": self._loads(paper[3])}
        return {
            "paper": paper_out,
            "sections": [
                {"section_id": sid, "heading": heading, "summary": summary,
                 "evidence": self._loads(evidence), "status": status, "provenance": self._loads(prov), "level": level}
                for sid, heading, summary, evidence, status, prov, level in sections
            ],
        }

    def analysis_for(self, publication_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        """The publication's analysis records (record_id, kind, payload, status, provenance),
        optionally only one kind."""
        con = self._open_read()
        try:
            if kind is None:
                rows = con.execute("SELECT record_id, kind, payload, status, provenance FROM analysis_records WHERE publication_id = ? ORDER BY kind, record_id", [publication_id]).fetchall()
            else:
                rows = con.execute("SELECT record_id, kind, payload, status, provenance FROM analysis_records WHERE publication_id = ? AND kind = ? ORDER BY record_id", [publication_id, kind]).fetchall()
        finally:
            con.close()
        result = [dict(zip(("record_id", "kind", "payload", "status", "provenance"), row, strict=True)) for row in rows]
        for item in result:
            item["payload"] = self._loads(item["payload"])
            item["provenance"] = self._loads(item["provenance"])
        return result

    # ------------------------------------------------------------------
    # Semantic Scholar evidence (written only by S2Service; read by query)
    # ------------------------------------------------------------------

    def s2_prepare(self) -> None:
        """Open the writer once so the database is migrated to the S2 schema."""
        with self._connection():
            pass

    def s2_candidates(self, kind: str, ids_filter: list[str] | None = None) -> list[dict[str, Any]]:
        """Light rows to resolve: id, doi, title_key, request_key and the cached record state.

        ``publication``: every publication.  ``reference``: bibliography references without an
        accepted link that have a DOI or a title key.
        """
        flt, params = "", []
        if ids_filter:
            flt = " AND {col} IN (" + ", ".join("?" * len(ids_filter)) + ")"
            params = list(ids_filter)
        con = self._open_read()
        try:
            if kind == "publication":
                sql = """SELECT p.publication_id, k.title_key,
                           (SELECT value FROM publication_identifiers i WHERE i.publication_id = p.publication_id AND i.scheme = 'doi' LIMIT 1),
                           sr.status, sr.request_key, sr.fetched_at
                         FROM publications p LEFT JOIN publication_keys k USING(publication_id)
                         LEFT JOIN s2_records sr ON sr.subject_kind = 'publication' AND sr.subject_id = p.publication_id
                         WHERE p.state <> 's2_stub'""" + flt.format(col="p.publication_id")
            elif kind == "reference":
                sql = """SELECT k.reference_id, k.title_key, k.doi, sr.status, sr.request_key, sr.fetched_at
                         FROM reference_keys k
                         LEFT JOIN s2_records sr ON sr.subject_kind = 'reference' AND sr.subject_id = k.reference_id
                         WHERE (k.doi IS NOT NULL OR k.title_key IS NOT NULL)
                           AND NOT EXISTS (SELECT 1 FROM reference_links l WHERE l.accepted_reference_id = k.reference_id)""" + flt.format(col="k.reference_id")
            else:
                raise ValueError(f"unknown subject kind: {kind}")
            rows = con.execute(sql + " ORDER BY 1", params).fetchall()
        finally:
            con.close()
        result = []
        for subject_id, title_key, doi, status, key, fetched in rows:
            doi = ids.normalize_doi(doi)
            if not doi and not title_key:
                continue
            result.append({
                "subject_id": subject_id, "doi": doi, "title_key": title_key,
                "status": status, "cached_key": key, "fetched_at": fetched,
                "request_key": _request_key(doi, title_key),
            })
        return result

    def s2_details(self, kind: str, subject_ids: list[str]) -> dict[str, dict[str, Any]]:
        """``{subject_id: {title, authors, year, doi}}`` of printed data for the selected subjects."""
        out: dict[str, dict[str, Any]] = {}
        if not subject_ids:
            return out
        con = self._open_read()
        try:
            for start in range(0, len(subject_ids), 400):
                chunk = subject_ids[start:start + 400]
                marks = ", ".join("?" * len(chunk))
                if kind == "publication":
                    rows = con.execute(
                        f"""SELECT p.publication_id, p.title, p.authors, p.year,
                              (SELECT value FROM publication_identifiers i WHERE i.publication_id = p.publication_id AND i.scheme = 'doi' LIMIT 1)
                            FROM publications p WHERE p.publication_id IN ({marks})""", chunk).fetchall()
                    for pid, title, authors, year, doi in rows:
                        out[pid] = {"title": title, "authors": self._loads(authors) or [], "year": year, "doi": ids.normalize_doi(doi)}
                else:
                    rows = con.execute(
                        f"SELECT reference_id, fields, printed_text FROM bibliography_references WHERE reference_id IN ({marks})", chunk).fetchall()
                    for rid, fields, printed in rows:
                        merged, _ = ids.merge_fields(self._loads(fields), printed)
                        authors = merged.get("authors") or []
                        out[rid] = {
                            "title": merged.get("title"), "authors": [authors] if isinstance(authors, str) else list(authors),
                            "year": merged.get("year"), "doi": ids.normalize_doi(merged.get("doi")),
                        }
        finally:
            con.close()
        return out

    def s2_save_records(self, rows: list[dict[str, Any]]) -> int:
        """Replace ``s2_records`` rows (key: subject_kind, subject_id) in one locked transaction."""
        if not rows:
            return 0
        with self._connection() as con:
            for row in rows:
                previous = con.execute(
                    "SELECT s2_id, citing_unresolvable FROM s2_records WHERE subject_kind = ? AND subject_id = ?",
                    [row["subject_kind"], row["subject_id"]]).fetchone()
                kept = previous[1] if previous is not None and previous[0] == row.get("s2_id") else None
                con.execute("DELETE FROM s2_records WHERE subject_kind = ? AND subject_id = ?", [row["subject_kind"], row["subject_id"]])
                names = ("external_ids",) + _S2_VALUE_COLUMNS
                con.execute(
                    f"""INSERT INTO s2_records(subject_kind, subject_id, s2_id, match_method, match_score, status, request_key,
                                               citing_unresolvable, {", ".join(names)})
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, {_s2_placeholders(names)})""",
                    [row["subject_kind"], row["subject_id"], row.get("s2_id"), row.get("match_method"),
                     row.get("match_score"), row["status"], row.get("request_key"), kept, *_s2_values(row, names)],
                )
        return len(rows)

    def s2_found(self, kind: str, ids_filter: list[str] | None = None) -> list[dict[str, Any]]:
        """Found ``s2_records`` rows: subject_id, s2_id, oa_pdf_url, citation_count."""
        flt, params = "", []
        if ids_filter:
            flt = " AND subject_id IN (" + ", ".join("?" * len(ids_filter)) + ")"
            params = list(ids_filter)
        con = self._open_read()
        try:
            rows = con.execute(
                "SELECT subject_id, s2_id, oa_pdf_url, citation_count, citing_unresolvable FROM s2_records "
                "WHERE subject_kind = ? AND status = 'found' AND s2_id IS NOT NULL"
                " AND subject_id NOT IN (SELECT publication_id FROM publications WHERE state = 's2_stub')" + flt + " ORDER BY subject_id",
                [kind, *params]).fetchall()
        finally:
            con.close()
        return [dict(zip(("subject_id", "s2_id", "oa_pdf_url", "citation_count", "citing_unresolvable"), r, strict=True)) for r in rows]

    def s2_set_unresolvable(self, publication_id: str, count: int) -> None:
        """Store how many citing entries S2 listed for this seed without a paperId (they cannot be kept)."""
        with self._connection() as con:
            con.execute("UPDATE s2_records SET citing_unresolvable = ? WHERE subject_kind = 'publication' AND subject_id = ?", [count, publication_id])

    def s2_duplicate_seeds(self) -> list[dict[str, Any]]:
        """Publications whose found S2 record resolves to the same ``s2_id``."""
        con = self._open_read()
        try:
            rows = con.execute(
                """SELECT s2_id, list(subject_id ORDER BY subject_id) FROM s2_records
                   WHERE subject_kind = 'publication' AND status = 'found' AND s2_id IS NOT NULL AND subject_id NOT IN (SELECT publication_id FROM publications WHERE state = 's2_stub')
                   GROUP BY s2_id HAVING COUNT(*) > 1 ORDER BY s2_id""").fetchall()
        finally:
            con.close()
        return [{"s2_id": r[0], "publication_ids": list(r[1])} for r in rows]

    def s2_set_counts(self, counts: dict[str, int]) -> int:
        """Set ``citation_count`` on every record with that ``s2_id``."""
        if not counts:
            return 0
        with self._connection() as con:
            for s2_id, count in counts.items():
                con.execute("UPDATE s2_records SET citation_count = ?, fetched_at = current_timestamp WHERE s2_id = ?", [count, s2_id])
        return len(counts)

    def s2_citing_known(self, publication_id: str) -> set[str]:
        """The S2 ids of citers already stored for this publication."""
        con = self._open_read()
        try:
            return {r[0] for r in con.execute("SELECT s2_id FROM s2_citing WHERE cited_publication_id = ?", [publication_id]).fetchall()}
        finally:
            con.close()

    def s2_save_citing(self, publication_id: str, rows: list[dict[str, Any]]) -> int:
        """Store (insert or replace) S2 citer rows for a cited publication; returns how many rows."""
        if not rows:
            return 0
        with self._connection() as con:
            for row in rows:
                names = ("external_ids",) + _S2_VALUE_COLUMNS
                con.execute(
                    f"""INSERT OR REPLACE INTO s2_citing(cited_publication_id, s2_id, title, year, authors, doi, {", ".join(names)})
                       VALUES (?, ?, ?, ?, CAST(? AS JSON), ?, {_s2_placeholders(names)})""",
                    [publication_id, row["s2_id"], row.get("title"), ids.year_value(row.get("year")),
                     _json(row.get("authors") or []), ids.normalize_doi(row.get("doi")), *_s2_values(row, names)],
                )
        return len(rows)

    def s2_link_citing(self, publication_ids: list[str] | None = None) -> dict[str, Any]:
        """Link unlinked references of corpus papers that S2 says cite a corpus paper (origin ``s2``).

        Link-only and forgiving: a citing row is matched to a corpus publication by DOI, by a
        found S2 record, or by title agreeing with nothing contradicting; the reference is then
        matched to the cited publication by DOI or by the same title rule.  Existing accepted
        links are never touched and no publication is created.
        """
        flt, params = "", []
        if publication_ids:
            flt = " WHERE cited_publication_id IN (" + ", ".join("?" * len(publication_ids)) + ")"
            params = list(publication_ids)
        created: list[tuple[str, str]] = []
        with self._connection() as con:
            cited_ids = [r[0] for r in con.execute("SELECT DISTINCT cited_publication_id FROM s2_citing" + flt, params).fetchall()]
            batch_id = _id("batch", "s2", *cited_ids[:50], str(time.time_ns()))
            for cited in cited_ids:
                target = con.execute("SELECT title, authors, year FROM publications WHERE publication_id = ?", [cited]).fetchone()
                if target is None:
                    continue
                cited_doi = con.execute("SELECT value FROM publication_identifiers WHERE publication_id = ? AND scheme = 'doi'", [cited]).fetchone()
                cited_work = {"title": target[0], "authors": self._loads(target[1]) or [], "year": target[2]}
                cited_key = ids.title_key(target[0])
                for s2_id, title, year, authors, doi in con.execute(
                    "SELECT s2_id, title, year, authors, doi FROM s2_citing WHERE cited_publication_id = ?", [cited]
                ).fetchall():
                    citing_work = {"title": title, "year": year, "authors": [a.get("name") if isinstance(a, dict) else a for a in self._loads(authors) or []]}
                    sources: set[str] = set()
                    if doi:
                        sources.update(r[0] for r in con.execute(
                            "SELECT publication_id FROM publication_identifiers WHERE scheme = 'doi' AND value = ?", [doi]).fetchall())
                    sources.update(r[0] for r in con.execute(
                        "SELECT subject_id FROM s2_records WHERE subject_kind = 'publication' AND status = 'found' AND s2_id = ?", [s2_id]).fetchall())
                    tkey = ids.title_key(title)
                    if tkey:
                        for pid, ptitle, pauthors, pyear in con.execute(
                            """SELECT p.publication_id, p.title, p.authors, p.year FROM publication_keys k
                               JOIN publications p USING(publication_id) WHERE k.title_key = ?""", [tkey]).fetchall():
                            if works_agree(citing_work, {"title": ptitle, "authors": self._loads(pauthors) or [], "year": pyear}):
                                sources.add(pid)
                    for source in sorted(sources - {cited}):
                        refs = con.execute(
                            """SELECT k.reference_id, k.title_key, k.year, k.first_author, k.doi FROM reference_keys k
                               WHERE k.publication_id = ?
                                 AND NOT EXISTS (SELECT 1 FROM reference_links l WHERE l.accepted_reference_id = k.reference_id)""",
                            [source]).fetchall()
                        for reference_id, rtitle_key, ryear, rauthor, rdoi in refs:
                            by_doi = bool(cited_doi and rdoi and ids.normalize_doi(rdoi) == cited_doi[0])
                            by_title = False
                            if not by_doi and rtitle_key and rtitle_key == cited_key:
                                by_title = not (
                                    ryear is not None and target[2] is not None and abs(ryear - target[2]) > S2_YEAR_WINDOW
                                ) and not (
                                    rauthor and ids.author_keys(ids.clean_authors(cited_work["authors"]))
                                    and rauthor not in ids.author_keys(ids.clean_authors(cited_work["authors"]))
                                )
                            if not (by_doi or by_title):
                                continue
                            con.execute(
                                "INSERT INTO link_batches(batch_id, kind, counts) VALUES (?, 'relink', NULL) ON CONFLICT DO NOTHING", [batch_id])
                            add_reference_link(
                                con, reference_id=reference_id, publication_id=cited,
                                method="doi" if by_doi else "title_author_year", origin="s2",
                                confidence="exact" if by_doi else "probable", batch_id=batch_id,
                            )
                            created.append((reference_id, cited))
            if created:
                con.execute("UPDATE link_batches SET counts = CAST(? AS JSON) WHERE batch_id = ?", [_json({"created": len(created), "origin": "s2"}), batch_id])
            assert_link_invariants(con)
        return {"created": len(created), "batch_id": batch_id if created else None}

    def s2_identify_citers(self, seed_ids: list[str] | None = None) -> dict[str, Any]:
        """Identify every stored S2 citer with a publication (append-only ``s2_citer_links`` rows).

        Per ``s2_id``: exact by DOI or by a found S2 record of a publication, else probable by
        ``works_agree`` on the title (any publication, legacy stubs included); no match gives
        the ``s2_stub`` publication ``s2_<s2_id>`` (created once, reused).  A citer with an
        accepted row is re-pointed (superseding row) only when a strictly better target
        appears; stubs are never edited.  No network.
        """
        flt, params = "", []
        if seed_ids:
            flt = " WHERE cited_publication_id IN (" + ", ".join("?" * len(seed_ids)) + ")"
            params = list(seed_ids)
        counts = {"citers": 0, "identified": 0, "superseded": 0, "unchanged": 0,
                  "stubs_created": 0, "stubs_reused": 0, "to_existing": 0, "to_stub": 0}
        with self._connection() as con:
            citers = con.execute(
                "SELECT s2_id, any_value(title), any_value(year), CAST(any_value(authors) AS VARCHAR), any_value(doi), "
                "any_value(json_extract_string(external_ids, '$.ArXiv')) "
                "FROM s2_citing" + flt + " GROUP BY s2_id ORDER BY s2_id", params).fetchall()
            states = dict(con.execute("SELECT publication_id, state FROM publications").fetchall())
            doi_map: dict[str, list[str]] = {}
            for value, pid in con.execute("SELECT value, publication_id FROM publication_identifiers WHERE scheme = 'doi'").fetchall():
                doi_map.setdefault(value, []).append(pid)
            arxiv_map: dict[str, list[str]] = {}
            s2_map: dict[str, list[str]] = {}
            for scheme, value, pid in con.execute(
                "SELECT i.scheme, i.value, i.publication_id FROM publication_identifiers i JOIN publications p USING(publication_id) "
                "WHERE i.scheme IN ('arxiv', 's2') AND p.state <> 's2_stub'").fetchall():
                (arxiv_map if scheme == "arxiv" else s2_map).setdefault(value, []).append(pid)
            for sid, pid in con.execute(
                "SELECT s2_id, subject_id FROM s2_records WHERE subject_kind = 'publication' AND status = 'found' AND s2_id IS NOT NULL AND subject_id NOT IN (SELECT publication_id FROM publications WHERE state = 's2_stub')"
            ).fetchall():
                s2_map.setdefault(sid, []).append(pid)
            wanted = {k for k in (ids.title_key(c[1]) for c in citers) if k}
            title_map: dict[str, list[tuple[str, Any, Any, Any]]] = {}
            for key, pid, ptitle, pauthors, pyear in con.execute(
                "SELECT k.title_key, p.publication_id, p.title, CAST(p.authors AS VARCHAR), p.year "
                "FROM publication_keys k JOIN publications p USING(publication_id) WHERE p.state <> 's2_stub'").fetchall():
                if key in wanted:
                    title_map.setdefault(key, []).append((pid, ptitle, pauthors, pyear))
            accepted = {r[0]: (r[1], r[2]) for r in con.execute(
                "SELECT s2_id, publication_id, method FROM s2_citer_links WHERE status = 'accepted'").fetchall()}
            batch_id = _id("batch", "s2citers", str(time.time_ns()))
            batch_open = False

            def prefer(pids: list[str]) -> str:
                return sorted(set(pids), key=lambda x: (states.get(x) == "legacy_stub", x))[0]

            for s2_id, title, year, authors_json, doi, arxiv_raw in citers:
                counts["citers"] += 1
                names = [a.get("name") if isinstance(a, dict) else a for a in self._loads(authors_json) or []]
                work = {"title": title, "year": year, "authors": names}
                found: tuple[str, str, str, float | None] | None = None
                if doi and doi_map.get(doi):
                    found = (prefer(doi_map[doi]), "doi", "exact", None)
                elif (arxiv := ids.normalize_arxiv(arxiv_raw)) and arxiv_map.get(arxiv):
                    found = (prefer(arxiv_map[arxiv]), "s2_id", "exact", None)  # method 's2_id' = any exact id (CHECK has no 'arxiv')
                elif s2_map.get(s2_id) or s2_map.get(s2_id.lower()):
                    found = (prefer(s2_map.get(s2_id) or s2_map[s2_id.lower()]), "s2_id", "exact", None)
                else:
                    key = ids.title_key(title)
                    agreeing = [c for c in title_map.get(key, []) if works_agree(work, {"title": c[1], "authors": self._loads(c[2]) or [], "year": c[3]})] if key else []
                    if agreeing:
                        pid = prefer([c[0] for c in agreeing])
                        match = next(c for c in agreeing if c[0] == pid)
                        if key == ids.title_key(match[1]):
                            score = 1.0
                        else:
                            score = matching.title_similarity(ids.normalize_title(title), ids.normalize_title(match[1]))[0]
                        found = (pid, "title_author_year", "probable", float(score))
                current = accepted.get(s2_id)
                if found is None:
                    if current is not None:
                        counts["unchanged"] += 1
                        continue
                    stub = "s2_" + s2_id
                    if states.get(stub) == "s2_stub":
                        counts["stubs_reused"] += 1
                    else:
                        con.execute(
                            "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, 's2_stub', CAST(? AS JSON), current_timestamp, current_timestamp)",
                            [stub, "s2rev_" + s2_id, title, _json(names), ids.year_value(year),
                             _json({"source": "s2", "s2_id": s2_id, "doi": doi})])
                        states[stub] = "s2_stub"
                        counts["stubs_created"] += 1
                    found = (stub, "stub", "exact", None)
                target, method, confidence, score = found
                if current is not None:
                    old_rank = 1 if states.get(current[0]) == "s2_stub" else _CITER_RANK[current[1]]
                    if target == current[0] or _CITER_RANK[method] <= old_rank:
                        counts["unchanged"] += 1
                        continue
                if not batch_open:
                    con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES (?, 'relink', NULL)", [batch_id])
                    batch_open = True
                add_s2_citer_link(con, s2_id=s2_id, publication_id=target, method=method, confidence=confidence,
                                  score=score, batch_id=batch_id, supersede=current is not None)
                accepted[s2_id] = (target, method)
                counts["superseded" if current is not None else "identified"] += 1
                counts["to_stub" if states.get(target) == "s2_stub" else "to_existing"] += 1
            counts["stub_records"] = self._s2_stub_records(con)
            if batch_open:
                con.execute("UPDATE link_batches SET counts = CAST(? AS JSON) WHERE batch_id = ?",
                            [_json({**counts, "origin": "s2_citers"}), batch_id])
            assert_link_invariants(con)
        return {**counts, "batch_id": batch_id if batch_open else None}

    @staticmethod
    def _s2_stub_records(con: Any) -> int:
        """Give every ``s2_stub`` publication without one an ``s2_records`` row filled from its ``s2_citing`` data."""
        names = ("oa_pdf_url", "citation_count") + tuple(c for c, _ in _S2_PAPER_COLUMNS)
        before = con.execute("SELECT COUNT(*) FROM s2_records WHERE subject_kind = 'publication' AND subject_id LIKE 's2\\_%' ESCAPE '\\'").fetchone()[0]
        con.execute(
            f"""INSERT INTO s2_records(subject_kind, subject_id, s2_id, status, external_ids, {", ".join(names)})
                SELECT 'publication', 's2_' || s2_id, s2_id, 'found',
                       COALESCE(external_ids, CASE WHEN doi IS NOT NULL THEN json_object('DOI', doi) END), {", ".join(names)}
                FROM s2_citing
                WHERE 's2_' || s2_id IN (SELECT publication_id FROM publications p WHERE p.state = 's2_stub'
                      AND NOT EXISTS (SELECT 1 FROM s2_records r WHERE r.subject_kind = 'publication' AND r.subject_id = p.publication_id))
                QUALIFY row_number() OVER (PARTITION BY s2_id ORDER BY (raw IS NOT NULL) DESC, fetched_at DESC) = 1""")
        return con.execute("SELECT COUNT(*) FROM s2_records WHERE subject_kind = 'publication' AND subject_id LIKE 's2\\_%' ESCAPE '\\'").fetchone()[0] - before

    def s2_refresh_targets(self, ids_filter: list[str] | None = None) -> list[str]:
        """Distinct S2 ids stored anywhere (records of any kind, citers, stubs); ``ids`` may be S2 ids or subject ids."""
        con = self._open_read()
        try:
            rows = con.execute("SELECT s2_id FROM s2_records WHERE status = 'found' AND s2_id IS NOT NULL "
                               "UNION SELECT s2_id FROM s2_citing").fetchall()
            if ids_filter:
                wanted = set(ids_filter)
                by_subject = con.execute("SELECT s2_id FROM s2_records WHERE s2_id IS NOT NULL AND subject_id IN ("
                                         + ", ".join("?" * len(wanted)) + ")", list(wanted)).fetchall()
                wanted |= {r[0] for r in by_subject}
                return sorted(r[0] for r in rows if r[0] in wanted)
        finally:
            con.close()
        return sorted(r[0] for r in rows)

    def s2_apply_refresh(self, papers: dict[str, dict[str, Any]]) -> dict[str, int]:
        """Overwrite the S2 columns of every ``s2_records`` / ``s2_citing`` row with that ``s2_id`` (no other table)."""
        names = ("external_ids",) + _S2_VALUE_COLUMNS
        sets = ", ".join(f"{n} = {'CAST(? AS JSON)' if n in _S2_JSON_COLUMNS else '?'}" for n in names)
        counts = {"records": 0, "citing": 0}
        with self._connection() as con:
            for s2_id, paper in papers.items():
                values = _s2_values(s2_paper_columns(paper), names)
                counts["records"] += len(con.execute(
                    f"UPDATE s2_records SET {sets}, fetched_at = current_timestamp WHERE s2_id = ? RETURNING 1", [*values, s2_id]).fetchall())
                counts["citing"] += len(con.execute(f"UPDATE s2_citing SET {sets} WHERE s2_id = ? RETURNING 1", [*values, s2_id]).fetchall())
        return counts

    def s2_edge_summary(self) -> dict[str, Any]:
        """Counts of stored S2 citing edges by case, plus citers that cite two or more seeds."""
        con = self._open_read()
        try:
            row = con.execute(
                """SELECT COUNT(*),
                     COUNT(*) FILTER (WHERE k.link_id IS NULL),
                     COUNT(*) FILTER (WHERE k.link_id IS NOT NULL AND k.publication_id = c.cited_publication_id),
                     COUNT(*) FILTER (WHERE k.link_id IS NOT NULL AND k.publication_id <> c.cited_publication_id AND printed.cited IS NOT NULL),
                     COUNT(*) FILTER (WHERE k.link_id IS NOT NULL AND k.publication_id <> c.cited_publication_id AND printed.cited IS NULL AND p.state = 's2_stub'),
                     COUNT(*) FILTER (WHERE k.link_id IS NOT NULL AND k.publication_id <> c.cited_publication_id AND printed.cited IS NULL AND p.state <> 's2_stub')
                   FROM s2_citing c
                   LEFT JOIN s2_citer_links k ON k.accepted_s2_id = c.s2_id
                   LEFT JOIN publications p ON p.publication_id = k.publication_id
                   LEFT JOIN (SELECT DISTINCT r.publication_id AS citer, l.publication_id AS cited FROM reference_links l
                              JOIN bibliography_references r ON r.reference_id = l.reference_id WHERE l.status = 'accepted') printed
                     ON printed.citer = k.publication_id AND printed.cited = c.cited_publication_id""").fetchone()
            multi = con.execute(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE p.state = 's2_stub') FROM s2_citer_overlap o "
                "JOIN publications p ON p.publication_id = o.citer WHERE o.n_seeds >= 2").fetchone()
            stubs = con.execute("SELECT COUNT(*) FROM publications WHERE state = 's2_stub'").fetchone()[0]
        finally:
            con.close()
        return {"edges": row[0], "unidentified": row[1], "self": row[2], "printed_duplicate_skipped": row[3],
                "s2_to_stub": row[4], "s2_to_existing": row[5],
                "citers_ge2_seeds": multi[0], "stub_citers_ge2_seeds": multi[1], "stubs": stubs}

    def s2_preprint_targets(self, ids_filter: list[str] | None = None) -> list[dict[str, Any]]:
        """Found records with an open-access PDF whose paper is not yet ingested here.

        Unlinked references, and publications without a non-legacy workflow revision (stubs),
        skipping any S2 id that belongs to a publication already ingested by this pipeline.
        """
        flt, params = "", []
        if ids_filter:
            flt = " AND r.subject_id IN (" + ", ".join("?" * len(ids_filter)) + ")"
            params = list(ids_filter)
        con = self._open_read()
        try:
            rows = con.execute(
                """SELECT r.subject_kind, r.subject_id, r.s2_id, r.oa_pdf_url FROM s2_records r
                   WHERE r.status = 'found' AND r.s2_id IS NOT NULL AND r.oa_pdf_url IS NOT NULL
                     AND ((r.subject_kind = 'reference'
                           AND NOT EXISTS (SELECT 1 FROM reference_links l WHERE l.accepted_reference_id = r.subject_id))
                       OR (r.subject_kind = 'publication'
                           AND NOT EXISTS (SELECT 1 FROM publication_revisions v WHERE v.publication_id = r.subject_id
                                           AND v.workflow_status <> 'legacy_imported')))
                     AND NOT EXISTS (SELECT 1 FROM s2_records o JOIN publication_revisions v ON v.publication_id = o.subject_id
                                     WHERE o.subject_kind = 'publication' AND o.s2_id = r.s2_id AND v.workflow_status <> 'legacy_imported')"""
                + flt + " ORDER BY r.s2_id, r.subject_kind, r.subject_id", params).fetchall()
        finally:
            con.close()
        return [dict(zip(("subject_kind", "subject_id", "s2_id", "oa_pdf_url"), r, strict=True)) for r in rows]

    def s2_preprint_status(self, ident: str) -> dict[str, Any] | None:
        """Found S2 record for a subject id or S2 id: s2_id, oa_pdf_url, and whether that paper is already ingested here."""
        con = self._open_read()
        try:
            row = con.execute(
                """SELECT s2_id, oa_pdf_url FROM s2_records WHERE status = 'found' AND s2_id IS NOT NULL
                   AND (subject_id = ? OR s2_id = ?) ORDER BY (oa_pdf_url IS NULL), subject_kind DESC LIMIT 1""", [ident, ident]).fetchone()
            if row is None:
                return None
            ingested = con.execute(
                """SELECT COUNT(*) FROM s2_records o JOIN publication_revisions v ON v.publication_id = o.subject_id
                   WHERE o.subject_kind = 'publication' AND o.s2_id = ? AND v.workflow_status <> 'legacy_imported'""", [row[0]]).fetchone()[0] > 0
        finally:
            con.close()
        return {"s2_id": row[0], "oa_pdf_url": row[1], "ingested": ingested}

    @staticmethod
    def _has_s2(con: Any) -> bool:
        return con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 's2_records'").fetchone()[0] > 0

    @staticmethod
    def _has_table(con: Any, name: str) -> bool:
        return con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [name]).fetchone()[0] > 0

    def s2_external(self, publication_id: str) -> dict[str, Any] | None:
        """Stored S2 evidence for one publication in compact form, or None when there is none.

        Pure read of ``s2_records`` / ``s2_citing`` / ``s2_citer_links``; never touches the network.
        The citers themselves are publications (see ``cited_by``); here only the counts.
        """
        con = self._open_read()
        try:
            if not self._has_s2(con):
                return None
            wanted = ("s2_id", "citation_count", "oa_pdf_url", "external_ids", "match_method", "status", "fetched_at",
                      "citing_unresolvable", "is_open_access", "oa_status", "venue", "publication_date",
                      "publication_types", "fields_of_study", "reference_count", "abstract", "s2_url")
            have = {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 's2_records'").fetchall()}
            select = ", ".join(c if c in have else f"NULL AS {c}" for c in wanted)  # older schemas lack some columns
            record = con.execute(
                f"SELECT {select} FROM s2_records WHERE subject_kind = 'publication' AND subject_id = ?", [publication_id]).fetchone()
            total = con.execute("SELECT COUNT(*) FROM s2_citing WHERE cited_publication_id = ?", [publication_id]).fetchone()[0]
            if record is None and not total:
                return None
            external: dict[str, Any] = {}
            if record is not None:
                external["s2"] = self._drop_nulls({
                    "s2_id": record[0], "citation_count": record[1], "oa_pdf_url": record[2],
                    "external_ids": self._loads(record[3]), "match": record[4], "status": record[5],
                    "fetched_at": str(record[6]) if record[6] is not None else None,
                    "is_open_access": record[8], "oa_status": record[9], "venue": record[10], "publication_date": record[11],
                    "publication_types": self._loads(record[12]), "fields_of_study": self._loads(record[13]),
                    "reference_count": record[14], "url": record[16],
                })
            if total:
                citing: dict[str, Any] = {"total": total}
                if record is not None and record[7]:
                    citing["unresolvable"] = record[7]
                if self._has_table(con, "s2_citer_links"):
                    stubs, real = con.execute(
                        """SELECT COUNT(*) FILTER (WHERE p.state = 's2_stub'), COUNT(*) FILTER (WHERE p.state <> 's2_stub')
                           FROM s2_citing c JOIN s2_citer_links k ON k.accepted_s2_id = c.s2_id
                           JOIN publications p ON p.publication_id = k.publication_id
                           WHERE c.cited_publication_id = ?""", [publication_id]).fetchone()
                    citing.update({"in_corpus": real, "stubs": stubs, "unidentified": total - real - stubs})
                external["citing"] = citing
            return external
        finally:
            con.close()

    def s2_cites(self, publication_id: str) -> list[dict[str, Any]]:
        """Publications this one cites only according to S2 (``citation_edges`` source ``s2``)."""
        con = self._open_read()
        try:
            if not self._has_table(con, "s2_citer_links"):
                return []
            rows = con.execute(
                """SELECT DISTINCT g.cited_publication_id, p.title, p.year FROM citation_edges g
                   JOIN publications p ON p.publication_id = g.cited_publication_id
                   WHERE g.citing_publication_id = ? AND g.source = 's2' ORDER BY p.year NULLS LAST, g.cited_publication_id""",
                [publication_id]).fetchall()
        finally:
            con.close()
        return [self._drop_nulls({"cited_publication_id": r[0], "title": r[1], "year": r[2], "source": "s2"}) for r in rows]

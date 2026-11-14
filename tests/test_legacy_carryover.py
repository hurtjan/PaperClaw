"""Integration test for the identity-independent legacy carry-over (11a, migration.backfill_legacy_carryover)."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from fixtures.legacy_carryover import LABELS, build_legacy
from paperclaw_mcp.corpus import CorpusStore, _migrate
from paperclaw_mcp.migration import _bulk_insert, _many, backfill_legacy_carryover, migrate_legacy


def _rows(path: Path, sql: str, params: list | None = None) -> list[tuple]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def _changed(report: dict) -> dict[str, int]:
    return {f"{part}.{key}": value for part, body in report["parts"].items() for key, value in body["changed"].items()}


def test_carryover_dry_run_apply_and_reapply_on_v9(tmp_path):
    source = build_legacy(tmp_path / "lit.duckdb")
    target = tmp_path / "corpus.duckdb"
    migrate_legacy(source_db=source, target_db=target, dry_run=False)
    # A fresh migration already lands on v10; the explicit upgrade is then a no-op.
    assert CorpusStore(target).upgrade_schema(tmp_path / "backups", target=10)["upgraded"] is False
    assert _rows(target, "SELECT MAX(version) FROM corpus_schema") == [(10,)]

    # Dry run: counts reported, nothing written.
    dry = backfill_legacy_carryover(target, apply=False, labels=LABELS)
    assert dry["excluded_canonicals"] == {"wrong_or_junk_labels": 2, "present_in_corpus": 1}
    assert dry["parts"]["purpose"]["changed"] == {"contexts": 4}
    assert dry["parts"]["purpose"]["skipped"] == {"no_legacy_label_stays_null": 1}
    assert dry["parts"]["purpose"]["mapping"]["comparison"] == {"enum": "result_comparison", "class": "uncertain", "count": 1}
    assert dry["parts"]["authors"]["changed"]["legacy_author_id_set"] == 3
    assert dry["parts"]["authors"]["changed"]["publications_authors_appended"] == 1
    assert dry["parts"]["authors"]["skipped"] == {"excluded_canonical_publications": 1}
    assert dry["parts"]["section_text"]["changed"] == {"section_texts": 7}
    assert dry["parts"]["flags"]["flagged"] == {"placeholder": 1, "empty_summary": 1, "markup_key_tags": 3, "bracket_annotation": 1, "truncated": 1}
    assert dry["parts"]["abstract_venue"]["changed"] == {"publications": 2, "abstract": 1, "venue": 2}
    assert dry["parts"]["abstract_venue"]["skipped"] == {"excluded_canonical_publications": 1}
    assert _rows(target, "SELECT COUNT(*) FROM citation_contexts WHERE purpose IS NOT NULL") == [(0,)]
    assert _rows(target, "SELECT COUNT(*) FROM publication_authors") == [(0,)]

    applied = backfill_legacy_carryover(target, apply=True, labels=LABELS)
    assert _changed(applied) == _changed(dry)

    # Purpose: exact, synonym and uncertain values; raw label kept; NULL label stays NULL; no context made from a missing quote.
    purposes = {
        quote: (purpose, confidence, raw)
        for quote, purpose, confidence, raw in _rows(
            target,
            "SELECT json_extract_string(current_context, '$.text'), purpose, confidence, json_extract_string(details, '$.legacy_purpose') "
            "FROM citation_contexts WHERE occurrence_id LIKE 'legacy_occ_%'",
        )
    }
    assert purposes["q1 exact"] == ("background", "legacy_unverified", "background")
    assert purposes["q2 synonym"] == ("method", "legacy_unverified", "methodology")
    assert purposes["q3 uncertain"] == ("result_comparison", "legacy_unverified", "comparison")
    assert purposes["q4 no label"] == (None, None, None)
    assert purposes["q5 from excluded"] == ("background", "legacy_unverified", "background")
    assert len(purposes) == 5
    assert _rows(target, "SELECT COUNT(*) FROM citation_contexts WHERE stance IS NOT NULL") == [(0,)]

    # Authors: legacy_author_id set by full name; the excluded canonical gets no rows; the empty publication gets its paper_authors name appended.
    assert _rows(
        target,
        "SELECT printed_name, legacy_author_id FROM publication_authors WHERE publication_id = 'legacy_pub_smith_2020_alpha' ORDER BY position",
    ) == [("Smith, John", "smith_john"), ("Doe, Jane", "doe_jane")]
    assert _rows(target, "SELECT printed_name, legacy_author_id FROM publication_authors WHERE publication_id = 'legacy_pub_jones_2019_beta'") == [
        ("Jones, Ann", "jones_ann")
    ]
    assert _rows(target, "SELECT authors FROM publications WHERE publication_id = 'legacy_pub_jones_2019_beta'") == [(json.dumps(["Jones, Ann"]),)]
    assert _rows(target, "SELECT COUNT(*) FROM publication_authors WHERE publication_id = 'legacy_pub_wrong_2018_gamma'") == [(0,)]
    assert _rows(target, "SELECT legacy_author_id FROM legacy_author_variants ORDER BY 1") == [("doe_jane",), ("jones_ann",), ("smith_john",)]

    # Section text: [key …] and ... removed from clean, raw kept, summaries untouched; placeholder and empty summary flagged.
    raw, clean, flags = _rows(target, "SELECT raw, clean, CAST(flags AS VARCHAR) FROM section_texts WHERE section_id = 'legacy_sec_a1'")[0]
    assert "[key finding on coverage]" in raw
    assert "[key" not in clean and "..." not in clean
    assert clean == "<§0:Introduction>\n\nAlpha is big Its coverage is wide."
    assert json.loads(flags) == {"placeholder": False, "empty_summary": False, "markup_key_tags": True}
    assert json.loads(_rows(target, "SELECT CAST(flags AS VARCHAR) FROM section_texts WHERE section_id = 'legacy_sec_a2'")[0][0])["placeholder"] is True
    assert json.loads(_rows(target, "SELECT CAST(flags AS VARCHAR) FROM section_texts WHERE section_id = 'legacy_sec_a3'")[0][0])["empty_summary"] is True
    # Bracket annotation: prose labels counted ([describes data], [method step 1]); math, dates, scrape, citations not.
    d1_raw, d1_flags = _rows(target, "SELECT raw, CAST(flags AS VARCHAR) FROM section_texts WHERE section_id = 'legacy_sec_d1'")[0]
    assert "[describes data]" in d1_raw
    assert json.loads(d1_flags) == {"placeholder": False, "empty_summary": False, "markup_key_tags": True, "bracket_annotation": 2}
    # Truncation marker: flagged truncated, not an annotation.
    assert json.loads(_rows(target, "SELECT CAST(flags AS VARCHAR) FROM section_texts WHERE section_id = 'legacy_sec_d2'")[0][0]) == {
        "placeholder": False, "empty_summary": False, "markup_key_tags": False, "truncated": True}
    assert _rows(target, "SELECT summary FROM section_summaries WHERE section_id = 'legacy_sec_a1'") == [("Intro summary.",)]

    # Abstract and venue from the publication's own legacy row, with provenance; the excluded canonical stays empty.
    assert _rows(
        target,
        "SELECT abstract, venue, json_extract_string(manifest, '$.legacy_fields.abstract.legacy_table') "
        "FROM publications WHERE publication_id = 'legacy_pub_smith_2020_alpha'",
    ) == [("Alpha abstract text.", "Journal of Things", "legacy_papers")]
    assert _rows(target, "SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_jones_2019_beta'") == [(None, "Beta Journal")]
    assert _rows(target, "SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_wrong_2018_gamma'") == [(None, None)]

    # Re-apply: nothing changes.
    again = backfill_legacy_carryover(target, apply=True, labels=LABELS)
    assert {key: value for key, value in _changed(again).items() if value} == {}


def test_bulk_insert_matches_executemany_row_for_row():
    # 1237 rows with a JSON column: several full chunks plus a remainder; same rows as the row-by-row writer.
    rows = [[f"id{i}", i, json.dumps([f"n{i}"]) if i % 3 else None] for i in range(1237)]
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE bulk(k VARCHAR, n INTEGER, j JSON)")
        con.execute("CREATE TABLE slow(k VARCHAR, n INTEGER, j JSON)")
        _bulk_insert(con, "bulk", ["k", "n", "j"], rows)
        _many(con, "INSERT INTO slow VALUES (?, ?, ?)", rows)
        assert con.execute("SELECT * FROM bulk ORDER BY n").fetchall() == con.execute("SELECT * FROM slow ORDER BY n").fetchall()
        assert con.execute("SELECT COUNT(*) FROM bulk").fetchone() == (1237,)
        _bulk_insert(con, "bulk", ["k", "n", "j"], [])
        assert con.execute("SELECT COUNT(*) FROM bulk").fetchone() == (1237,)
    finally:
        con.close()


def test_refuses_a_corpus_below_schema_9(tmp_path):
    path = tmp_path / "corpus.duckdb"
    con = duckdb.connect(str(path))
    try:
        _migrate(con, target=8)
    finally:
        con.close()
    assert _rows(path, "SELECT MAX(version) FROM corpus_schema") == [(8,)]
    with pytest.raises(ValueError, match="schema v8"):
        backfill_legacy_carryover(path, apply=False, labels=LABELS)
    with pytest.raises(ValueError, match="schema v8"):
        backfill_legacy_carryover(path, apply=True, labels=LABELS)


def test_carryover_11b_archive_parts_dry_apply_and_reapply(tmp_path):
    from paperclaw_mcp.corpus import read_publication_lines
    from paperclaw_mcp.migration import LEGACY_CARRYOVER_11B_PARTS
    from fixtures.legacy_carryover import REVIEWS

    source = build_legacy(tmp_path / "lit.duckdb", archive=True)
    target = tmp_path / "corpus.duckdb"
    migrate_legacy(source_db=source, target_db=target, dry_run=False)
    backfill_legacy_carryover(target, apply=True, labels=LABELS)  # 11a first
    con = duckdb.connect(str(target))
    try:
        for archive_id, b, decision, new_pub in REVIEWS:
            if new_pub:
                con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                            "VALUES (?, ?, ?, CAST('[]' AS JSON), 2021, 'legacy_owned', CAST('{}' AS JSON)) ON CONFLICT DO NOTHING",
                            [new_pub, "legacy:" + archive_id, "Split " + archive_id])
            details = json.dumps({"new_pub": new_pub}) if new_pub else json.dumps({"status": "pending_human"}) if decision == "unsure" else None
            con.execute("INSERT INTO identity_reviews(review_id, pair_id, a, b, decision, status, details) VALUES (?, ?, ?, ?, ?, 'accepted', CAST(? AS JSON))",
                        [f"r_{archive_id}_{decision}", f"arch:{archive_id}|{b}", "arch:" + archive_id, b, decision, details])
        # a legacy_stub with the title key of a text-bearing legacy pub (report only)
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('legacy_pub_stubby', 'legacy:stubby', 'Text canonical', CAST('[]' AS JSON), 2021, 'legacy_stub', CAST('{}' AS JSON))")
        con.execute("INSERT INTO publication_keys(publication_id, title_key) VALUES ('legacy_pub_stubby', 'textcanonical'), ('legacy_pub_canon_text', 'textcanonical') "
                    "ON CONFLICT (publication_id) DO UPDATE SET title_key = excluded.title_key")
    finally:
        con.close()
    parts = list(LEGACY_CARRYOVER_11B_PARTS)
    assert _rows(target, "SELECT abstract FROM publications WHERE publication_id = 'legacy_pub_wrong_2018_gamma'") == [(None,)]

    dry = backfill_legacy_carryover(target, apply=False, parts=parts, labels=LABELS)
    assert dry["archive_mapping"]["same"] == 4 and dry["archive_mapping"]["different"] == 2
    assert dry["archive_mapping"]["skipped_ids"] == {"conflicting": ["arch_conflict"], "unsure": ["arch_unsure"]}
    assert dry["stub_twins"] == [{"stub": "legacy_pub_stubby", "text_twin": "legacy_pub_canon_text", "in_identity_reviews": False}]
    p = dry["parts"]
    assert p["archive_text"]["changed"] == {"publications": 1}
    assert p["archive_text"]["info"] == {"split_off_served_by_read_path": 1, "split_off_unserved": 0}
    assert p["archive_text"]["skipped"]["alternate_kept_in_replica"] == 1
    assert p["archive_text"]["multiple_candidates"] == {"legacy_pub_canon_notext": ["arch_same_nt"]}
    assert p["archive_sections"]["changed"] == {"sections": 4, "section_summaries": 3, "section_texts": 4}
    assert p["archive_sections"]["info"] == {"sections_kept_replica_only": 2}  # D1 = (a)
    assert p["archive_analysis"]["changed"] == {"analysis_records": 5}
    assert p["archive_analysis"]["skipped"] == {"duplicates": 1}
    assert p["archive_abstract_venue"]["changed"] == {"publications": 2, "abstract": 2, "venue": 2}
    assert p["rerun_skipped"]["qualified"] == ["wrong_2018_gamma"]
    assert p["rerun_skipped"]["still_skipped"] == {"not_in_corpus": "not_in_corpus"}
    assert _rows(target, "SELECT COUNT(*) FROM sections WHERE section_id LIKE 'legacy_sec_x%' OR section_id LIKE 'legacy_sec_d%x'") == [(0,)]

    applied = backfill_legacy_carryover(target, apply=True, parts=parts, labels=LABELS)
    assert _changed(applied) == _changed(dry)
    assert applied["archive_mapping"] == dry["archive_mapping"]

    con = duckdb.connect(str(target), read_only=True)
    try:
        assert [t for _n, t in read_publication_lines(con, "legacy_pub_arch_diff")] == ["split-off text", "second"]
        assert [t for _n, t in read_publication_lines(con, "legacy_pub_canon_notext")] == ["archive text two is the longest", "line two", "line three"]
        assert [t for _n, t in read_publication_lines(con, "legacy_pub_canon_text")] == ["canonical own text", "second line"]
        assert read_publication_lines(con, "legacy_pub_arch_gamma") == []  # archive row without text
        for pub in ("legacy_pub_arch_diff", "legacy_pub_canon_notext", "legacy_pub_canon_text"):
            view = con.execute("SELECT line_no, text FROM text_lines WHERE publication_id = ? ORDER BY line_no", [pub]).fetchall()
            assert view and [tuple(r) for r in view] == [tuple(r) for r in read_publication_lines(con, pub)]
        assert con.execute("SELECT COUNT(*) FROM text_lines WHERE publication_id = 'legacy_pub_arch_gamma'").fetchone() == (0,)
    finally:
        con.close()
    q = lambda sql: _rows(target, sql)  # noqa: E731
    assert q("SELECT json_extract_string(manifest, '$.legacy_text_from') FROM publications WHERE publication_id = 'legacy_pub_canon_notext'") == [("arch_same_nt2",)]
    assert q("SELECT json_extract_string(manifest, '$.legacy_text_from') FROM publications WHERE publication_id = 'legacy_pub_canon_text'") == [(None,)]
    # Sections: split-off gets its own, ordinals kept; canonical with sections untouched (D1); empty canonical gets the archive's.
    assert q("SELECT ordinal, heading FROM sections WHERE publication_id = 'legacy_pub_arch_diff' ORDER BY ordinal") == [(0, "Diff intro"), (1, "Diff end")]
    assert q("SELECT COUNT(*) FROM sections WHERE publication_id = 'legacy_pub_canon_text'") == [(1,)]
    assert q("SELECT COUNT(*) FROM sections WHERE publication_id = 'legacy_pub_canon_notext'") == [(2,)]
    assert q("SELECT COUNT(*) FROM sections WHERE section_id = 'legacy_sec_u1' OR section_id = 'legacy_sec_x1'") == [(0,)]
    assert q("SELECT clean FROM section_texts WHERE section_id = 'legacy_sec_d1x'") == [("Diff intro text.",)]
    assert q("SELECT json_extract_string(provenance, '$.import_id') FROM sections WHERE section_id = 'legacy_sec_d1x'") == [("legacy_carryover_11b",)]
    # Analysis: split-off and same canonical; the unsure id and the duplicate are absent.
    assert q("SELECT kind, COUNT(*) FROM analysis_records WHERE publication_id = 'legacy_pub_arch_diff' GROUP BY kind ORDER BY kind") == [("claims", 2), ("topics", 1)]
    assert q("SELECT COUNT(*) FROM analysis_records WHERE publication_id = 'legacy_pub_smith_2020_alpha' AND kind = 'claims'") == [(2,)]
    assert q("SELECT COUNT(*) FROM analysis_records WHERE record_id LIKE 'legacy_analysis_11b_%' AND payload LIKE '%unsure%'") == [(0,)]
    # Abstract / venue: filled only where empty, the longest archive value, never overwritten.
    assert q("SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_canon_notext'") == [("A longer archive abstract for the same paper.", "Arch Journal")]
    assert q("SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_canon_text'") == [("Abstract for the text canonical.", "Text Journal")]
    assert q("SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_smith_2020_alpha'") == [("Alpha abstract text.", "Journal of Things")]
    # Skipped canonical re-run once its pairs are decided.
    assert q("SELECT abstract, venue FROM publications WHERE publication_id = 'legacy_pub_wrong_2018_gamma'") == [("Gamma abstract.", "Gamma Journal")]
    assert q("SELECT COUNT(*) FROM publication_authors WHERE publication_id = 'legacy_pub_wrong_2018_gamma'") == [(1,)]
    # Replicas untouched.
    assert q("SELECT COUNT(*) FROM legacy_papers_archive") == [(len(__import__('fixtures.legacy_carryover', fromlist=['ARCHIVE']).ARCHIVE),)]

    again = backfill_legacy_carryover(target, apply=True, parts=parts, labels=LABELS)
    assert {key: value for key, value in _changed(again).items() if value} == {}
    assert again["parts"]["archive_text"]["skipped"]["already_set"] == 1

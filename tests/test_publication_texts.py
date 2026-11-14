"""publication_texts: finalize writes the pipeline text (v9 only), the backfill is idempotent,
and QueryService.text reads ranges/sections; unit lists print as ranges."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.engine import execute
from paperclaw_mcp.query import QueryService, rangify, unit_ranges

from test_finalize_links import _finalize, _paper

ROOT = Path(__file__).resolve().parents[1]
TEXT = "[L1] Title line\n[L2] A. Ref. A ref title. 2020.\n[L3] Body one\n[L4] Body two\n"


def _rows(db: Path, sql: str) -> list:
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _pipeline_paper(tmp_path: Path, revision_id: str) -> None:
    _paper(tmp_path, revision_id)
    (tmp_path / "artifacts" / revision_id / "normalized.txt").write_text(TEXT, encoding="utf-8")


def test_finalize_writes_text_once_and_text_reads_ranges_and_sections(tmp_path: Path) -> None:
    _pipeline_paper(tmp_path, "rev_a")
    _finalize(tmp_path, "rev_a")
    _finalize(tmp_path, "rev_a")  # re-finalize: no duplicate
    db = tmp_path / "corpus.duckdb"
    assert _rows(db, "SELECT publication_id, revision_id, source, n_lines FROM publication_texts") == [
        ("pub_rev_a", "rev_a", "pipeline", 4)]
    # reference source_units ["L2"] anchors line_no 2 (one row per line, [L#] prefix removed)
    assert _rows(db, "SELECT line_no, text FROM publication_lines WHERE line_no = 2") == [(2, "A. Ref. A ref title. 2020.")]
    assert _rows(db, "SELECT COUNT(*) FROM publication_lines") == [(4,)]

    q = QueryService(db)
    assert q.text("pub_rev_a", lines="L2-L3")["lines"] == ["L2 A. Ref. A ref title. 2020.", "L3 Body one"]
    assert q.text("pub_rev_a", lines="4")["lines"] == ["L4 Body two"]
    section = _rows(db, "SELECT section_id, source_units FROM sections")[0]
    assert q.text("pub_rev_a", section_id=section[0])["lines"][0].startswith("L1 ")
    assert "error" in q.text("pub_missing")
    assert q.sql("SELECT source_units FROM bibliography_references")["rows"] == [["L2"]]

    assert unit_ranges(["L29", "L30", "L46", "L103", "L104", "fig1"]) == "L29-L30, L46, L103-L104, fig1"
    assert rangify({"evidence": [{"source_units": ["L1", "L2"]}]}) == {"evidence": [{"source_units": "L1-L2"}]}


def test_v8_finalize_writes_no_text(tmp_path: Path) -> None:
    db = tmp_path / "corpus.duckdb"
    con = duckdb.connect(str(db))
    corpus_module._migrate(con, target=8)
    con.close()
    _pipeline_paper(tmp_path, "rev_b")
    assert _finalize(tmp_path, "rev_b")["state"] == "finalized"
    assert corpus_module.schema_version(duckdb.connect(str(db), read_only=True)) == 8
    assert "error" in QueryService(db).text("pub_rev_b")


def test_backfill_is_idempotent(tmp_path: Path) -> None:
    db = tmp_path / "corpus.duckdb"
    _pipeline_paper(tmp_path, "rev_c")
    _finalize(tmp_path, "rev_c")
    con = duckdb.connect(str(db))
    try:
        con.execute("DELETE FROM publication_lines")  # as if finalized before v9
        con.execute("DELETE FROM publication_texts")
        con.execute("CREATE TABLE legacy_papers (paper_id VARCHAR, raw_text VARCHAR)")
        con.execute("INSERT INTO legacy_papers(paper_id, raw_text) VALUES ('p1', 'old text\nline 2'), ('p2', ''), ('p3', 'orphan')")
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('legacy_pub_p1', 'legacy:p1', 'Old', '[]', 2000, 'legacy_owned', '{}')")
    finally:
        con.close()
    cmd = [sys.executable, str(ROOT / "scripts" / "backfill_publication_texts.py"), "--corpus", str(db),
           "--artifacts", str(tmp_path / "artifacts")]
    dry = subprocess.run(cmd + ["--dry-run"], capture_output=True, text=True, check=True).stdout
    assert "'pipeline': 1" in dry and _rows(db, "SELECT COUNT(*) FROM publication_texts") == [(0,)]
    first = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    assert "'pipeline': 1" in first
    second = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    assert "written: {}" in second and "already stored" in second
    assert _rows(db, "SELECT publication_id, revision_id, source, n_lines FROM publication_texts") == [("pub_rev_c", "rev_c", "pipeline", 4)]
    assert _rows(db, "SELECT COUNT(*) FROM publication_lines") == [(4,)]
    # legacy text is served from the replica, never copied
    legacy = QueryService(db).text("legacy_pub_p1")
    assert legacy["lines"] == ["L1 old text", "L2 line 2"] and legacy["source"] == "legacy_papers"


def _hierarchy(tmp_path: Path, revision_id: str) -> None:
    """Structure with a front_matter section, a level-1 heading and its level-2 subsection."""
    path = tmp_path / "artifacts" / revision_id / "structure.records.json"
    structure = json.loads(path.read_text(encoding="utf-8"))
    structure["sections"] = [
        {"section_id": f"sec_{revision_id}_0", "heading": "", "role": "front_matter", "level": 1, "parent": None, "source_units": ["L1"]},
        {"section_id": f"sec_{revision_id}_1", "heading": "Introduction", "role": "introduction", "level": 1, "parent": None, "source_units": ["L2"]},
        {"section_id": f"sec_{revision_id}_2", "heading": "Methods", "role": "methods", "level": 2,
         "parent": f"sec_{revision_id}_1", "source_units": ["L3", "L4"]},
    ]
    path.write_text(json.dumps(structure), encoding="utf-8")


def test_finalize_writes_section_hierarchy_and_front_matter_ordinal_zero(tmp_path: Path) -> None:
    _pipeline_paper(tmp_path, "rev_h")
    _hierarchy(tmp_path, "rev_h")
    _finalize(tmp_path, "rev_h")
    db = tmp_path / "corpus.duckdb"
    assert _rows(db, "SELECT section_id, ordinal, heading, level, parent_section_id FROM sections ORDER BY ordinal") == [
        ("sec_rev_h_0", 0, "", 1, None),
        ("sec_rev_h_1", 1, "Introduction", 1, None),
        ("sec_rev_h_2", 2, "Methods", 2, "sec_rev_h_1"),
    ]
    # the shaper indents a nested heading by (level - 1) * 2 spaces; level 1 is unchanged
    out = execute("summaries pub_rev_h", None, QueryService(db))[0].splitlines()
    heading_at = out[0].split("\t").index("heading")
    assert [ln.split("\t")[heading_at] for ln in out[1:4]] == ["", "Introduction", "  Methods"]


def test_absent_hierarchy_keys_write_nulls_and_v8_keeps_old_columns(tmp_path: Path) -> None:
    _pipeline_paper(tmp_path, "rev_n")
    _finalize(tmp_path, "rev_n")
    db = tmp_path / "corpus.duckdb"
    assert _rows(db, "SELECT level, parent_section_id FROM sections") == [(None, None)]

    v8 = tmp_path / "v8" / "corpus.duckdb"
    v8.parent.mkdir()
    con = duckdb.connect(str(v8))
    corpus_module._migrate(con, target=8)
    con.close()
    _pipeline_paper(tmp_path / "v8", "rev_o")
    _hierarchy(tmp_path / "v8", "rev_o")
    assert _finalize(tmp_path / "v8", "rev_o")["state"] == "finalized"
    assert "level" not in {r[0] for r in _rows(v8, "SELECT column_name FROM information_schema.columns WHERE table_name = 'sections'")}
    assert _rows(v8, "SELECT section_id, ordinal FROM sections ORDER BY ordinal") == [
        ("sec_rev_o_0", 0), ("sec_rev_o_1", 1), ("sec_rev_o_2", 2)]


def test_text_lines_view_equals_read_publication_lines(tmp_path: Path) -> None:
    _pipeline_paper(tmp_path, "rev_t")
    _finalize(tmp_path, "rev_t")
    db = tmp_path / "corpus.duckdb"
    # legacy_papers appears AFTER the first migrate: the next connect must add the legacy branch
    raw = "Alpha\x0cBeta line\nGamma\x1cdelta\x85x\nlast line\n"
    con = duckdb.connect(str(db))
    try:
        con.execute("CREATE TABLE legacy_papers (paper_id VARCHAR, raw_text VARCHAR)")
        con.execute("INSERT INTO legacy_papers VALUES ('x', ?), ('blank', ' \x0c \n')", [raw])
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('legacy_pub_x', 'legacy:x', 'Old', '[]', 2000, 'legacy_owned', '{}')")
    finally:
        con.close()
    with CorpusStore(db)._connection() as con:
        assert corpus_module.schema_version(con) == 10
        for pub in ("pub_rev_t", "legacy_pub_x", "legacy_pub_blank"):
            expected = corpus_module.read_publication_lines(con, pub)
            served = con.execute("SELECT line_no, text FROM text_lines WHERE publication_id = ? ORDER BY line_no", [pub]).fetchall()
            assert served == expected, pub
        assert con.execute("SELECT publication_id, revision_id FROM text_lines WHERE publication_id = 'legacy_pub_x' LIMIT 1").fetchall() == [("legacy_pub_x", "legacy:x")]
    assert [r[1] for r in _rows(db, "SELECT line_no, text FROM text_lines WHERE publication_id = 'legacy_pub_x' ORDER BY line_no")] == [
        "Alpha\x0cBeta line", "Gamma\x1cdelta\x85x", "last line"]
    # the read-only SQL tool path selects from the view
    result = QueryService(db).sql("SELECT publication_id, COUNT(*) AS n FROM text_lines GROUP BY 1 ORDER BY 1")
    assert result["rows"] == [["legacy_pub_x", 3], ["pub_rev_t", 4]]

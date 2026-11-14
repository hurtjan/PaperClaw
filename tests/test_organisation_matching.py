"""Organisation first authors match by full name or acronym; persons unchanged.

Covers candidate generation (``TargetIndex`` and ``generate_candidates``), the
corpus blocking query (``fetch_corpus_targets``, v4 and a v3 corpus without the
``first_author_alt`` column) and the author-layer backfill (dry run, apply,
never a NULL over a stored key).
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb

from paperclaw_mcp import matching
from paperclaw_mcp.corpus import CorpusStore, SCHEMA_VERSION, schema_version, write_publication_keys
from paperclaw_mcp.migration import backfill_author_layer

LONG_BGR = "Federal Institute for Geosciences and Natural Resources (BGR)"
TITLE = "Lithium Brine Potential in Northern German Basins"


def _reference(authors: list[str], title: str = TITLE, year: int = 2012) -> dict[str, Any]:
    return {
        "reference_id": "ref_1",
        "handle": "bib_1",
        "printed_text": "x",
        "title": title,
        "authors": authors,
        "year": year,
        "doi": None,
    }


def _target(target_id: str, authors: list[str], title: str = TITLE, year: int = 2012) -> dict[str, Any]:
    return {"target_id": target_id, "title": title, "authors": authors, "year": year}


def _candidates(reference: dict[str, Any], *targets: dict[str, Any]) -> dict[str, list[str]]:
    index = matching.TargetIndex(targets)
    return {c["target_id"]: c["signals"] for c in matching.generate_candidates(reference, index)}


def test_acronym_reference_reaches_long_form_publication_by_author_year() -> None:
    target = _target("pub_long", [LONG_BGR, "Hurt, J."])
    index = matching.TargetIndex([target])
    assert ("bgr", 2012) in index.by_author_year
    assert ("federalinstituteforgeosciencesandnaturalresources", 2012) in index.by_author_year
    found = _candidates(_reference(["BGR", "Hurt, J."]), target)
    assert "pub_long" in found and "first_author" in found["pub_long"]


def test_long_form_reference_reaches_acronym_publication() -> None:
    target = _target("pub_short", ["BGR", "Hurt, J."])
    found = _candidates(_reference([LONG_BGR, "Hurt, J."]), target)
    assert "first_author" in found["pub_short"]


def test_full_name_matches_full_name() -> None:
    found = _candidates(_reference([LONG_BGR]), _target("pub_long", [LONG_BGR]))
    assert "first_author" in found["pub_long"]


def test_different_organisations_do_not_share_a_first_author() -> None:
    found = _candidates(_reference(["BGR"]), _target("pub_hydro", ["Federal Institute for Hydrology (BFG)"]))
    assert "first_author" not in found.get("pub_hydro", [])


def test_persons_match_only_on_equal_lastnames() -> None:
    same = _candidates(_reference(["Hurt, J."]), _target("pub_same", ["Hurt, K."]))
    other = _candidates(_reference(["Hurt, J."]), _target("pub_other", ["Voss, J."]))
    assert "first_author" in same["pub_same"]
    assert "first_author" not in other.get("pub_other", [])


def _write_corpus_pub(con: Any, pid: str, title: str, authors: list[str], year: int) -> None:
    con.execute(
        "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, 'legacy_stub', '{}', current_timestamp, current_timestamp)",
        [pid, "rev_" + pid, title, json.dumps(authors), year],
    )
    write_publication_keys(con, pid, title, authors, year)


def test_blocking_query_finds_acronym_and_long_form_on_a_v4_corpus(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    store = CorpusStore(path)
    with store._connection() as con:
        _write_corpus_pub(con, "pub_long", TITLE, [LONG_BGR, "Hurt, J."], 2012)
        _write_corpus_pub(con, "pub_short", "Another Study", ["BGR"], 2012)
        _write_corpus_pub(con, "pub_other", "Third Study", ["Federal Institute for Hydrology (BFG)"], 2012)
        assert con.execute(
            "SELECT first_author, first_author_alt FROM publication_keys WHERE publication_id = 'pub_long'"
        ).fetchone() == ("federalinstituteforgeosciencesandnaturalresources", "bgr")
    with store._read_connection() as con:
        assert schema_version(con) == SCHEMA_VERSION
    probe = [{"reference_id": "r", "title": "Unrelated words", "authors": ["BGR"], "year": 2012}]
    with store._read_connection() as con:
        ids = sorted(t["target_id"] for t in matching.fetch_corpus_targets(con, probe))
    assert ids == ["pub_long", "pub_short"]
    probe_long = [{"reference_id": "r", "title": "Unrelated words", "authors": [LONG_BGR], "year": 2012}]
    with store._read_connection() as con:
        ids = sorted(t["target_id"] for t in matching.fetch_corpus_targets(con, probe_long))
    assert ids == ["pub_long", "pub_short"]


def test_blocking_query_on_a_v3_corpus_without_the_alt_column(tmp_path: Path) -> None:
    path = tmp_path / "v3.duckdb"
    con = duckdb.connect(str(path))
    try:
        con.execute("CREATE TABLE publications (publication_id VARCHAR, title VARCHAR, authors JSON, year INTEGER)")
        con.execute("CREATE TABLE publication_identifiers (publication_id VARCHAR, scheme VARCHAR, value VARCHAR)")
        con.execute(
            "CREATE TABLE publication_keys (publication_id VARCHAR PRIMARY KEY, title_key VARCHAR, "
            "title_prefix VARCHAR, first_author VARCHAR, year INTEGER)"
        )
        con.execute("INSERT INTO publications VALUES ('pub_s', 'Old', '[\"Smith, A.\"]', 2020)")
        con.execute("INSERT INTO publication_keys VALUES ('pub_s', 'old', 'old', 'smith', 2020)")
    finally:
        con.close()
    probe = [{"reference_id": "r", "title": "Unrelated words", "authors": ["Smith, A.", "BGR"], "year": 2020}]
    with CorpusStore(path)._read_connection() as con:
        assert [t["target_id"] for t in matching.fetch_corpus_targets(con, probe)] == ["pub_s"]


def _stale_v4_corpus(path: Path) -> None:
    """Keys as the pre-acronym code computed them, plus a name that yields no key."""
    store = CorpusStore(path)
    with store._connection() as con:
        for pid, title, authors, year, stored in (
            ("pub_bgr", "Brine Potential", [LONG_BGR, "Hurt, J."], 2012,
             "federalinstituteforgeosciencesandnaturalresourcesbgr"),
            ("pub_reg", "Regulation Text", ["Regulation (EC) No 1893/2006"], 2006, "18932006"),
            ("pub_plain", "Plain Text", ["Ruhnau, O."], 2019, "ruhnau"),
        ):
            con.execute(
                "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, ?, CAST(? AS JSON), ?, 'legacy_stub', '{}', current_timestamp, current_timestamp)",
                [pid, "rev_" + pid, title, json.dumps(authors), year],
            )
            con.execute(
                "INSERT INTO publication_keys (publication_id, title_key, title_prefix, first_author, year) VALUES (?, 'k', 'k', ?, ?)",
                [pid, stored, year],
            )


def test_backfill_fills_alt_fixes_long_form_and_never_writes_null(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _stale_v4_corpus(path)
    before = path.read_bytes()
    dry = backfill_author_layer(path, apply=False)
    assert path.read_bytes() == before
    assert dry["first_author_keys"]["to_fix"] == 1
    assert dry["first_author_keys"]["examples"] == [
        {"publication_id": "pub_bgr", "new": "federalinstituteforgeosciencesandnaturalresources",
         "old": "federalinstituteforgeosciencesandnaturalresourcesbgr"},
    ]
    assert dry["first_author_alt"] == {"to_fill": 1, "examples": [
        {"publication_id": "pub_bgr", "new": "bgr", "old": None},
    ]}
    assert dry["kept_stored_keys"] == 1

    applied = backfill_author_layer(path, apply=True)
    assert applied["first_author_keys"]["fixed"] == 1 and applied["first_author_alt"]["filled"] == 1
    with CorpusStore(path)._read_connection() as con:
        rows = dict(
            (r[0], (r[1], r[2]))
            for r in con.execute("SELECT publication_id, first_author, first_author_alt FROM publication_keys").fetchall()
        )
    assert rows == {
        "pub_bgr": ("federalinstituteforgeosciencesandnaturalresources", "bgr"),
        "pub_reg": ("18932006", None),
        "pub_plain": ("ruhnau", None),
    }
    again = backfill_author_layer(path, apply=False)
    assert again["first_author_keys"]["to_fix"] == 0 and again["first_author_alt"]["to_fill"] == 0
    assert again["kept_stored_keys"] == 1


def test_backfill_dry_run_on_a_v3_corpus_counts_alt_keys_without_the_column(tmp_path: Path) -> None:
    path = tmp_path / "v3.duckdb"
    con = duckdb.connect(str(path))
    try:
        con.execute("CREATE TABLE corpus_schema (version INTEGER PRIMARY KEY, applied_at TIMESTAMP)")
        con.execute("INSERT INTO corpus_schema VALUES (3, current_timestamp)")
        con.execute("CREATE TABLE publications (publication_id VARCHAR PRIMARY KEY, title VARCHAR, authors JSON, year INTEGER)")
        con.execute(
            "CREATE TABLE publication_keys (publication_id VARCHAR PRIMARY KEY, title_key VARCHAR, "
            "title_prefix VARCHAR, first_author VARCHAR, year INTEGER)"
        )
        con.execute("INSERT INTO publications VALUES ('pub_bgr', 'T', ?, 2012)", [json.dumps([LONG_BGR])])
        con.execute("INSERT INTO publication_keys VALUES ('pub_bgr', 'k', 'k', 'federalinstituteforgeosciencesandnaturalresourcesbgr', 2012)")
    finally:
        con.close()
    before = path.read_bytes()
    report = backfill_author_layer(path, apply=False)
    assert path.read_bytes() == before
    assert report["schema_version"] == 3
    assert report["first_author_keys"]["to_fix"] == 1
    assert report["first_author_alt"]["to_fill"] == 1

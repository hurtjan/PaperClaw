"""identity_review write side (step 9a): apply -> re-apply (no-op) -> undo -> re-apply, on the synthetic legacy corpus."""
from __future__ import annotations

import json
from pathlib import Path
import shutil

import duckdb
import pytest

from fixtures.legacy_identity import build_corpus
from paperclaw_mcp import identity_review as ir
from paperclaw_mcp.corpus import CorpusStore, check_link_invariants

KURZ = "arch:kurz_2008_urban|live:benjamini_1995_controlling"
HANEL = "arch:hanel_2005_phase|live:feynman_1964_magnetic"
SATO = "arch:sato_2012_equity|live:tanaka_2012_bonds"
RUBIN = "arch:rubin_2008_objective_2|live:rubin_2008_objective"
DIEM = "pub:legacy_pub_diem_2020_quantifying|pub:legacy_pub_diem_2020_quantifying_stub"
RB = "pub:legacy_pub_rb_2018_protein|pub:legacy_pub_rb_2019_protein"
BIELY = "arch:biely_2007_prisoner|live:96"
KURZ_PUB, HANEL_PUB = "legacy_pub_kurz_2008_urban", "legacy_pub_hanel_2005_phase"


@pytest.fixture(scope="module")
def template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_corpus(tmp_path_factory.mktemp("identity_apply"))


@pytest.fixture()
def p0c(tmp_path: Path) -> Path:
    (tmp_path / "p0c" / "scratch").mkdir(parents=True)
    # P0c: the archive side first wrote the DOI that hanel and feynman share; sato/tanaka are not listed.
    (tmp_path / "p0c" / "scratch" / "doi_ownership.json").write_text(json.dumps([
        {"archive_id": "hanel_2005_phase", "canonical_id": "feynman_1964_magnetic", "owner": "archive_first"}]))
    return tmp_path / "p0c"


def snapshot(path: Path) -> dict[str, set]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {
            "relations": set(con.execute("SELECT publication_id, related_publication_id, kind FROM publication_relations WHERE status = 'accepted'").fetchall()),
            "links": set(con.execute("SELECT reference_id, publication_id, method, origin FROM reference_links WHERE status = 'accepted'").fetchall()),
            "identifiers": set(con.execute("SELECT publication_id, scheme, value FROM publication_identifiers").fetchall()),
            "pubs": set(con.execute("SELECT publication_id FROM publications WHERE state <> 'retired'").fetchall()),
            "reviews": set(con.execute("SELECT pair_id, decision FROM identity_reviews WHERE status = 'accepted'").fetchall()),
        }
    finally:
        con.close()


def decisions_for(path: Path, p0c: Path) -> list[dict]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        cands = {c["pair_id"]: c for c in ir.collect_candidates(con, legacy_options={"p0c": p0c})}
    finally:
        con.close()

    def manual(pair_id: str, decision: str, confidence: str | None = None, reason: str | None = None) -> dict:
        c = cands[pair_id]
        return {"pair_id": pair_id, "a": c["a"]["key"], "b": c["b"]["key"], "route": c["route"], "band": c["band"], "decision": decision,
                "confidence": confidence, "reason": reason, "origin": "manual", "features": c["features"]}

    assert cands[RUBIN]["auto_decision"]["decision"] == "same" and cands[DIEM]["auto_decision"]["origin"] == "auto"
    assert cands[HANEL]["features"]["extra"]["doi_owner"] == "a" and "C_DOI_SUSPECT" in cands[HANEL]["flags"]
    assert not cands[SATO]["features"].get("extra", {}).get("doi_listed")
    return [
        manual(KURZ, "different", reason="title"), manual(HANEL, "different", reason="doi"), manual(SATO, "different", reason="title"),
        cands[RUBIN]["auto_decision"], cands[DIEM]["auto_decision"], manual(RB, "different", reason="year"),
        manual(BIELY, "unsure"),
    ]


def test_apply_reapply_undo_reapply(template: Path, tmp_path: Path, p0c: Path) -> None:
    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    store = CorpusStore(path)
    decisions = decisions_for(path, p0c)
    # a downstream link that rests on the shared DOI (auto, matched by doi): re-matched to the new owner on the move
    con = duckdb.connect(str(path))
    con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES ('ref_doi', 'legacy_pub_citer_x', 'r1', 'Phase transitions', CAST('{}' AS JSON), NULL, 'parsed', CAST('{}' AS JSON))")
    con.execute("INSERT INTO reference_keys(reference_id, publication_id, doi) VALUES ('ref_doi', 'legacy_pub_citer_x', '10.1000/shared')")
    con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status, batch_id, accepted_reference_id) "
                "VALUES ('lnk_doi', 'ref_doi', 'legacy_pub_feynman_1964_magnetic', 'doi', 'auto', 'exact', 'accepted', 'batch_legacy_import', 'ref_doi')")
    con.close()
    before = snapshot(path)

    # dry run: exact counts, nothing written
    dry = store.apply_identity_batch(decisions, batch_id="idb1", dry_run=True)
    assert dry["dry_run"] and dry["reviews"] == 7 and snapshot(path) == before

    first = store.apply_identity_batch(decisions, batch_id="idb1")
    assert {k: first[k] for k in ("reviews", "new_pubs", "skipped_noop")} == {"reviews": 7, "new_pubs": 3, "skipped_noop": 0}
    assert first["links_repointed"] == 3 and first["links_flagged"] >= 2 and first["pending_human"] == 1
    after = snapshot(path)
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert check_link_invariants(con) == {}
        # wrong alias: own publication with its data, legacy_id moved with history, citers re-pointed
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [KURZ_PUB]).fetchone() == ("legacy_owned",)
        assert con.execute("SELECT state FROM publications WHERE publication_id = 'legacy_pub_sato_2012_equity'").fetchone() == ("legacy_stub",)
        assert ("legacy_pub_" + "kurz_2008_urban", "legacy_id", "kurz_2008_urban") in after["identifiers"]
        assert ("legacy_pub_benjamini_1995_controlling", "legacy_id", "kurz_2008_urban") not in after["identifiers"]
        assert {r[0] for r in con.execute("SELECT action FROM identifier_history WHERE batch_id = 'idb1' AND value = 'kurz_2008_urban'").fetchall()} == {"remove", "add"}
        moved = {r[0] for r in con.execute("SELECT reference_id FROM reference_links WHERE status = 'accepted' AND publication_id = ?", [KURZ_PUB]).fetchall()}
        assert moved == {f"legacy_ref_citer_k{n}_benjamini_1995_controlling" for n in range(3)}
        assert ("legacy_ref_citer_x_benjamini_1995_controlling", "legacy_pub_benjamini_1995_controlling", "legacy_import", "legacy_import") in after["links"]
        assert con.execute("SELECT COUNT(*) FROM reference_links WHERE batch_id = 'idb1' AND origin = 'manual' AND method = 'legacy_import' AND supersedes IS NOT NULL").fetchone() == (3,)
        details = json.loads(con.execute("SELECT CAST(details AS VARCHAR) FROM identity_reviews WHERE pair_id = ? AND status = 'accepted'", [KURZ]).fetchone()[0])
        assert [f["reference_id"] for f in details["links_flagged"]] == ["legacy_ref_citer_y_benjamini_1995_controlling"]
        assert details["links_flagged"][0]["flag"] == "identity_ambiguous" and details["child_rows"]["legacy_rows_of_archive_id"]["sections"] == 2
        # DOI: the owner side moves it, the ambiguous one stays (flagged for the human queue)
        assert ("legacy_pub_feynman_1964_magnetic", "doi", "10.1000/shared") not in after["identifiers"]
        assert (HANEL_PUB, "doi", "10.1000/shared") in after["identifiers"]
        assert ("ref_doi", HANEL_PUB, "doi", "auto") in after["links"]
        assert ("legacy_pub_tanaka_2012_bonds", "doi", "10.1000/ambiguous") in after["identifiers"]
        sato = json.loads(con.execute("SELECT CAST(details AS VARCHAR) FROM identity_reviews WHERE pair_id = ? AND status = 'accepted'", [SATO]).fetchone()[0])
        assert sato["human_flags"][0]["flag"] == "identifier_ambiguous"
        # relations: B same / different, A different -> legacy_alias_reviewed; A same (identical publications) -> review row only
        kinds = {(a, b): k for a, b, k in after["relations"]}
        assert kinds[("legacy_pub_diem_2020_quantifying", "legacy_pub_diem_2020_quantifying_stub")] == "same_work"
        assert kinds[("legacy_pub_rb_2018_protein", "legacy_pub_rb_2019_protein")] == "not_same_work"
        assert kinds[(KURZ_PUB, "legacy_pub_benjamini_1995_controlling")] == "legacy_alias_reviewed"
        assert len(after["relations"]) == 5 == first["relations"]
        assert con.execute("SELECT CAST(details AS VARCHAR) FROM identity_reviews WHERE pair_id = ?", [BIELY]).fetchone()[0].count("pending_human") == 1
    finally:
        con.close()

    # re-apply (same and another batch id): no new rows
    for batch in ("idb1", "idb2"):
        again = store.apply_identity_batch(decisions, batch_id=batch)
        assert again["reviews"] == again["relations"] == again["new_pubs"] == 0 and again["skipped_noop"] == 7
        assert snapshot(path) == after

    # undo: accepted views equal the pre-apply ones; new publications are retired, nothing deleted
    undone = store.undo_identity_batch("idb1")
    assert undone["reviews"] == 7 and undone["new_pubs"] == 3 and undone["links_repointed"] == 4 and undone["relations"] == 5
    restored = snapshot(path)
    assert {k: restored[k] for k in ("relations", "links", "identifiers", "pubs")} == {k: before[k] for k in ("relations", "links", "identifiers", "pubs")}
    assert restored["reviews"] == set()
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert check_link_invariants(con) == {}
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [KURZ_PUB]).fetchone() == ("retired",)
    finally:
        con.close()
    assert store.undo_identity_batch("idb1")["skipped_noop"] == 1

    # re-apply after undo restores the same accepted view
    third = store.apply_identity_batch(decisions, batch_id="idb1")
    assert third["reviews"] == 7 and third["new_pubs"] == 3 and third["links_repointed"] == 3
    assert snapshot(path) == after
    # and it can be undone again
    assert store.undo_identity_batch("idb1")["reviews"] == 7
    assert snapshot(path)["identifiers"] == before["identifiers"]


def test_changed_decision_supersedes_and_split_needs_undo(template: Path, tmp_path: Path, p0c: Path) -> None:
    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    store = CorpusStore(path)
    decisions = {d["pair_id"]: d for d in decisions_for(path, p0c)}
    store.apply_identity_batch([decisions[BIELY], decisions[RB]], batch_id="idb1")
    # a human settles the pending unsure and flips the route-B relation; the review rows are superseded, not edited
    settled = [{**decisions[BIELY], "decision": "same", "confidence": "probable", "reason": None}, {**decisions[RB], "decision": "same", "confidence": "probable", "reason": None}]
    result = store.apply_identity_batch(settled, batch_id="idb2")
    assert result["reviews"] == 2 and result["relations"] == 1
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM identity_reviews WHERE pair_id = ?", [RB]).fetchone() == (2,)
        assert con.execute("SELECT kind FROM publication_relations WHERE status = 'accepted' AND publication_id = 'legacy_pub_rb_2018_protein'").fetchall() == [("same_work",)]
        assert con.execute("SELECT COUNT(*) FROM publication_relations WHERE status = 'superseded'").fetchone() == (1,)
    finally:
        con.close()
    # a materialized split is not silently reversed by a later same: undo it first
    store.apply_identity_batch([decisions[KURZ]], batch_id="idb3")
    flip = store.apply_identity_batch([{**decisions[KURZ], "decision": "same", "confidence": "probable", "reason": None}], batch_id="idb4")
    assert flip["skipped_conflict"] == 1 and flip["reviews"] == 0


def test_collect_candidates_skips_decided(template: Path, tmp_path: Path, p0c: Path) -> None:
    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    decisions = decisions_for(path, p0c)
    CorpusStore(path).apply_identity_batch(decisions, batch_id="idb1")
    con = duckdb.connect(str(path), read_only=True)
    try:
        left = {c["pair_id"] for c in ir.collect_candidates(con, legacy_options={"p0c": p0c})}
        everything = {c["pair_id"] for c in ir.collect_candidates(con, include_decided=True, legacy_options={"p0c": p0c})}
    finally:
        con.close()
    assert KURZ not in left and RUBIN not in left and BIELY in left  # unsure stays a candidate
    assert KURZ in everything


def test_candidates_are_json_and_feed_the_payload(template: Path, p0c: Path) -> None:
    con = duckdb.connect(str(template), read_only=True)
    try:
        cands = ir.collect_candidates(con, legacy_options={"p0c": p0c})
    finally:
        con.close()
    stored = json.loads(json.dumps(cands, default=str))
    review = [c for c in stored if c["queue"] == "llm"]
    text, handles = ir.build_payload(review, with_text=False)
    assert len(handles) == len(review)
    assert all(isinstance(c["a"], dict) and c["a"]["key"] == c["pair_id"].split("|")[0] for c in stored)
    assert "doiown:A" in text  # P0c token for the hanel pair


def _accepted(path: Path, ref: str) -> tuple:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute("SELECT publication_id, method, origin FROM reference_links WHERE reference_id = ? AND status = 'accepted'", [ref]).fetchone()
    finally:
        con.close()


def test_doi_not_moved_when_third_publication_holds_it(template: Path, tmp_path: Path, p0c: Path) -> None:
    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    decisions = {d["pair_id"]: d for d in decisions_for(path, p0c)}
    con = duckdb.connect(str(path))
    con.execute("UPDATE publication_identifiers SET publication_id = 'legacy_pub_tanaka_2012_bonds' WHERE scheme = 'doi' AND value = '10.1000/shared'")
    con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES ('ref_c', 'legacy_pub_citer_x', 'r1', 'Bonds', CAST('{}' AS JSON), NULL, 'parsed', CAST('{}' AS JSON))")
    con.execute("INSERT INTO reference_keys(reference_id, publication_id, doi) VALUES ('ref_c', 'legacy_pub_citer_x', '10.1000/shared')")
    con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status, batch_id, accepted_reference_id) "
                "VALUES ('lnk_c', 'ref_c', 'legacy_pub_tanaka_2012_bonds', 'doi', 'auto', 'exact', 'accepted', 'batch_legacy_import', 'ref_c')")
    con.close()
    CorpusStore(path).apply_identity_batch([decisions[HANEL]], batch_id="idb1")
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute("SELECT publication_id FROM publication_identifiers WHERE scheme = 'doi' AND value = '10.1000/shared'").fetchall() == [("legacy_pub_tanaka_2012_bonds",)]
        d = json.loads(con.execute("SELECT CAST(details AS VARCHAR) FROM identity_reviews WHERE pair_id = ?", [HANEL]).fetchone()[0])
        assert [f["flag"] for f in d["human_flags"]] == ["identifier_ambiguous"] and d["human_flags"][0]["held_by"] == "legacy_pub_tanaka_2012_bonds"
        assert not any(i["action"] == "move" for i in d["identifiers"] if i["scheme"] == "doi")
    finally:
        con.close()
    assert _accepted(path, "ref_c") == ("legacy_pub_tanaka_2012_bonds", "doi", "auto")


def test_undo_follows_supersedes_chain_inside_batch(template: Path, tmp_path: Path) -> None:
    from paperclaw_mcp.corpus import add_reference_link

    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    ref = "legacy_ref_citer_k0_benjamini_1995_controlling"
    before = _accepted(path, ref)
    con = duckdb.connect(str(path))
    con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES ('idbx', 'identity_review', NULL)")
    for pub in ("legacy_pub_tanaka_2012_bonds", "legacy_pub_diem_2020_quantifying"):
        add_reference_link(con, reference_id=ref, publication_id=pub, method="legacy_import", origin="manual", batch_id="idbx", supersede=True)
    con.close()
    assert _accepted(path, ref)[0] == "legacy_pub_diem_2020_quantifying"
    CorpusStore(path).undo_identity_batch("idbx")
    assert _accepted(path, ref) == before


def test_undo_refuses_when_other_links_point_at_new_pub(template: Path, tmp_path: Path, p0c: Path) -> None:
    from paperclaw_mcp.corpus import add_reference_link

    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    decisions = {d["pair_id"]: d for d in decisions_for(path, p0c)}
    store = CorpusStore(path)
    store.apply_identity_batch([decisions[KURZ]], batch_id="idb1")
    con = duckdb.connect(str(path))
    con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES ('idb_other', 'identity_review', NULL)")
    add_reference_link(con, reference_id="legacy_ref_citer_y_benjamini_1995_controlling", publication_id=KURZ_PUB, method="legacy_import",
                       origin="manual", batch_id="idb_other", supersede=True)
    con.close()
    dry = store.undo_identity_batch("idb1", dry_run=True)
    assert dry["blocked_links"] == 1
    with pytest.raises(ValueError, match="1 accepted link"):
        store.undo_identity_batch("idb1")
    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [KURZ_PUB]).fetchone() != ("retired",)
    finally:
        con.close()


def test_undo_unlinks_fresh_batch_link(template: Path, tmp_path: Path) -> None:
    from paperclaw_mcp.corpus import add_reference_link

    path = tmp_path / "corpus.duckdb"
    shutil.copy(template, path)
    con = duckdb.connect(str(path))
    con.execute("INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance) VALUES ('ref_fresh', 'legacy_pub_citer_x', 'r9', 'Bonds', CAST('{}' AS JSON), NULL, 'parsed', CAST('{}' AS JSON))")
    con.execute("INSERT INTO link_batches(batch_id, kind, counts) VALUES ('idbf', 'identity_review', NULL)")
    add_reference_link(con, reference_id="ref_fresh", publication_id="legacy_pub_tanaka_2012_bonds", method="legacy_import", origin="manual", batch_id="idbf")
    con.close()
    store = CorpusStore(path)
    dry = store.undo_identity_batch("idbf", dry_run=True)
    assert _accepted(path, "ref_fresh") is not None
    real = store.undo_identity_batch("idbf")
    assert _accepted(path, "ref_fresh") is None and dry["links_repointed"] == real["links_repointed"] == 1

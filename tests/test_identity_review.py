"""identity_review: end-to-end on a synthetic legacy corpus (built via migrate_legacy).

Generic tests (route B, payload, decision lines) come first; legacy-only tests
(routes A/C, dry-run script) are grouped at the end under LEGACY.
"""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import duckdb
import pytest

from fixtures.legacy_identity import EXPECTED, build_corpus
from paperclaw_mcp import identity_review as ir
from paperclaw_mcp import identity_review_legacy as legacy

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def corpus(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_corpus(tmp_path_factory.mktemp("identity"))


@pytest.fixture(scope="module")
def pairs(corpus: Path) -> dict[str, dict]:
    con = duckdb.connect(str(corpus), read_only=True)
    try:
        return {p["pair_id"]: p for p in legacy.candidates(con, "all")}
    finally:
        con.close()


# --- generic ---------------------------------------------------------------


def test_route_b_finds_live_duplicate_once(corpus: Path) -> None:
    con = duckdb.connect(str(corpus), read_only=True)
    try:
        found = ir.duplicate_candidates(con)
        report = ir.dry_run(con)
    finally:
        con.close()
    ids = [p["pair_id"] for p in found]
    assert len(ids) == len(set(ids))
    pid, band, queue, _ = EXPECTED["live_duplicate"]
    pair = next(p for p in found if p["pair_id"] == pid)
    assert (pair["band"], pair["queue"], pair["routes"]) == (band, queue, ["B"])
    assert all(p["a"]["key"] != p["b"]["key"] for p in found)
    assert report["bands"]["AUTO_SAME"] >= 1 and "## Bands" in report["markdown"]
    assert "Escalate if not same" in report["markdown"]


def test_payload_is_compact(pairs: dict[str, dict]) -> None:
    review = [p for p in pairs.values() if p["band"] == "REVIEW"]
    text, handles = ir.build_payload(review, with_text=False)
    blocks = text.splitlines()
    assert len(blocks) == len(review) == len(handles)
    assert all(len(line) / 4 <= 120 for line in blocks)  # ~tokens per pair without text
    assert all(line.startswith(f"@@{h}@@ A: ") for line, h in zip(blocks, handles))
    assert "legacy_pub_" not in text and "arch:" not in text  # no ids beyond the handle
    with_text, _ = ir.build_payload([pairs[EXPECTED["junk_canonical"][0]]])
    assert "abstract:" in with_text


def test_decision_lines_good_bad_partial(pairs: dict[str, dict]) -> None:
    # p03 must still carry C_JUNK (empty titles) for the same_on_junk rule.
    offered = {"p01": pairs[EXPECTED["true_version"][0]], "p02": pairs[EXPECTED["doi_collision"][0]], "p03": pairs[EXPECTED["both_titles_empty"][0]]}
    good = "@@p01@@ [same] [probable]\n@@p02@@ [different] [doi]\n@@p03@@ [same] [exact]\nDONE\n"
    decisions, rejections = ir.validate_decisions(good, offered)
    assert not rejections
    assert decisions["p01"]["decision"] == "same" and decisions["p01"]["confidence"] == "probable"
    assert decisions["p02"]["reason"] == "doi"
    assert decisions["p03"]["decision"] == "unsure" and decisions["p03"]["note"] == "same_on_junk"
    bad = "@@p01@@ [same]\n@@p02@@ [different] [vibes]\n@@p09@@ [unsure]\nmaybe same\n@@p03@@ [unsure] [exact]\n"
    decisions, rejections = ir.validate_decisions(bad, offered)
    codes = sorted(d.code for d in rejections)
    assert not decisions
    assert codes == sorted(["invalid_identity_detail", "invalid_identity_detail", "unknown_pair", "malformed_identity_decision", "invalid_identity_detail", "missing_identity_decision"])
    partial = "@@p01@@ [unsure]\n@@p01@@ [same] [exact]\n"
    decisions, rejections = ir.validate_decisions(partial, offered)
    assert list(decisions) == ["p01"]
    assert {d.code for d in rejections} == {"duplicate_identity_decision", "missing_identity_decision"}
    assert ir.validate_decisions(partial, offered, require_coverage=False)[1][0].code == "duplicate_identity_decision"


# --- LEGACY (delete with identity_review_legacy) ----------------------------


@pytest.mark.parametrize("case", sorted(EXPECTED))
def test_legacy_case_lands_in_band(pairs: dict[str, dict], case: str) -> None:
    pid, band, queue, required = EXPECTED[case]
    pair = pairs[pid]
    assert (pair["band"], pair["queue"]) == (band, queue), (case, pair["flags"], pair["features"]["title_sim"])
    assert required <= set(pair["flags"])
    assert pair["escalate_if_not_same"] == (band == "REVIEW" and bool(pair["high_impact"]))


def test_legacy_chain_hops_never_transitive(pairs: dict[str, dict]) -> None:
    assert "C" in pairs[EXPECTED["chain_hop_wrong_ab"][0]]["routes"]
    assert set(pairs[EXPECTED["chain_hop_wrong_bc"][0]]["routes"]) == {"A", "C"}
    assert pairs[EXPECTED["chain_flat_true"][0]]["routes"] == ["A"]
    kurz = pairs[EXPECTED["wrong_alias_with_data"][0]]["features"]
    assert kurz["cited_title_votes"]["a"] == 3 and kurz["data"]["a"]["sections"] == 2
    assert pairs[EXPECTED["cite_overlap_false_merge"][0]]["features"]["cite_overlap"] == 1.0


def test_legacy_dry_run_script(corpus: Path, tmp_path: Path) -> None:
    labels = tmp_path / "labels.json"
    labels.write_text(json.dumps([
        {"archive_id": "hanel_2005_phase", "canonical_id": "feynman_1964_magnetic", "label": "WRONG"},
        {"archive_id": "rubin_2008_objective_2", "canonical_id": "rubin_2008_objective", "label": "SAME_WORK"},
    ]))
    out = tmp_path / "report.md"
    before = corpus.stat().st_mtime_ns
    run = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "identity_review_dry_run.py"), "--corpus", str(corpus), "--labels", str(labels), "--out", str(out)],
        capture_output=True, text=True, cwd=ROOT,
    )
    assert run.returncode == 0, run.stderr
    text = out.read_text()
    assert "## P0b labels vs bands" in text and "| WRONG | 0 | 0 | 1 |" in text and "| SAME_WORK | 1 | 0 | 0 |" in text
    assert "arch:kurz_2008_urban" in text  # new publication it would create
    assert corpus.stat().st_mtime_ns == before

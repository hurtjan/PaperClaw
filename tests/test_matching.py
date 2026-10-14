"""Link-only matching: scoring, offers, decision lines, degrade.

Ported from the ``PaperClaw-mcp-match`` branch (7e89900) and reduced to pure
functions: no database, no stub rows. The d1-d4 documents cross-cite:
  d1 -> d2  exact title, all three authors            (server auto)
  d2 -> d1  exact title, all three authors, DOI entry (server auto)
  d3 -> d1  fuzzy title variant, 2 of 3 authors, year - 1 (worker band)
  d4 -> --  shares only its first author with d1      (no candidate, no link)
"""

from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp import matching
from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.identifiers import parse_reference

FIXTURES = Path(__file__).parent / "fixtures" / "matching_docs"

PAPERS = {
    "d1": {
        "target_id": "pub_d1",
        "title": "Late-Shift Transit Reliability and Fare Credits",
        "authors": ["Voss, Elian", "Ilyas, Maren", "Nadir, Priya"],
        "year": 2026,
        "doi": "10.5555/imagined.lstr.2026.7",
    },
    "d2": {
        "target_id": "pub_d2",
        "title": "Platform Signage and Evening Boarding Accuracy",
        "authors": ["Ilyas, Maren", "Reeve, Tomas", "Sato, Lian"],
        "year": 2026,
    },
    "d3": {
        "target_id": "pub_d3",
        "title": "Evening Service Cuts and Boarding Profile Recovery",
        "authors": ["Reeve, Tomas", "Sato, Lian"],
        "year": 2026,
    },
    "d4": {
        "target_id": "pub_d4",
        "title": "Depot Benchmarking Notes on Vehicle Cleaning",
        "authors": ["Voss, Elian"],
        "year": 2026,
    },
}
INDEX = matching.TargetIndex(PAPERS.values())


def _ref(title, authors, year, doi=None, **extra):
    return {
        "reference_id": "ref_1",
        "handle": "bib_1",
        "printed_text": "x",
        "title": title,
        "authors": authors,
        "year": year,
        "doi": doi,
        **extra,
    }


D2_ENTRY_IN_D1 = _ref(
    "Platform Signage and Evening Boarding Accuracy",
    ["Ilyas, Maren", "Reeve, Tomas", "Sato, Lian"],
    2026,
)
D1_ENTRY_IN_D2 = _ref(
    "Late-Shift Transit Reliability and Fare Credits",
    ["Voss, Elian", "Ilyas, Maren", "Nadir, Priya"],
    2026,
    "https://doi.org/10.5555/IMAGINED.lstr.2026.7",
)
D1_ENTRY_IN_D3 = _ref(
    "Late-Shift Transit Reliability and Fare Credit Scheme",
    ["Voss, Elian", "Ilyas, Maren"],
    2025,
)
D4_ENTRY = _ref(
    "Depot Cleaning Benchmarks", ["Voss, Elian"], 2026
)


def test_exact_title_all_authors_is_auto() -> None:
    result = matching.match_reference(D2_ENTRY_IN_D1, INDEX)
    assert result["decision"] == "auto"
    assert result["candidates"][0]["target_id"] == "pub_d2"
    assert result["score"] >= matching.AUTO_THRESHOLD
    assert matching.auto_confidence(result["signals"]) == "exact"


def test_doi_entry_is_exact_auto() -> None:
    result = matching.match_reference(D1_ENTRY_IN_D2, INDEX)
    assert result["decision"] == "auto"
    assert "doi_match" in result["signals"]


def test_fuzzy_variant_lands_in_worker_band() -> None:
    result = matching.match_reference(D1_ENTRY_IN_D3, INDEX)
    assert result["decision"] == "review"
    assert matching.REVIEW_THRESHOLD <= result["score"] < matching.AUTO_THRESHOLD
    assert [offer["target_id"] for offer in result["offers"]] == ["pub_d1"]
    assert result["offers"][0]["rank"] == 1
    assert result["offers"][0]["title_sim_band"] in {"high", "mid_high"}


def test_shared_first_author_only_is_no_link() -> None:
    result = matching.match_reference(D4_ENTRY, INDEX)
    assert result["decision"] == "none"
    assert result["offers"] == []
    # d1 shares only the first author: below the review band.
    assert all(c["target_id"] != "pub_d1" or c["score"] < 3.5 for c in result["candidates"])


def test_fixture_reference_lines_are_not_guessed() -> None:
    line = next(
        item
        for item in (FIXTURES / "d3.txt").read_text().splitlines()
        if item.startswith("Voss, Elian; Ilyas")
    )
    assert "authors" not in parse_reference(line)["fields"]


def test_year_gap_without_identifier_is_dropped() -> None:
    old = _ref(PAPERS["d2"]["title"], PAPERS["d2"]["authors"], 2019)
    assert matching.generate_candidates(old, INDEX) == []
    # An exact DOI survives any year gap.
    doi = _ref("Whatever", [], 1999, PAPERS["d1"]["doi"])
    assert [c["target_id"] for c in matching.generate_candidates(doi, INDEX)] == ["pub_d1"]


def test_s2_conflict_drops_candidate() -> None:
    reference = {**D2_ENTRY_IN_D1, "s2_paper_id": "aaa"}
    index = matching.TargetIndex([{**PAPERS["d2"], "s2_paper_id": "bbb"}])
    assert matching.generate_candidates(reference, index) == []


def test_ligature_split_title_matches_through_title_key() -> None:
    target = {
        "target_id": "pub_x",
        "title": "Energy crisis: five questions that must be answered in 2023",
        "authors": ["Goldthau, A.", "Tagliapietra, S."],
        "year": 2022,
    }
    fields = parse_reference(
        "4. Goldthau, A. &amp; Tagliapietra, S. Energy crisis: fi ve questions "
        "that must be answered in 2023. Nature 612 , 627 - 630 (2022)."
    )["fields"]
    result = matching.match_reference(
        _ref(fields["title"], fields["authors"], fields["year"]),
        matching.TargetIndex([target]),
    )
    assert result["decision"] == "auto"
    assert "title_exact" in result["signals"]


def test_real_x3t_ref_matches_legacy_style_record_auto() -> None:
    # x3T bib_28 against Ahmad 2021, parsed from printed text only.
    printed = (
        "28. Ahmad, A. Increase in frequency of nuclear power outages due to "
        "changing climate. Nat. Energy 6 , 755 - 762 (2021)."
    )
    catalog = {"references": [{"reference_id": "ref_x_28", "handle": "bib_28",
                               "printed_text": printed, "fields": {}}]}
    record = matching.reference_records(catalog)[0]
    assert record["field_sources"]["title"] == "server_parsed"
    target = {
        "target_id": "legacy_pub_1",
        "title": "Increase in frequency of nuclear power outages due to changing climate",
        "authors": ["Ahmad, A"],
        "year": 2021,
    }
    result = matching.match_reference(record, matching.TargetIndex([target]))
    assert result["decision"] == "auto"


def test_identifier_hit_is_auto_but_ambiguous_identifier_goes_to_review() -> None:
    reference = _ref("Dowhy library", [], None, arxiv="arXiv:2011.04216v2")
    one = {"target_id": "pub_a", "title": "Dowhy library", "arxiv": "2011.04216"}
    result = matching.match_reference(reference, matching.TargetIndex([one]))
    assert result["decision"] == "auto" and "arxiv_match" in result["signals"]
    two = {**one, "target_id": "pub_b"}
    result = matching.match_reference(reference, matching.TargetIndex([one, two]))
    assert result["decision"] == "review"
    assert {o["target_id"] for o in result["offers"]} == {"pub_a", "pub_b"}


def test_offers_are_capped_and_ranked() -> None:
    candidates = [{"target_id": f"t{i}", "score": 5.0 - i * 0.1} for i in range(8)]
    candidates.append({"target_id": "low", "score": 2.0})
    offers = matching.offered_set(candidates)
    assert len(offers) == matching.MAX_OFFERS
    assert [o["rank"] for o in offers] == [1, 2, 3, 4, 5]


def test_degraded_decision() -> None:
    assert matching.degraded_decision([{"target_id": "t", "score": 6.0}]) == ("match", "t")
    assert matching.degraded_decision([{"target_id": "t", "score": 5.9}]) == ("none", None)
    assert matching.degraded_decision([]) == ("none", None)


# ---------------------------------------------------------------------------
# Worker decision lines
# ---------------------------------------------------------------------------

REFS = [
    {"handle": "bib_1", "reference_id": "ref_1"},
    {"handle": "bib_2", "reference_id": "ref_2"},
]
OFFERS = {
    "bib_1": [
        matching.stored_offer({"target_id": "pub_a", "score": 4.5, "rank": 1,
                               "signals": ["title_high"]}),
        matching.stored_offer({"target_id": "pub_b", "score": 3.6, "rank": 2}),
    ],
    "bib_2": [matching.stored_offer({"target_id": "pub_c", "score": 3.9, "rank": 1})],
}


def _accept(content: str, **kwargs):
    return matching.accept_match_decisions(
        REFS, content, "rev", assigned=["bib_1", "bib_2"], offers=OFFERS, **kwargs
    )


def _codes(content: str, **kwargs) -> list[str]:
    with pytest.raises(ProposalValidationError) as caught:
        _accept(content, **kwargs)
    return [d.code for d in caught.value.diagnostics]


def test_accepts_every_item_once_and_takes_score_from_server() -> None:
    text, result, metrics = _accept(
        "@@bib_2@@ [no]\n@@bib_1@@ [match] @@pub_b@@ [probable]\nDONE\n"
    )
    assert text == "@@bib_1@@ [match] @@pub_b@@ [probable]\n@@bib_2@@ [no]\n"
    first, second = result["decisions"]
    assert (first["target_id"], first["score"], first["origin"]) == ("pub_b", 3.6, "worker")
    assert first["reference_id"] == "ref_1"
    assert second["decision"] == "none" and second["target_id"] is None
    assert metrics == {
        "assigned_references": 2,
        "match_decisions": 2,
        "matched": 1,
        "unmatched": 1,
    }
    assert result["document"]["status"] == "complete"


def test_rejects_target_outside_offered_set() -> None:
    # pub_c is offered for bib_2 only; the rejected item then also counts as missing.
    assert _codes("@@bib_1@@ [match] @@pub_c@@\n@@bib_2@@ [no]") == [
        "unknown_candidate",
        "missing_match_decision",
    ]
    assert "unknown_candidate" in _codes("@@bib_1@@ [match] @@pub_zzz@@\n@@bib_2@@ [no]")


def test_rejects_missing_duplicate_unknown_and_malformed_lines() -> None:
    assert _codes("@@bib_1@@ [no]") == ["missing_match_decision"]
    assert _codes("@@bib_1@@ [no]\n@@bib_1@@ [no]\n@@bib_2@@ [no]") == [
        "duplicate_match_decision"
    ]
    assert _codes("@@bib_1@@ [no]\n@@bib_2@@ [no]\n@@bib_9@@ [no]") == ["unknown_reference"]
    assert "malformed_match_decision" in _codes("@@bib_1@@ [yes]\n@@bib_2@@ [no]")
    assert "malformed_match_decision" in _codes("bib_1 match\n@@bib_2@@ [no]")
    assert "malformed_match_decision" in _codes(
        "@@bib_1@@ [no] @@pub_a@@\n@@bib_2@@ [no]"
    )
    assert "invalid_match_confidence" in _codes(
        "@@bib_1@@ [match] @@pub_a@@ [sure]\n@@bib_2@@ [no]"
    )


def test_partial_acceptance_when_coverage_not_required() -> None:
    _, result, _ = _accept("@@bib_1@@ [no]", require_coverage=False)
    assert result["document"]["status"] == "partial"
    assert [d["handle"] for d in result["decisions"]] == ["bib_1"]


def test_self_and_foreign_item_keys_work_like_handles() -> None:
    offers = {"self": [matching.stored_offer({"target_id": "pub_old", "score": 4.0, "rank": 1})]}
    _, result, _ = matching.accept_match_decisions(
        [{"handle": "self", "reference_id": ""}],
        "@@self@@ [match] @@pub_old@@ [exact]",
        "rev",
        assigned=["self"],
        offers=offers,
    )
    assert result["decisions"][0]["target_id"] == "pub_old"

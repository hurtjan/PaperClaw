"""Identifier, name, title and printed-reference normalizers.

Lines are real ``normalized.txt`` lines from pending workflow revisions
(x3T = rev_x3TvVm1XREGC, IYh = rev_IYhmZF3msvXO, 3Y0 = rev_3Y0Ij0ZX9Otu).
"""

from __future__ import annotations

from paperclaw_mcp.bibliography import (
    accept_bibliography_enrichment,
    accept_bibliography_index,
)
from paperclaw_mcp.identifiers import (
    author_key,
    extract_identifiers,
    merge_fields,
    normalize_arxiv,
    normalize_doi,
    own_identifiers,
    own_year,
    parse_reference,
    title_key,
    title_prefix,
)
from paperclaw_mcp.structure import accept_structure

# x3T L259, L275, L287 (html-escaped &amp;, numbered, "Surname, I." shape)
X3T_CHALVATZIS = (
    "1. Chalvatzis, K. J. &amp; Ioannidis, A. Energy supply security in the EU: "
    "Benchmarking diversity and dependence of primary energy. Appl. Energy 207 , "
    "465 - 476 (2017)."
)
X3T_SCHOELKOPF = (
    "17. Schölkopf, B. et al. Toward causal representation learning. "
    "Proc. IEEE 109 , 612 - 634 (2021)."
)
X3T_AHMAD = (
    "28. Ahmad, A. Increase in frequency of nuclear power outages due to "
    "changing climate. Nat. Energy 6 , 755 - 762 (2021)."
)
# x3T L262: ligature split "fi ve"
X3T_FIVE = (
    "4. Goldthau, A. &amp; Tagliapietra, S. Energy crisis: fi ve questions that "
    "must be answered in 2023. Nature 612 , 627 - 630 (2022)."
)
# x3T L311: arXiv DOI
X3T_ARXIV = (
    "52. Sharma, A. &amp; Kiciman, E. Dowhy: An end-to-end library for causal "
    "inference. Preprint at https://doi.org/10.48550/arXiv.2011.04216 (2020)."
)
# x3T L316: Zenodo self-citation of the paper's data
X3T_ZENODO = (
    "57. Schreyer, S., Tausendfreund, A., Immig, F. &amp; Oberhofer, U. "
    "Understanding the european energy crisis through structural causal "
    "models. Zenodo https://doi.org/10.5281/zenodo.20579198 (2026)."
)
# x3T L338: markdown link with trailing period
X3T_DOI_LINK = (
    "[https://doi.org/10.1038/s41467-026-75433-7.]"
    "(https://doi.org/10.1038/s41467-026-75433-7)"
)
# IYh L200 / 3Y0 L11 (minus its "based on" lead-in): "I. Surname" shape without period before title; spaced DOI
IYH_RUHNAU = (
    "17. O. Ruhnau, C. Stiewe, J. Muessel, L. Hirth, Natural gas savings in "
    "Germany during the 2022 energy crisis. Nat. Energy 8 , 621-628 (2023)."
)
Y30_BASED_ON = (
    "Navia Simon, D. &amp; Anadon, L. D. Nat. Energy "
    "https://doi.org/ 10.1038/s41560-025-01704-0 (2025)."
)
# IYh L236-style organisational entry, no author list
LOCOMOTION = "48. LOCOMOTION Consortium, WILIAM Model v1.3 (2024), 10.5281/zenodo.10813034."


def test_normalize_doi_forms() -> None:
    assert normalize_doi("https://doi.org/10.1038/S41467-026-75433-7.") == (
        "10.1038/s41467-026-75433-7"
    )
    assert normalize_doi("doi: 10.1000/ABC(12)34).") == "10.1000/abc(12)34"
    assert normalize_doi(X3T_DOI_LINK) == "10.1038/s41467-026-75433-7"
    assert normalize_doi("not a doi") is None
    assert normalize_doi(None) is None


def test_normalize_arxiv_forms() -> None:
    assert normalize_arxiv("arXiv:2011.04216v3") == "2011.04216"
    assert normalize_arxiv("https://arxiv.org/abs/hep-th/9901001v2") == "hep-th/9901001"
    assert normalize_arxiv("https://doi.org/10.48550/arXiv.2011.04216") == "2011.04216"
    assert normalize_arxiv("2011.04216") == "2011.04216"
    assert normalize_arxiv("Nature 612") is None


def test_extract_identifiers_reads_arxiv_doi_both_ways() -> None:
    found = extract_identifiers(X3T_ARXIV)
    assert found["doi"] == ["10.48550/arxiv.2011.04216"]
    assert found["arxiv"] == ["2011.04216"]
    assert extract_identifiers(X3T_AHMAD) == {}


def test_extract_identifiers_trailing_period_markdown_link() -> None:
    assert extract_identifiers(X3T_DOI_LINK) == {
        "doi": ["10.1038/s41467-026-75433-7"]
    }


def test_spaced_doi_after_resolver() -> None:
    assert extract_identifiers(Y30_BASED_ON)["doi"] == ["10.1038/s41560-025-01704-0"]


def test_title_key_survives_ligature_split_and_entities() -> None:
    assert title_key("Energy crisis: fi ve questions") == title_key(
        "Energy Crisis: Five Questions"
    )
    assert title_key("Cats &amp; Dogs") == title_key("Cats & Dogs")
    assert title_key("The Schölkopf Theory of a Thing") == "scholkopftheorything"
    assert title_key("") == ""


def test_title_prefix_is_first_five_words() -> None:
    assert title_prefix("Natural gas savings in Germany during the crisis") == (
        "natural_gas_savings_in_germany"
    )


def test_author_key_both_name_orders() -> None:
    assert author_key(["O. Ruhnau", "C. Stiewe"]) == "ruhnau"
    assert author_key(["Ruhnau, O.", "Stiewe, C."]) == "ruhnau"
    assert author_key("Ruhnau O") == "ruhnau"
    assert author_key("Schölkopf, B.") == "scholkopf"
    assert author_key("Navia Simon, D.") == author_key("D. Navia Simon") == "simon"
    assert author_key([]) is None


def test_parse_numbered_surname_first_with_amp() -> None:
    parsed = parse_reference(X3T_CHALVATZIS)
    assert parsed["provenance"] == "server_parsed"
    assert parsed["fields"] == {
        "printed_label": "1",
        "authors": ["Chalvatzis, K. J.", "Ioannidis, A."],
        "year": 2017,
        "title": (
            "Energy supply security in the EU: Benchmarking diversity and "
            "dependence of primary energy"
        ),
    }
    assert parsed["confidence"] == 0.75


def test_parse_et_al_and_the_three_real_auto_matches() -> None:
    schoelkopf = parse_reference(X3T_SCHOELKOPF)["fields"]
    assert schoelkopf["authors"] == ["Schölkopf, B."]
    assert (schoelkopf["year"], schoelkopf["title"]) == (
        2021,
        "Toward causal representation learning",
    )
    ahmad = parse_reference(X3T_AHMAD)["fields"]
    assert ahmad["authors"] == ["Ahmad, A."]
    assert ahmad["year"] == 2021
    assert ahmad["title"].startswith("Increase in frequency of nuclear")
    ruhnau = parse_reference(IYH_RUHNAU)["fields"]
    assert ruhnau["authors"][0] == "Ruhnau, O."
    assert len(ruhnau["authors"]) == 4
    assert (ruhnau["year"], ruhnau["title"]) == (
        2023,
        "Natural gas savings in Germany during the 2022 energy crisis",
    )


def test_parse_ligature_split_keeps_printed_title() -> None:
    fields = parse_reference(X3T_FIVE)["fields"]
    assert "fi ve" in fields["title"]
    assert title_key(fields["title"]) == title_key(
        "Energy crisis: five questions that must be answered in 2023"
    )
    assert fields["year"] == 2022


def test_parse_arxiv_doi_reference() -> None:
    fields = parse_reference(X3T_ARXIV)["fields"]
    assert fields["arxiv"] == "2011.04216"
    assert fields["doi"] == "10.48550/arxiv.2011.04216"
    assert fields["year"] == 2020


def test_parse_zenodo_self_citation_is_a_reference_not_the_paper_doi() -> None:
    fields = parse_reference(X3T_ZENODO)["fields"]
    assert fields["doi"] == "10.5281/zenodo.20579198"
    # The same DOI in running text is not the paper's own identifier.
    assert own_identifiers([X3T_ZENODO]) == {}
    assert own_identifiers(["Data are available at Zenodo", X3T_DOI_LINK]) == {
        "doi": "10.1038/s41467-026-75433-7"
    }


def test_parse_author_year_shape() -> None:
    fields = parse_reference(
        "Smith, J., &amp; Jones, K. (2020a). Deep things about fish. "
        "Journal of Fish, 3, 4-5."
    )["fields"]
    assert fields == {
        "authors": ["Smith, J.", "Jones, K."],
        "year": 2020,
        "title": "Deep things about fish",
    }


def test_parse_unparseable_entries_guess_nothing() -> None:
    fields = parse_reference(LOCOMOTION)["fields"]
    assert "authors" not in fields and "title" not in fields
    assert fields["doi"] == "10.5281/zenodo.10813034"
    assert parse_reference("")["fields"] == {}
    # Full given names with semicolons: no fabricated authors.
    assert "authors" not in parse_reference(
        "Voss, Elian; Ilyas, Maren. (2025). Late-Shift Transit Reliability."
    )["fields"]


def test_parse_work_without_title_between_authors_and_journal() -> None:
    fields = parse_reference(Y30_BASED_ON)["fields"]
    assert fields["authors"] == ["Navia Simon, D.", "Anadon, L. D."]
    assert fields["year"] == 2025
    assert "title" not in fields
    assert fields["doi"] == "10.1038/s41560-025-01704-0"


def test_merge_fields_worker_wins() -> None:
    fields, sources = merge_fields(
        {"title": "Worker Title", "year": 1999}, X3T_AHMAD
    )
    assert fields["title"] == "Worker Title" and fields["year"] == 1999
    assert fields["authors"] == ["Ahmad, A."]
    assert sources["title"] == "worker" and sources["authors"] == "server_parsed"


def test_own_identifiers_and_year_from_front_matter() -> None:
    front = [
        "## Article",
        "https://doi.org/10.1038/s41467-026-75433-7",
        "## Understanding the European energy crisis",
        "Received: 23 July 2025",
        "Accepted: 30 June 2026",
    ]
    assert own_identifiers(front) == {"doi": "10.1038/s41467-026-75433-7"}
    assert own_year(front) == 2026
    assert own_year(["Published: 3 May 2024", "Received: 1 May 2023"]) == 2024
    assert own_year(["nothing here"]) is None


def _structure(lines: list[str], content: str) -> dict:
    addressed = "".join(f"[L{n}] {line}\n" for n, line in enumerate(lines, 1))
    return accept_structure(addressed, content, "rev", derive_bibliography=True)[1]


def test_structure_records_own_doi_and_year() -> None:
    lines = [
        "## Article",
        "https://doi.org/10.1038/s41467-026-75433-7",
        "## Understanding the European energy crisis",
        "Received: 23 July 2025",
        "Accepted: 30 June 2026",
        "Body text.",
        "## References",
        X3T_ZENODO,
    ]
    records = _structure(
        lines,
        "@@ [L3] @@\n<pc-title>Understanding the European energy crisis</pc-title>"
        "\n@@ [L7] @@\n<pc-heading>## References</pc-heading>",
    )
    meta = records["metadata"]
    assert meta["identifiers"] == {"doi": "10.1038/s41467-026-75433-7"}
    assert meta["year"] == 2026
    assert meta["field_sources"] == {
        "year": "server_parsed",
        "identifiers": "server_parsed",
    }


def test_structure_marked_year_beats_front_matter() -> None:
    lines = ["Title", "2021", "Accepted: 30 June 2026", "## References", "1. A. B."]
    records = _structure(
        lines,
        "@@ [L1] @@\n<pc-title>Title</pc-title>\n@@ [L2] @@\n<pc-year>2021</pc-year>"
        "\n@@ [L4] @@\n<pc-heading>## References</pc-heading>",
    )
    assert records["metadata"]["year"] == 2021
    assert records["metadata"]["identifiers"] == {}


_ENTRIES = [
    X3T_CHALVATZIS,
    X3T_SCHOELKOPF,
    X3T_AHMAD,
    X3T_FIVE,
    X3T_ARXIV,
]


def _indexed() -> tuple[str, dict]:
    lines = [
        '<pc-bibliography type="numeric"><pc-heading>## References</pc-heading>',
        *_ENTRIES,
        "</pc-bibliography>",
    ]
    addressed = "".join(f"[L{n}] {line}\n" for n, line in enumerate(lines, 1))
    structure = {
        "bibliographies": [
            {
                "region_id": "r1",
                "type": "numeric",
                "content_start": "L2",
                "content_end": f"L{len(lines)}",
            }
        ]
    }
    content = "".join(
        f'@@ [L{n}] @@\n<pc-bib id="bib_{n - 1}">{line}</pc-bib>\n'
        for n, line in enumerate(lines[1:-1], 2)
    )
    indexed_text, records, _ = accept_bibliography_index(
        addressed, structure, content, "rev"
    )
    return indexed_text, records


def test_enrichment_empty_worker_gets_server_fields_and_warning() -> None:
    indexed_text, indexed = _indexed()
    _, records, metrics = accept_bibliography_enrichment(
        indexed_text, indexed, "", "rev"
    )
    assert metrics["enriched_entries"] == 0
    assert [w["code"] for w in records["warnings"]] == [
        "bibliography_enrichment_empty"
    ]
    first = records["references"][0]
    assert first["status"] == "indexed"
    assert first["fields"]["year"] == 2017
    assert set(first["field_sources"].values()) == {"server_parsed"}
    assert records["references"][4]["fields"]["arxiv"] == "2011.04216"


def test_enrichment_worker_fields_win_and_no_warning() -> None:
    indexed_text, indexed = _indexed()
    first_line = X3T_AHMAD
    line_no = 2 + _ENTRIES.index(first_line)
    marked = first_line.replace(
        "Increase in frequency",
        "<pc-title>Increase in frequency</pc-title>",
        1,
    )
    handle = indexed["references"][2]["handle"]
    content = f'@@ [L{line_no}] @@\n<pc-bib id="{handle}">{marked}</pc-bib>'
    _, records, metrics = accept_bibliography_enrichment(
        indexed_text, indexed, content, "rev"
    )
    assert metrics["enriched_entries"] == 1
    assert records["warnings"] == []
    ref = records["references"][2]
    assert ref["status"] == "enriched"
    assert ref["fields"]["title"] == "Increase in frequency"
    assert ref["field_sources"]["title"] == "worker"
    assert ref["field_sources"]["year"] == "server_parsed"


def test_structure_ignores_a_doi_printed_inside_the_reference_list() -> None:
    lines = [
        "Title",
        "Accepted: 1 May 2024",
        "## References",
        "1. A. Author, A cited paper. Journal 1 (2020). https://doi.org/10.1000/cited",
    ]
    records = _structure(
        lines,
        "@@ [L1] @@\n<pc-title>Title</pc-title>\n@@ [L3] @@\n"
        "<pc-heading>## References</pc-heading>",
    )
    assert records["metadata"]["identifiers"] == {}
    assert records["metadata"]["year"] == 2024


# Real normalized.txt lines (IYh L45, x3T L7, 3Y0 L3).
IYH_SUPPLEMENT = "[This  article  contains  supporting  information  online  at https://www.pnas.org/lookup/suppl/doi:10.1073/pnas. 2609606123/-­ /DCSupplemental.](https://www.pnas.org/lookup/suppl/doi:10.1073/pnas.2609606123/-/DCSupplemental)"


def test_wrapped_doi_after_journal_stem_is_joined() -> None:
    assert own_identifiers([IYH_SUPPLEMENT]) == {"doi": "10.1073/pnas.2609606123"}
    assert own_identifiers(["https://doi.org/10.1038/s41467-026-75433-7"]) == {"doi": "10.1038/s41467-026-75433-7"}
    assert own_identifiers(["Energy policy https://doi.org/10.1038/s41560-025-01715-x"]) == {"doi": "10.1038/s41560-025-01715-x"}


def test_doi_wrapped_at_end_of_line_is_joined_or_dropped() -> None:
    assert own_identifiers(["Article doi:10.1073/pnas.", "", "2301234120 more text"]) == {"doi": "10.1073/pnas.2301234120"}
    # no obvious continuation: a bare journal stem is not a DOI
    assert own_identifiers(["Article doi:10.1073/pnas.", "Research Article"]) == {}
    # a sentence-final year after a DOI-like stem is not joined
    assert own_identifiers(["see doi:10.1073/pnas. 2020 was"]) == {}


def test_own_identifiers_fallback_reads_front_matter_only() -> None:
    from paperclaw_mcp.structure import own_identifiers_for

    text = "\n".join(f"[L{i}] {line}" for i, line in enumerate(
        ["Title", "https://doi.org/10.1038/s41467-026-75433-7", "## References", "1. Self https://doi.org/10.9999/other.1"], 1)) + "\n"
    old = {"metadata": {"title": "T"}, "bibliographies": [{"start_unit": "L3"}]}
    assert own_identifiers_for(old, text) == ({"doi": "10.1038/s41467-026-75433-7"}, "server_parsed_fallback")
    assert own_identifiers_for({"metadata": {"identifiers": {"doi": "10.1/x"}}}, text) == ({"doi": "10.1/x"}, "structure")
    assert own_identifiers_for({"metadata": {"identifiers": {}}}, text) == ({}, "structure")

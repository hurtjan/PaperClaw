from __future__ import annotations

import pytest

from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.markup import heading_role, parse_elements, strip_markers
from paperclaw_mcp.patch import apply_fragments, split_fragments


def test_paired_markers_preserve_visible_source() -> None:
    result = apply_fragments(
        "@@ [L1] @@\n<pc-title>alpha</pc-title>\n"
        "@@ [L2] @@\n<pc-author>beta</pc-author>",
        ["alpha", "beta", "gamma"],
    )
    assert result == [
        "<pc-title>alpha</pc-title>",
        "<pc-author>beta</pc-author>",
        "gamma",
    ]
    assert [strip_markers(line) for line in result] == ["alpha", "beta", "gamma"]


def test_multiple_citations_anchor_independently_and_preserve_intervening_source() -> None:
    result = apply_fragments(
        '@@ [L1] @@\n<pc-cite ref="bib_alpha_2020">(Alpha, 2020)</pc-cite>\n'
        '<pc-cite ref="bib_beta_2021">(Beta, 2021)</pc-cite>',
        ["See (Alpha, 2020), discussion in between, and (Beta, 2021)."],
    )
    assert result == [
        'See <pc-cite ref="bib_alpha_2020">(Alpha, 2020)</pc-cite>, '
        'discussion in between, and <pc-cite ref="bib_beta_2021">'
        "(Beta, 2021)</pc-cite>."
    ]


def test_whitespace_tolerance_retains_canonical_source() -> None:
    result = apply_fragments(
        '@@ [L1] @@\nEvidence  uses <pc-cite ref="bib_1">Smith (2020)</pc-cite>.',
        ["Evidence uses Smith (2020)."],
        allow_whitespace_variance=True,
    )
    assert result == ['Evidence uses <pc-cite ref="bib_1">Smith (2020)</pc-cite>.']


def test_whitespace_tolerance_rejects_non_whitespace_changes() -> None:
    with pytest.raises(ProposalValidationError) as raised:
        apply_fragments(
            '@@ [L1] @@\n<pc-cite ref="bib_1">Smith (2021)</pc-cite>',
            ["Smith (2020)"],
            allow_whitespace_variance=True,
        )
    assert raised.value.diagnostics[0].code == "source_anchor_missing"


def test_malformed_pc_marker_is_reported_before_source_anchoring() -> None:
    with pytest.raises(ProposalValidationError) as raised:
        apply_fragments(
            '@@ [L1] @@\n<pc-cite ref=bib_1>Smith (2020)</pc-cite>',
            ["Smith (2020)"],
        )
    assert raised.value.diagnostics[0].code == "malformed_pc_marker"


def test_nested_xml_like_elements_parse_with_exact_text() -> None:
    lines = [
        '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
        '<pc-bib id="bib_smith_2020"><pc-author>Smith</pc-author>. '
        '<pc-year>2020</pc-year>. <pc-title>A Book</pc-title>.</pc-bib>',
        "</pc-bibliography>",
    ]
    elements = parse_elements(lines)
    bibliography = next(item for item in elements if item.name == "bibliography")
    entry = next(item for item in elements if item.name == "bib")
    title = next(item for item in elements if item.name == "title")
    assert bibliography.attributes == {"type": "author_year"}
    assert entry.attributes == {"id": "bib_smith_2020"}
    assert entry.text == "Smith. 2020. A Book."
    assert title.text == "A Book"
    assert title.parent == "bib"


def test_fragment_marks_complete_multiline_source() -> None:
    result = apply_fragments(
        '@@ [L1:L2] @@\n<pc-bib id="bib_1">alpha\nbeta</pc-bib>',
        ["alpha", "beta", "gamma"],
    )
    assert result == ['<pc-bib id="bib_1">alpha', "beta</pc-bib>", "gamma"]


def test_fragment_rejects_overlapping_visible_source() -> None:
    content = (
        '@@ [L1] @@\n<pc-cite ref="bib_1">alpha</pc-cite>\n'
        '@@ [L1] @@\n<pc-cite ref="bib_2">alpha</pc-cite>'
    )
    with pytest.raises(ProposalValidationError) as raised:
        apply_fragments(content, ["alpha"])
    assert raised.value.diagnostics[0].code == "overlapping_fragments"


def test_response_splits_into_addressed_fragments() -> None:
    assert split_fragments(
        "@@ [L1] @@\n<pc-title>Title</pc-title>\n\n"
        "@@ [L4] @@\n<pc-heading>Methods</pc-heading>"
    ) == [
        "@@ [L1] @@\n<pc-title>Title</pc-title>",
        "@@ [L4] @@\n<pc-heading>Methods</pc-heading>",
    ]


def test_markdown_references_heading_has_references_role() -> None:
    assert heading_role("## References") == "references"

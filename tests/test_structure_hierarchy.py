from __future__ import annotations

import pytest

from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.front_matter import front_matter_range
from paperclaw_mcp.patch import addressed_view
from paperclaw_mcp.structure import accept_structure

_WAIVE = frozenset({"missing_bibliography_boundary"})


def _run(lines: list[str], marked: dict[int, str]):
    addressed = addressed_view("\n".join(lines) + "\n")
    content = "\n".join(
        f"@@ [L{n}] @@\n{marked[n]}" for n in sorted(marked)
    )
    return accept_structure(addressed, content, "rev", waived=_WAIVE)[1]


def test_worker_levels_give_parents_and_front_matter() -> None:
    lines = [
        "Printed Title", "A. Author", "## Introduction", "text",
        "## Methods", "## Data", "## Model", "## Results",
    ]
    marked = {
        1: "<pc-title>Printed Title</pc-title>",
        3: '<pc-heading level="1">## Introduction</pc-heading>',
        5: '<pc-heading level="1">## Methods</pc-heading>',
        6: '<pc-heading level="2">## Data</pc-heading>',
        7: '<pc-heading level="2">## Model</pc-heading>',
        8: '<pc-heading level="1">## Results</pc-heading>',
    }
    records = _run(lines, marked)
    secs = records["sections"]
    assert secs[0]["role"] == "front_matter"
    assert secs[0]["section_id"] == "sec_rev_0"
    assert secs[0]["source_units"] == ["L1", "L2"]
    assert secs[0]["parent"] is None and secs[0]["level"] == 1
    by = {s["section_id"]: s for s in secs}
    assert by["sec_rev_3"]["parent"] == "sec_rev_2"
    assert by["sec_rev_4"]["parent"] == "sec_rev_2"
    assert by["sec_rev_5"]["parent"] is None
    # front-matter range logic ignores the front_matter section
    structure_text = addressed_view("\n".join(lines) + "\n")
    assert front_matter_range(structure_text, records) is not None


def test_derived_levels_from_hash_counts_and_numbering() -> None:
    lines = ["T", "# One", "## One A", "### One A i", "## One B", "# Two"]
    marked = {n: f"<pc-heading>{lines[n - 1]}</pc-heading>" for n in range(2, 7)}
    marked[1] = "<pc-title>T</pc-title>"
    secs = _run(lines, marked)["sections"]
    assert [s["level"] for s in secs if s["role"] != "front_matter"] == [1, 2, 3, 2, 1]
    assert secs[3]["parent"] == secs[2]["section_id"]

    lines = ["T", "## 1 Intro", "## 1.1 Sub", "## 2 Next"]
    marked = {n: f"<pc-heading>{lines[n - 1]}</pc-heading>" for n in range(2, 5)}
    marked[1] = "<pc-title>T</pc-title>"
    secs = _run(lines, marked)["sections"]
    assert [s["level"] for s in secs[1:]] == [1, 2, 1]
    assert secs[2]["parent"] == secs[1]["section_id"]


def test_invalid_level_rejected() -> None:
    with pytest.raises(ProposalValidationError):
        _run(["T", "## A"], {2: '<pc-heading level="9">## A</pc-heading>'})


def test_old_records_without_level_still_load() -> None:
    old = {
        "sections": [
            {"section_id": "s1", "heading": "## Intro", "role": "other", "source_units": ["L2"]}
        ],
        "bibliographies": [],
    }
    text = addressed_view("\n".join(["T"] * 20) + "\n")
    assert front_matter_range(text, old) is not None

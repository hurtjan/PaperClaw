from __future__ import annotations

import json
from pathlib import Path

import pytest

from ctx_helpers import judgments
from paperclaw_mcp.citations import accept_citation_contexts, cut_context, sentence_spans
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.diagnostics import ProposalValidationError
from paperclaw_mcp.patch import addressed_view
from paperclaw_mcp.query import QueryService
from paperclaw_mcp.structure import accept_structure
from test_corpus_finalization import _artifacts, _ready_revision, _write


def _sentences(text: str) -> list[str]:
    return [text[a:b] for a, b in sentence_spans(text)]


@pytest.mark.parametrize(
    "text, expected",
    [
        ("One. Two! Three? Four.", ["One.", "Two!", "Three?", "Four."]),
        (
            "Smith et al. (2020) found it. Next one.",
            ["Smith et al. (2020) found it.", "Next one."],
        ),
        ("Tools, e.g. R, help. Next.", ["Tools, e.g. R, help.", "Next."]),
        ("See Fig. 3 for this. Then more.", ["See Fig. 3 for this.", "Then more."]),
        ("J. K. Rowling wrote it. Done.", ["J. K. Rowling wrote it.", "Done."]),
        ("The rate was 3.5 percent. It fell.", ["The rate was 3.5 percent.", "It fell."]),
        ("In the U.S. Government report. Next.", ["In the U.S. Government report.", "Next."]),
        ('He said "stop." Then left.', ['He said "stop."', "Then left."]),
        ("No terminal punctuation", ["No terminal punctuation"]),
    ],
)
def test_sentence_segmentation(text: str, expected: list[str]) -> None:
    assert _sentences(text) == expected


def _occurrence(lines: list[str], marker: str, line: int = 0, **extra: object) -> dict:
    start = lines[line].index(marker)
    return {
        "source_units": [f"L{line + 1}"],
        "start": start,
        "end": start + len(marker),
        **extra,
    }


def test_cut_context_takes_neighbouring_sentences_within_the_paragraph() -> None:
    lines = [
        "First sentence. Second uses (Vale, 2021) here. Third sentence.",
    ]
    context = cut_context(lines, _occurrence(lines, "(Vale, 2021)"), {"sections": []})
    assert context["before"]["text"] == "First sentence."
    assert context["current"]["text"] == "Second uses (Vale, 2021) here."
    assert context["after"]["text"] == "Third sentence."
    assert context["current"]["source_units"] == ["L1"]


def test_cut_context_stops_at_paragraph_heading_and_section_edges() -> None:
    lines = [
        "Heading",
        "Opening claim (Vale, 2021) holds.",
        "",
        "Other paragraph.",
        "Wrapped across lines that continue",
        "into one more sentence (Kay, 2020). Final.",
    ]
    structure = {
        "sections": [
            {
                "section_id": "s1",
                "heading_unit": "L1",
                "source_units": ["L1", "L2", "L3", "L4"],
            },
            {
                "section_id": "s2",
                "heading_unit": "L5",
                "source_units": ["L5", "L6"],
            },
        ]
    }
    first = cut_context(
        lines, _occurrence(lines, "(Vale, 2021)", 1, section_id="s1"), structure
    )
    assert first["before"] is None and first["after"] is None
    assert first["current"]["text"] == "Opening claim (Vale, 2021) holds."
    # The section heading line is not text of the section's last paragraph.
    second = cut_context(
        lines, _occurrence(lines, "(Kay, 2020)", 5, section_id="s2"), structure
    )
    assert second["before"] is None
    assert second["current"]["text"] == "into one more sentence (Kay, 2020)."
    assert second["after"]["text"] == "Final."


def test_cut_context_stops_at_structure_heading_without_blank_line() -> None:
    """Real structure records carry no heading_unit; the heading line still breaks."""
    text = (
        "Fare Credits Study\n"
        "2026\n"
        "\n"
        "1 Introduction\n"
        "Fare timing can shape riders (Dalen 2022). We study a credit.\n"
    )
    content = (
        "@@ [L1] @@\n<pc-title>Fare Credits Study</pc-title>\n"
        "@@ [L4] @@\n<pc-heading>1 Introduction</pc-heading>\n"
    )
    _, records, _ = accept_structure(
        addressed_view(text),
        content,
        "rev_heading",
        waived=frozenset({"missing_bibliography_boundary"}),
    )
    lines = text.splitlines()
    section = next(item for item in records["sections"] if "L5" in item["source_units"])
    occurrence = _occurrence(lines, "(Dalen 2022)", 4, section_id=section["section_id"])
    context = cut_context(lines, occurrence, records)
    assert context["current"]["text"] == "Fare timing can shape riders (Dalen 2022)."
    assert "Introduction" not in context["current"]["text"]
    # The heading is a paragraph boundary: nothing precedes the citing sentence.
    assert context["before"] is None
    assert context["after"]["text"] == "We study a credit."


def test_cut_context_citation_spanning_sentences_keeps_both() -> None:
    lines = ["Prior work. A long cite (Vale. 2021) ends. Tail."]
    occurrence = _occurrence(lines, "(Vale. 2021)")
    # Treat as sentence boundary inside the marker span: both sentences are current.
    context = cut_context(lines, occurrence, {"sections": []})
    assert context["current"]["text"].startswith("A long cite (Vale.")
    assert context["current"]["text"].endswith("2021) ends.")
    assert context["before"]["text"] == "Prior work."


def test_cut_context_spans_wrapped_lines_and_units() -> None:
    lines = ["Claim made in a long", "sentence (Vale, 2021) here. Next."]
    context = cut_context(
        lines, _occurrence(lines, "(Vale, 2021)", 1), {"sections": []}
    )
    assert context["current"]["source_units"] == ["L1", "L2"]
    assert context["current"]["text"] == "Claim made in a long sentence (Vale, 2021) here."
    assert context["after"]["source_units"] == ["L2"]


def _assignment() -> list[dict]:
    return [
        {"occurrence_id": "occ_1", "source_units": ["L1"], "context": {}},
        {"occurrence_id": "occ_2", "source_units": ["L2"], "context": {}},
    ]


def _accept(records: list[dict], **kwargs):
    return accept_citation_contexts(
        "", _assignment(), [], json.dumps({"contexts": records}), "rev", **kwargs
    )


def test_acceptance_stores_judgments_with_server_context() -> None:
    records = judgments({"occurrences": _assignment()})["contexts"]
    records[1]["confidence"] = "low"
    result, metrics = _accept(records)
    assert [r["purpose"] for r in result["contexts"]] == ["support", "support"]
    assert result["contexts"][0]["context"] == {}
    assert metrics == {"citation_contexts": 2, "uncertain_contexts": 1}
    assert result["document"]["status"] == "complete_with_uncertainty"


@pytest.mark.parametrize(
    "change, code",
    [
        ({"purpose": "nonsense"}, "invalid_context_purpose"),
        ({"stance": "angry"}, "invalid_context_stance"),
        ({"confidence": "certain"}, "invalid_context_confidence"),
        ({"claim": "  "}, "invalid_context_claim"),
        ({"claim": "x" * 301}, "context_claim_too_long"),
        ({"uncertainty": ""}, "invalid_context_uncertainty"),
        ({"summary": "old field"}, "invalid_context_record"),
    ],
)
def test_acceptance_rejects_invalid_fields(change: dict, code: str) -> None:
    records = judgments({"occurrences": _assignment()})["contexts"]
    records[0].update(change)
    with pytest.raises(ProposalValidationError) as caught:
        _accept(records)
    assert [d.code for d in caught.value.diagnostics] == [code]


def test_acceptance_flags_missing_and_extra_ids() -> None:
    records = judgments({"occurrences": _assignment()})["contexts"][:1]
    with pytest.raises(ProposalValidationError) as caught:
        _accept(records)
    assert caught.value.diagnostics[0].code == "citation_context_coverage_mismatch"
    result, _ = _accept(records, waived=frozenset({"citation_context_coverage_mismatch"}))
    assert len(result["contexts"]) == 1


def _finalized(tmp_path: Path) -> QueryService:
    workflow = tmp_path / "workflow.duckdb"
    _ready_revision(workflow, "rev_1")
    artifacts = _artifacts(tmp_path / "artifacts", "rev_1")
    _write(
        artifacts,
        "citation_contexts.json",
        {
            "document": {"revision_id": "rev_1", "stage": "citation_contexts", "status": "complete"},
            "contexts": [
                {
                    "occurrence_id": "occ_1",
                    "context": {
                        "before": None,
                        "current": {"text": "(A)", "source_units": ["L1"]},
                        "after": None,
                    },
                    "purpose": "method",
                    "stance": "supporting",
                    "claim": "Uses A's method.",
                    "confidence": "high",
                    "uncertainty": None,
                    "provenance": {"task_id": "ctx"},
                }
            ],
        },
    )
    path = tmp_path / "corpus.duckdb"
    CorpusStore(path).finalize_revision(
        workflow_db=workflow, artifact_root=artifacts.parent, revision_id="rev_1"
    )
    return QueryService(path)


def test_finalize_writes_judgment_columns_and_citations_return_them(tmp_path: Path) -> None:
    service = _finalized(tmp_path)
    row = service.sql(
        "SELECT purpose, stance, claim, confidence, details FROM citation_contexts"
    )["rows"][0]
    assert tuple(row[:4]) == (
        "method", "supporting", "Uses A's method.", "high",
    )
    assert "purpose" not in row[4]
    [citation] = service.citations("pub_rev_1")
    assert citation["purpose"] == "method" and citation["claim"] == "Uses A's method."
    assert citation["context"]["current"]["text"] == "(A)"
    assert citation["context"]["before"] is None
    [reference] = service.references("pub_rev_1")
    assert reference["contexts"][0]["stance"] == "supporting"


def test_cited_by_groups_contexts_and_legacy_rows_are_null(tmp_path: Path) -> None:
    service = _finalized(tmp_path)
    store = service.store
    with store._connection() as con:
        con.execute(
            "INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
            "VALUES ('pub_target', 'rev_t', 'Target', '[]', 2020, 'ready', '{}')"
        )
        con.execute(
            "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
            "VALUES ('l1', 'ref_1', 'pub_target', 'doi', 'auto', 'exact', 'accepted')"
        )
        # A legacy-style row: no judgments.
        con.execute(
            "INSERT INTO citation_occurrences VALUES ('occ_2', 'pub_rev_1', 'rev_1', '(B)', '[\"L1\"]', 0, 3, NULL, 'resolved', '{}')"
        )
        con.execute("INSERT INTO occurrence_references SELECT 'occ_2', reference_id, handle, resolution_state FROM occurrence_references WHERE occurrence_id = 'occ_1'")
        con.execute(
            "INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details) "
            "VALUES ('occ_2', NULL, NULL, NULL, '{}', '{}')"
        )
    compact = service.cited_by("pub_target")
    assert compact["by_purpose"] == {"method": 1}
    assert compact["by_stance"] == {"supporting": 1}
    assert "contexts" not in compact["citing"][0]
    assert {m["occurrence_id"]: m.get("purpose") for m in compact["citing"][0]["mentions"]} == {
        "occ_1": "method", "occ_2": None,
    }
    result = service.cited_by("pub_target", include_contexts=True)
    assert result["by_purpose"] == {"method": 1}
    mentions = result["citing"][0]["contexts"]
    assert {m["occurrence_id"]: m.get("purpose") for m in mentions} == {
        "occ_1": "method", "occ_2": None,
    }
    assert result["citing"][0]["contexts_truncated"] is False


def test_finalize_cuts_contexts_missing_from_old_citations(tmp_path: Path) -> None:
    # An in-flight revision: citations.json has no server-cut context and the
    # judged record carries none either, so finalize must cut it from the text.
    workflow = tmp_path / "workflow.duckdb"
    _ready_revision(workflow, "rev_1")
    artifacts = _artifacts(tmp_path / "artifacts", "rev_1")
    text = "Jan Hurt uses the method (A). It is fast."
    (artifacts / "normalized.txt").write_text(addressed_view(text + "\n"), encoding="utf-8")
    start = text.index("(A)")
    occurrence = {
        "occurrence_id": "occ_1", "visible_text": "(A)", "source_units": ["L1"],
        "start": start, "end": start + 3, "section_id": "sec_1", "status": "resolved",
        "handles": ["bib_1"], "reference_ids": ["ref_1"],
    }
    _write(artifacts, "citations.json", {"occurrences": [occurrence]})
    _write(
        artifacts,
        "citation_contexts.json",
        {
            "document": {"revision_id": "rev_1", "stage": "citation_contexts", "status": "complete"},
            "contexts": [
                {
                    **occurrence, "purpose": "method", "stance": "supporting",
                    "claim": "Uses A's method.", "confidence": "high", "uncertainty": None,
                    "provenance": {"task_id": "ctx"},
                }
            ],
        },
    )
    path = tmp_path / "corpus.duckdb"
    CorpusStore(path).finalize_revision(
        workflow_db=workflow, artifact_root=artifacts.parent, revision_id="rev_1"
    )
    [citation] = QueryService(path).citations("pub_rev_1")
    assert citation["purpose"] == "method"
    assert citation["context"]["before"] is None
    assert citation["context"]["current"]["text"] == "Jan Hurt uses the method (A)."
    assert citation["context"]["current"]["source_units"] == ["L1"]
    assert citation["context"]["after"]["text"] == "It is fast."



def test_cited_by_compact_rows_and_context_cap_with_counts_over_all_rows(tmp_path: Path) -> None:
    service = _finalized(tmp_path)
    store = service.store
    with store._connection() as con:
        con.execute(
            "INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
            "VALUES ('pub_target', 'rev_t', 'Target', '[]', 2020, 'ready', '{}')"
        )
        con.execute(
            "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
            "VALUES ('l1', 'ref_1', 'pub_target', 'doi', 'auto', 'exact', 'accepted')"
        )
        # Two more citing papers with one judged mention each, so a page of one
        # row hides some linked mentions from the row listing.
        for number in (2, 3):
            pub = f"pub_citer_{number}"
            con.execute(
                "INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                "VALUES (?, ?, ?, '[]', 2021, 'ready', '{}')",
                [pub, f"rev_{number}", f"Citer {number}"],
            )
            con.execute(
                "INSERT INTO bibliography_references(reference_id, publication_id, handle, printed_text, fields, source_units, status, provenance, revision_id) VALUES (?, ?, 'bib_t', NULL, '{}', NULL, 'indexed', '{}', ?)",
                [f"ref_c{number}", pub, f"rev_{number}"],
            )
            con.execute(
                "INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                "VALUES (?, ?, 'pub_target', 'doi', 'auto', 'exact', 'accepted')",
                [f"lc{number}", f"ref_c{number}"],
            )
            con.execute(
                "INSERT INTO citation_occurrences VALUES (?, ?, 'rev_x', '(T)', '[\"L1\"]', 0, 3, NULL, 'resolved', '{}')",
                [f"occ_c{number}", pub],
            )
            con.execute("INSERT INTO occurrence_references VALUES (?, ?, 'bib_t', 'resolved')", [f"occ_c{number}", f"ref_c{number}"])
            con.execute(
                "INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details, purpose, stance, claim, confidence) "
                "VALUES (?, NULL, '{\"text\": \"(T)\", \"source_units\": [\"L1\"]}', NULL, '{}', '{}', 'support', 'neutral', 'Says so.', 'high')",
                [f"occ_c{number}"],
            )
        # Four more mentions of ref_1, so with occ_1 it has five and exceeds the cap.
        for index in range(4):
            occurrence = f"occ_extra_{index}"
            con.execute(
                "INSERT INTO citation_occurrences VALUES (?, 'pub_rev_1', 'rev_1', '(A)', '[\"L1\"]', 0, 3, NULL, 'resolved', '{}')",
                [occurrence],
            )
            con.execute("INSERT INTO occurrence_references VALUES (?, 'ref_1', 'bib_1', 'resolved')", [occurrence])
            con.execute(
                "INSERT INTO citation_contexts(occurrence_id, before_context, current_context, after_context, provenance, details, purpose, stance, claim, confidence) "
                "VALUES (?, NULL, NULL, NULL, '{}', '{}', 'method', 'supporting', 'Again.', 'low')",
                [occurrence],
            )
    paged = service.cited_by("pub_target", limit=1)
    assert paged["total"] == 3 and paged["truncated"] is True
    [first_row] = paged["citing"]
    assert first_row["citing_publication_id"] == "pub_citer_2"
    assert set(first_row["mentions"][0]) == {"occurrence_id", "purpose", "stance"}
    assert "contexts" not in first_row
    # Counts cover every linked citing mention, not only the returned row.
    assert paged["by_purpose"] == {"method": 5, "support": 2}
    assert paged["by_stance"] == {"supporting": 5, "neutral": 2}
    full = service.cited_by("pub_target", include_contexts=True)
    by_pub = {item["citing_publication_id"]: item for item in full["citing"]}
    crowded = by_pub["pub_rev_1"]
    assert crowded["occurrences"] == 5 and crowded["contexts_truncated"] is True
    assert len(crowded["contexts"]) == 3
    assert set(crowded["contexts"][0]) >= {"occurrence_id", "context", "purpose", "stance", "claim", "confidence"}
    assert by_pub["pub_citer_2"]["contexts_truncated"] is False
    assert by_pub["pub_citer_2"]["contexts"][0]["claim"] == "Says so."
    assert full["by_purpose"] == {"method": 5, "support": 2}

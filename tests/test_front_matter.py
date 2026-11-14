"""Authors and affiliations: first-author key fix, front_matter stage, corpus tables."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from fm_helpers import answer_front_matter
from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.config import Settings
from paperclaw_mcp.corpus import CorpusStore, author_rows_from_names, publication_key_row
from paperclaw_mcp.diagnostics import CONFIRMABLE_CODES, ProposalValidationError
from paperclaw_mcp.front_matter import accept_front_matter, front_matter_range, front_matter_scope
from paperclaw_mcp.identifiers import clean_authors, family_key, split_author_name
from paperclaw_mcp.markup import parse_elements
from paperclaw_mcp.migration import backfill_author_layer
from paperclaw_mcp.patch import addressed_view
from paperclaw_mcp.service import ExtractedPdf, IngestService
from test_ingest_recovery import _finish_structured_enrichment


def _addressed(*lines: str) -> str:
    return addressed_view("\n".join(lines) + "\n")


def _accept(lines: list[str], content: str, **kwargs: Any) -> dict[str, Any]:
    return accept_front_matter(_addressed(*lines), content, "rev_x", **kwargs)[1]


def _codes(error: pytest.ExceptionInfo[ProposalValidationError]) -> set[str]:
    return {item.code for item in error.value.diagnostics}


_PAGE = [
    "Title",
    "Jan Hurt 1,2 , Ada Lovelace † , Max Muster *",
    "1 Complexity Science Hub, Vienna",
    "2 University of Example",
    "† Dept. of Math, Elsewhere",
    "* Corresponding author, Berlin",
]
_MARKED = "\n".join(
    [
        "@@ [L2] @@",
        '<pc-author affils="1,2">Jan Hurt</pc-author> 1,2 , <pc-author affils="†">Ada Lovelace</pc-author> † , '
        '<pc-author affils="*">Max Muster</pc-author> *',
        "@@ [L3] @@",
        '1 <pc-affil key="1">Complexity Science Hub, Vienna</pc-affil>',
        "@@ [L4] @@",
        '2 <pc-affil key="2">University of Example</pc-affil>',
        "@@ [L5] @@",
        '† <pc-affil key="†">Dept. of Math, Elsewhere</pc-affil>',
        "@@ [L6] @@",
        '* <pc-affil key="*">Corresponding author, Berlin</pc-affil>',
    ]
)


# --- name helpers and the first-author key ---------------------------------


def test_clean_authors_and_name_parsing() -> None:
    assert clean_authors(["A Smith 1,2 , B Jones 3 & C Lee"]) == ["A Smith", "B Jones", "C Lee"]
    assert clean_authors(["Voss, Elian"]) == ["Voss, Elian"]
    assert split_author_name("Ruhnau, O.") == {"family": "Ruhnau", "given": "O", "initials": "O"}
    assert split_author_name("Jan Hurt") == {"family": "Hurt", "given": "Jan", "initials": "J"}
    assert split_author_name("Hurt J") == {"family": "Hurt", "given": "J", "initials": "J"}
    assert split_author_name("Zoë Müller-Ng")["family"] == "Müller-Ng"
    assert family_key("Müller") == "muller" == family_key("Muller")
    assert family_key("van der Berg") == "berg"


@pytest.mark.parametrize(
    "authors",
    [
        ["A Smith 1,2 , B Jones 3"],
        ["A Smith 1,2", "B Jones 3"],
        ["Smith, A.", "Jones, B."],
        ["A Smith† & B Jones*"],
    ],
)
def test_publication_first_author_key_ignores_affiliation_digits(authors: list[str]) -> None:
    assert publication_key_row("pub", "T", authors, 2020)[3] == "smith"


# --- markers and validation ------------------------------------------------


def test_markers_parse_with_keys_and_symbols() -> None:
    records = _accept(_PAGE, _MARKED)
    assert [a["family_key"] for a in records["authors"]] == ["hurt", "lovelace", "muster"]
    assert [a["affil_keys"] for a in records["authors"]] == [["1", "2"], ["†"], ["*"]]
    assert {a["key"] for a in records["affiliations"]} == {"1", "2", "†", "*"}
    first = records["authors"][0]
    assert (first["printed"], first["given"], first["initials"], first["position"]) == ("Jan Hurt", "Jan", "J", 1)
    assert records["warnings"] == []


def test_unkeyed_single_affiliation_applies_to_all_authors() -> None:
    lines = ["Title", "Jan Hurt, Ada Lovelace", "Complexity Science Hub Vienna, Austria"]
    content = (
        '@@ [L2] @@\n<pc-author>Jan Hurt</pc-author>, <pc-author>Ada Lovelace</pc-author>\n'
        "@@ [L3] @@\n<pc-affil>Complexity Science Hub Vienna, Austria</pc-affil>"
    )
    records = _accept(lines, content)
    assert records["affiliations"][0]["key"] == ""
    assert [a["affil_keys"] for a in records["authors"]] == [[""], [""]]


def test_zero_affiliations_is_fine_and_orcid_email_attach() -> None:
    lines = ["Title", "Jan Hurt 0000-0002-1825-0097 jan@example.org"]
    content = (
        "@@ [L2] @@\n<pc-author>Jan Hurt</pc-author> <pc-orcid>0000-0002-1825-0097</pc-orcid> "
        "<pc-email>jan@example.org</pc-email>"
    )
    records = _accept(lines, content)
    assert records["affiliations"] == []
    assert records["authors"][0]["orcid"] == "0000-0002-1825-0097"
    assert records["authors"][0]["email"] == "jan@example.org"
    assert records["authors"][0]["affil_keys"] == []


def test_orcid_inside_author_attaches_to_it() -> None:
    lines = ["Title", "Jan Hurt 0000-0002-1825-0097"]
    # an orcid inside the author marker: the author's text is then the whole span
    content = "@@ [L2] @@\n<pc-author>Jan Hurt <pc-orcid>0000-0002-1825-0097</pc-orcid></pc-author>"
    records = _accept(lines, content)
    assert records["authors"][0]["orcid"] == "0000-0002-1825-0097"


def test_unknown_affiliation_key_is_rejected_when_strict_and_dropped_otherwise() -> None:
    lines = ["Title", "Jan Hurt 1,3", "1 Hub"]
    content = (
        '@@ [L2] @@\n<pc-author affils="1,3">Jan Hurt</pc-author> 1,3\n'
        '@@ [L3] @@\n1 <pc-affil key="1">Hub</pc-affil>'
    )
    with pytest.raises(ProposalValidationError) as error:
        _accept(lines, content)
    assert _codes(error) == {"unknown_affiliation_key"}
    relaxed = _accept(lines, content, strict=False)
    assert relaxed["authors"][0]["affil_keys"] == ["1"]
    assert [w["code"] for w in relaxed["warnings"]] == ["unknown_affiliation_key"]


def test_several_affiliations_need_keys_and_keys_are_unique() -> None:
    lines = ["Title", "Jan Hurt 1", "Hub", "Other"]
    missing = '@@ [L3] @@\n<pc-affil>Hub</pc-affil>\n@@ [L4] @@\n<pc-affil key="2">Other</pc-affil>'
    result = _accept(lines, '@@ [L2] @@\n<pc-author affils="u1,2">Jan Hurt</pc-author> 1\n' + missing)
    assert [a["key"] for a in result["affiliations"]] == ["u1", "2"]
    assert result["authors"][0]["affil_keys"] == ["u1", "2"]
    duplicate = '@@ [L3] @@\n<pc-affil key="1">Hub</pc-affil>\n@@ [L4] @@\n<pc-affil key="1">Other</pc-affil>'
    with pytest.raises(ProposalValidationError) as error:
        _accept(lines, '@@ [L2] @@\n<pc-author>Jan Hurt</pc-author> 1\n' + duplicate)
    assert "duplicate_affiliation_key" in _codes(error)


def test_text_must_be_exact_source_and_markers_restricted() -> None:
    lines = ["Title", "Jan Hurt"]
    with pytest.raises(ProposalValidationError) as error:
        _accept(lines, "@@ [L2] @@\n<pc-author>Jan Hurtt</pc-author>")
    assert "source_anchor_missing" in _codes(error)
    with pytest.raises(ProposalValidationError) as error:
        _accept(lines, "@@ [L1] @@\n<pc-title>Title</pc-title>")
    assert "marker_not_allowed_in_front_matter" in _codes(error)


def test_no_authors_is_a_confirmable_concern() -> None:
    assert "missing_front_matter_authors" in CONFIRMABLE_CODES
    with pytest.raises(ProposalValidationError) as error:
        _accept(["Title", "Anonymous"], "")
    assert _codes(error) == {"missing_front_matter_authors"}
    waived = _accept(["Title", "Anonymous"], "", waived=frozenset({"missing_front_matter_authors"}))
    assert waived["authors"] == [] and waived["warnings"][0]["confirmed"] is True
    assert _accept(["Title", "Anonymous"], "", strict=False)["authors"] == []


def test_attribute_markers_are_scoped() -> None:
    # the new attributes exist only on their own markers
    with pytest.raises(ProposalValidationError):
        parse_elements(['<pc-affil affils="1">Hub</pc-affil>'])


def test_front_matter_range_skips_abstract_stops_at_body_and_bibliography() -> None:
    text = _addressed(*[f"line {i}" for i in range(1, 31)])
    records = {
        "sections": [
            {"role": "abstract", "source_units": ["L5", "L6"]},
            {"role": "introduction", "source_units": ["L16", "L17"]},
        ],
        "bibliographies": [{"start_unit": "L25"}],
    }
    assert front_matter_range(text, records) == (1, 15)
    assert front_matter_range(text, {"sections": [], "bibliographies": [{"start_unit": "L9"}]}) == (1, 8)
    assert front_matter_range(text, {"sections": [], "bibliographies": []}) == (1, 30)
    assert front_matter_range(text, {"sections": [{"role": "introduction", "source_units": ["L3"]}], "bibliographies": []}) == (1, 12)


def _long_paper(footnote_lines: dict[int, str], total: int = 110) -> str:
    """A 110-line paper: front matter, a body, footnotes at the given lines, references from L100."""
    lines = {
        1: "Title",
        2: "Jan Hurt 1 , Ada Lovelace 2",
        3: "1 Complexity Science Hub, Vienna",
        4: "Introduction",
    }
    for number in range(5, 100):
        lines[number] = f"Body sentence number {number} without cues."
    lines.update(footnote_lines)
    lines[100] = "References"
    for number in range(101, total + 1):
        lines[number] = f"Smith. 2020. Book {number} at the University of Nowhere."
    return _addressed(*[lines[number] for number in range(1, total + 1)])


_SECTIONS = {
    "sections": [
        {"role": "introduction", "source_units": ["L4", "L5"]},
        {"role": "references", "source_units": ["L100", "L101"]},
    ],
    "bibliographies": [{"start_unit": "L100"}],
}


def test_front_matter_scope_offers_footnote_affiliations_beyond_the_front_block() -> None:
    text = _long_paper({89: "2 University of Example", 90: "e-mail: ada@example.org", 150: "3 Far Institute"})
    spans = front_matter_scope(text, _SECTIONS)
    # front block first, then the footnote run at 89-90; line 150 is past the
    # reference list start and is never offered.
    assert spans == [(1, 12), (89, 90)]


def test_front_matter_scope_footnote_at_line_ninety_keys_resolve() -> None:
    footnotes = {90: '2 <pc-affil key="2">University of Example</pc-affil>'}
    text = _long_paper({90: "2 University of Example"})
    assert front_matter_scope(text, _SECTIONS)[1] == (90, 90)
    content = (
        '@@ [L2] @@\n<pc-author affils="1,2">Jan Hurt</pc-author> 1 , '
        '<pc-author affils="2">Ada Lovelace</pc-author> 2\n'
        '@@ [L3] @@\n1 <pc-affil key="1">Complexity Science Hub, Vienna</pc-affil>\n'
        "@@ [L90] @@\n" + footnotes[90]
    )
    records = accept_front_matter(text, content, "rev_x")[1]
    assert {item["key"]: item["source_units"] for item in records["affiliations"]} == {
        "1": ["L3"], "2": ["L90"],
    }
    assert [item["affil_keys"] for item in records["authors"]] == [["1", "2"], ["2"]]
    assert records["warnings"] == []


def test_front_matter_scope_never_offers_reference_list_lines() -> None:
    text = _long_paper({})
    assert front_matter_scope(text, _SECTIONS) == [(1, 12)]


# --- stage in the pipeline -------------------------------------------------

_TEXT = "\n".join(
    [
        "Title",
        "Jan Hurt 1,2 , Ada Lovelace 2",
        "1 Complexity Science Hub, Vienna",
        "2 University of Example",
        "2024",
        "References",
        "Smith. 2020. A Book.",
    ]
) + "\n"
_STRUCTURE = "\n".join(
    [
        "@@ [L1] @@",
        "<pc-title>Title</pc-title>",
        "@@ [L6] @@",
        '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
        "@@ [L7] @@",
        "Smith. 2020. A Book.</pc-bibliography>",
    ]
)
_FRONT = "\n".join(
    [
        "@@ [L2] @@",
        '<pc-author affils="1,2">Jan Hurt</pc-author> 1,2 , <pc-author affils="2">Ada Lovelace</pc-author> 2',
        "@@ [L3] @@",
        '1 <pc-affil key="1">Complexity Science Hub, Vienna</pc-affil>',
        "@@ [L4] @@",
        '2 <pc-affil key="2">University of Example</pc-affil>',
    ]
)


def _service(tmp_path: Path, text: str = _TEXT) -> IngestService:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=text, page_count=1, extractor="fixture", extractor_version="1"
    )
    return service


def _to_bibliography(service: IngestService) -> dict[str, Any]:
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    task = service.get_task(structure_id)
    assert service.submit_task(structure_id, _STRUCTURE, task["claim_token"])["outcome"] == "accepted"
    ready = service.ready_tasks()
    bibliography = next(t for t in ready if t["stage"] == "bibliography")
    task = service.get_task(bibliography["task_id"])
    assert service.submit_task(
        bibliography["task_id"], '@@ [L7] @@\n<pc-bib id="b">Smith. 2020. A Book.</pc-bib>', task["claim_token"]
    )["outcome"] == "continue"
    task = service.get_task(bibliography["task_id"])
    assert service.submit_task(bibliography["task_id"], "", task["claim_token"])["outcome"] == "accepted"
    return run


def _tasks(service: IngestService) -> dict[str, tuple[Any, ...]]:
    with service._database() as database:
        return {
            row[0]: row[1:]
            for row in database.execute(
                "SELECT stage, state, dependency_task_id, scope_start, scope_end, input_artifact, output_artifact, task_id FROM tasks"
            ).fetchall()
        }


def test_stage_is_created_with_structure_dependency_and_front_range(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = service.ingest()
    structure_id = run["ready_tasks"][0]["task_id"]
    assert "front_matter" not in _tasks(service)
    task = service.get_task(structure_id)
    service.submit_task(structure_id, _STRUCTURE, task["claim_token"])
    tasks = _tasks(service)
    state, dependency, start, end, source, output, _ = tasks["front_matter"]
    assert (state, dependency, start, end) == ("pending", structure_id, 1, 5)
    assert (source, output) == ("normalized.txt", "normalized.front_matter.txt")
    ready = service.ready_tasks()
    assert {t["stage"] for t in ready} == {"bibliography", "front_matter"}
    assert ready[-1]["stage"] == "front_matter"  # never ahead of the gating tasks
    claimed = service.get_task(next(t["task_id"] for t in ready if t["stage"] == "front_matter"))
    assert claimed["response_format"] == "anchored_pc_markup_fragments"
    assert claimed["source"]["allowed_ranges"] == [{"start_line": 1, "end_line": 5}]
    assert "pc-affil" in claimed["instructions"] and "Ending the task" in claimed["instructions"]
    out_of_scope = service.submit_task(
        claimed["task_id"], "@@ [L6] @@\n<pc-author>References</pc-author>", claimed["claim_token"]
    )
    assert out_of_scope["outcome"] == "retry_required"


def test_revision_completes_only_after_front_matter_and_finalize_writes_tables(tmp_path: Path) -> None:
    service = _service(tmp_path)
    run = _to_bibliography(service)
    revision_id = run["imported"][0]["revision_id"]
    front_id = next(t["task_id"] for t in service.ready_tasks() if t["stage"] == "front_matter")
    held = service.get_task(front_id)  # claimed: not offered while the rest is driven

    # citations (none) and enrichment are answered; the revision must still wait
    for info in [t for t in service.ready_tasks() if t["stage"] == "citations"]:
        task = service.get_task(info["task_id"])
        assert service.submit_task(info["task_id"], "", task["claim_token"])["outcome"] == "accepted"
    _finish_structured_enrichment(service)
    status = service.ingest_status(run["run_id"])
    assert status["state"] != "completed"
    assert not service.store.revision_path(revision_id, "manifest.json").is_file()

    result = service.submit_task(front_id, _FRONT, held["claim_token"])
    assert result["outcome"] == "accepted" and result["artifact"] == "front_matter.records.json"
    assert service.ingest_status(run["run_id"])["state"] == "completed"
    manifest = json.loads(service.store.read_text(revision_id, "manifest.json"))
    assert manifest["stages"]["front_matter"] == "accepted" and "front_matter" in manifest["artifacts"]
    records = json.loads(service.store.read_text(revision_id, "front_matter.records.json"))
    assert [a["family_key"] for a in records["authors"]] == ["hurt", "lovelace"]

    service.finalize_revision(revision_id)
    with service._corpus()._read_connection() as con:
        authors = con.execute(
            "SELECT position, printed_name, family_key, given, initials, affil_keys FROM publication_authors ORDER BY position"
        ).fetchall()
        affiliations = con.execute(
            "SELECT affil_key, printed_text, norm_key FROM publication_affiliations ORDER BY affil_key"
        ).fetchall()
        first_author = con.execute("SELECT first_author FROM publication_keys").fetchone()[0]
        joined = con.execute(
            """SELECT a.printed_name, f.printed_text FROM publication_authors a
               JOIN publication_affiliations f ON f.publication_id = a.publication_id
                AND list_contains(from_json(a.affil_keys, '["VARCHAR"]'), f.affil_key)
               ORDER BY a.position, f.affil_key"""
        ).fetchall()
    assert authors[0][:5] == (1, "Jan Hurt", "hurt", "Jan", "J") and json.loads(authors[0][5]) == ["1", "2"]
    assert [r[0] for r in authors] == [1, 2]
    assert affiliations == [
        ("1", "Complexity Science Hub, Vienna", "complexity science hub vienna"),
        ("2", "University of Example", "university of example"),
    ]
    assert first_author == "hurt"
    assert joined == [
        ("Jan Hurt", "Complexity Science Hub, Vienna"),
        ("Jan Hurt", "University of Example"),
        ("Ada Lovelace", "University of Example"),
    ]


def test_finalize_without_front_matter_artifact_falls_back_to_cleaned_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = _service(tmp_path)
    # A revision finished before the stage existed: no task, no artifact.
    monkeypatch.setattr(service, "_create_front_matter_task", lambda *args, **kwargs: None)
    run = _to_bibliography(service)
    revision_id = run["imported"][0]["revision_id"]
    assert "front_matter" not in _tasks(service)
    for info in service.ready_tasks():
        if info["stage"] == "citations":
            task = service.get_task(info["task_id"])
            service.submit_task(info["task_id"], "", task["claim_token"])
    _finish_structured_enrichment(service)
    assert service.ingest_status(run["run_id"])["state"] == "completed"
    manifest = json.loads(service.store.read_text(revision_id, "manifest.json"))
    assert "front_matter" not in manifest["stages"]
    # structure recorded one digit-marked author line
    records_path = service.store.revision_path(revision_id, "structure.records.json")
    records = json.loads(records_path.read_text(encoding="utf-8"))
    records["metadata"]["authors"] = ["Jan Hurt 1,2 , Ada Lovelace 2"]
    records_path.write_text(json.dumps(records), encoding="utf-8")
    service.finalize_revision(revision_id)
    with service._corpus()._read_connection() as con:
        rows = con.execute("SELECT printed_name, family_key FROM publication_authors ORDER BY position").fetchall()
        affiliations = con.execute("SELECT COUNT(*) FROM publication_affiliations").fetchone()[0]
        first_author = con.execute("SELECT first_author FROM publication_keys").fetchone()[0]
    assert rows == [("Jan Hurt", "hurt"), ("Ada Lovelace", "lovelace")]
    assert affiliations == 0 and first_author == "hurt"


def test_confirmed_zero_authors_completes_and_falls_back(tmp_path: Path) -> None:
    service = _service(tmp_path)
    _to_bibliography(service)
    front_id = next(t["task_id"] for t in service.ready_tasks() if t["stage"] == "front_matter")
    first = service.get_task(front_id)
    rejected = service.submit_task(front_id, "", first["claim_token"])
    assert rejected["outcome"] == "retry_required" and rejected["confirmable"] is True
    again = service.get_task(front_id)
    accepted = service.submit_task(front_id, "", again["claim_token"], confirm=True)
    assert accepted["outcome"] == "accepted_with_warnings"


# --- backfill --------------------------------------------------------------


def _v2_corpus(path: Path) -> None:
    con = duckdb.connect(str(path))
    try:
        con.execute(corpus_module._SCHEMA_V1)
        con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp)")
        for statement in corpus_module._SCHEMA_V2:
            con.execute(statement)
        con.execute("INSERT INTO corpus_schema VALUES (2, current_timestamp)")
        for pid, authors in (("legacy_pub_a", ["A Smith 1,2 , B Jones 3"]), ("legacy_pub_b", ["Ruhnau, O.", "Qvist, S."])):
            con.execute(
                "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest, created_at, finalized_at) VALUES (?, ?, 'T', CAST(? AS JSON), 2020, 'legacy_stub', '{}', current_timestamp, current_timestamp)",
                [pid, "legacy:" + pid, json.dumps(authors)],
            )
        # keys as the old code computed them: the digit from the raw string
        con.execute("INSERT INTO publication_keys VALUES ('legacy_pub_a', 't', 't', '1', 2020)")
        con.execute("INSERT INTO publication_keys VALUES ('legacy_pub_b', 't', 't', 'ruhnau', 2020)")
    finally:
        con.close()


def test_backfill_dry_run_then_apply(tmp_path: Path) -> None:
    path = tmp_path / "c.duckdb"
    _v2_corpus(path)
    before = path.read_bytes()
    report = backfill_author_layer(path, apply=False)
    assert path.read_bytes() == before  # read-only
    assert report["apply"] is False and report["schema_version"] == 2
    assert report["first_author_keys"]["to_fix"] == 1
    assert report["first_author_keys"]["examples"] == [{"publication_id": "legacy_pub_a", "new": "smith", "old": "1"}]
    assert report["publication_authors"] == {"publications_to_fill": 2, "rows": 4}

    applied = backfill_author_layer(path, apply=True)
    assert applied["first_author_keys"]["fixed"] == 1
    assert applied["publication_authors"]["rows"] == 4
    with CorpusStore(path)._read_connection() as con:
        assert con.execute("SELECT first_author FROM publication_keys WHERE publication_id = 'legacy_pub_a'").fetchone() == ("smith",)
        assert con.execute(
            "SELECT printed_name, family_key FROM publication_authors WHERE publication_id = 'legacy_pub_a' ORDER BY position"
        ).fetchall() == [("A Smith", "smith"), ("B Jones", "jones")]
        assert con.execute("SELECT COUNT(*) FROM publication_affiliations").fetchone()[0] == 0
    again = backfill_author_layer(path, apply=False)
    assert again["first_author_keys"]["to_fix"] == 0 and again["publication_authors"]["rows"] == 0


def test_author_rows_from_names_positions() -> None:
    rows = author_rows_from_names("pub", ["Voss, Elian", "Ilyas, Maren"])
    assert [(r[1], r[2], r[3]) for r in rows] == [(1, "Voss, Elian", "voss"), (2, "Ilyas, Maren", "ilyas")]


def test_forward_blocking_finds_digit_marked_author_after_backfill(tmp_path: Path) -> None:
    from paperclaw_mcp.matching import fetch_corpus_targets

    path = tmp_path / "c.duckdb"
    _v2_corpus(path)
    probe = [{"reference_id": "r", "title": "Unrelated words", "authors": ["Smith, A."], "year": 2020}]
    backfill_author_layer(path, apply=True)
    with CorpusStore(path)._read_connection() as con:
        targets = fetch_corpus_targets(con, probe)
    assert [t["target_id"] for t in targets] == ["legacy_pub_a"]
    assert targets[0]["authors"] == ["A Smith", "B Jones"]


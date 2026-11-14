from __future__ import annotations

import json
from pathlib import Path

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService


def _service(tmp_path: Path, text: str) -> IngestService:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=text,
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )
    return service


def _submit(service: IngestService, task_id: str, content: str) -> dict:
    task = service.get_task(task_id)
    return service.submit_task(task_id, content, task["claim_token"])


def _structure_records(service: IngestService, revision_id: str) -> dict:
    return json.loads(
        service.store.read_text(revision_id, "structure.records.json")
    )


def test_reference_list_heading_wording_is_not_checked(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        "Title\nIntroduction\nBody text.\nFurther reading\n"
        "Smith, A. 2020. A Book.\n",
    )
    run = service.ingest()
    ready = service.ingest_status(run["run_id"], verbose=True)["ready_tasks"][0]
    result = _submit(
        service,
        ready["task_id"],
        "\n".join(
            [
                "@@ [L1] @@",
                "<pc-title>Title</pc-title>",
                "@@ [L2] @@",
                "<pc-heading>Introduction</pc-heading>",
                "@@ [L4] @@",
                '<pc-bibliography type="author_year">'
                "<pc-heading>Further reading</pc-heading>",
                "@@ [L5] @@",
                "Smith, A. 2020. A Book.</pc-bibliography>",
            ]
        ),
    )

    assert result["outcome"] == "accepted"
    records = _structure_records(service, ready["revision_id"])
    assert records["warnings"] == []
    assert records["bibliographies"][0]["heading"] == "Further reading"
    assert records["bibliographies"][0]["content_start"] == "L5"
    assert [section["role"] for section in records["sections"] if section["role"] != "front_matter"] == [
        "introduction",
        "bibliography",
    ]
    bibliography = service.get_task(service.ready_tasks()[0]["task_id"])
    assert bibliography["source"]["allowed_ranges"] == [
        {"start_line": 5, "end_line": 5}
    ]


def test_reference_list_without_heading_is_accepted(
    tmp_path: Path,
) -> None:
    service = _service(
        tmp_path,
        "Title\nIntro\nBody text.\nSmith, A. 2020. A Book.\n",
    )
    run = service.ingest()
    ready = service.ingest_status(run["run_id"], verbose=True)["ready_tasks"][0]
    result = _submit(
        service,
        ready["task_id"],
        "\n".join(
            [
                "@@ [L1] @@",
                "<pc-title>Title</pc-title>",
                "@@ [L2] @@",
                "<pc-heading>Intro</pc-heading>",
                "@@ [L4] @@",
                '<pc-bibliography type="author_year">'
                "Smith, A. 2020. A Book.</pc-bibliography>",
            ]
        ),
    )

    assert result["outcome"] == "accepted"
    records = _structure_records(service, ready["revision_id"])
    assert records["warnings"] == []
    region = records["bibliographies"][0]
    assert region["heading"] is None
    assert region["heading_unit"] is None
    assert region["start_unit"] == region["content_start"] == "L4"
    # The preceding section no longer swallows the reference list.
    assert [x for x in records["sections"] if x["role"] != "front_matter"][0]["source_units"] == ["L2", "L3"]


def test_several_reference_lists_flow_through_the_pipeline(
    tmp_path: Path,
) -> None:
    service = _service(
        tmp_path,
        "\n".join(
            [
                "Title",
                "Chapter one",
                "Body cites [1].",
                "Notes",
                "[1] Smith. 2020. A Book.",
                "Chapter two",
                "Body cites [1] again.",
                "Literature",
                "[1] Brown. 2018. Other Book.",
                "[2] Jones. 2019. Paper.",
            ]
        )
        + "\n",
    )
    run = service.ingest()
    ready = service.ingest_status(run["run_id"], verbose=True)["ready_tasks"][0]
    revision_id = ready["revision_id"]
    result = _submit(
        service,
        ready["task_id"],
        "\n".join(
            [
                "@@ [L1] @@",
                "<pc-title>Title</pc-title>",
                "@@ [L2] @@",
                "<pc-heading>Chapter one</pc-heading>",
                "@@ [L4] @@",
                '<pc-bibliography type="numeric"><pc-heading>Notes</pc-heading>',
                "@@ [L5] @@",
                "[1] Smith. 2020. A Book.</pc-bibliography>",
                "@@ [L6] @@",
                "<pc-heading>Chapter two</pc-heading>",
                "@@ [L8] @@",
                '<pc-bibliography type="numeric">'
                "<pc-heading>Literature</pc-heading>",
                "@@ [L10] @@",
                "[2] Jones. 2019. Paper.</pc-bibliography>",
            ]
        ),
    )
    assert result["outcome"] == "accepted"
    records = _structure_records(service, revision_id)
    assert [region["region_id"] for region in records["bibliographies"]] == [
        f"bibreg_{revision_id}_1",
        f"bibreg_{revision_id}_2",
    ]
    assert [section["role"] for section in records["sections"] if section["role"] != "front_matter"][1::2] == [
        "bibliography",
        "bibliography",
    ]
    assert [x for x in records["sections"] if x["role"] != "front_matter"][0]["source_units"] == ["L2", "L3"]
    assert [x for x in records["sections"] if x["role"] != "front_matter"][2]["source_units"] == ["L6", "L7"]

    bibliography_id = service.ready_tasks()[0]["task_id"]
    bibliography = service.get_task(bibliography_id)
    assert bibliography["source"]["allowed_ranges"] == [
        {"start_line": 5, "end_line": 5},
        {"start_line": 9, "end_line": 10},
    ]
    indexed = service.submit_task(
        bibliography_id,
        "\n".join(
            [
                "@@ [L5] @@",
                '<pc-bib id="a">[1] Smith. 2020. A Book.</pc-bib>',
                "@@ [L9] @@",
                '<pc-bib id="b">[1] Brown. 2018. Other Book.</pc-bib>',
                "@@ [L10] @@",
                '<pc-bib id="c">[2] Jones. 2019. Paper.</pc-bib>',
            ]
        ),
        bibliography["claim_token"],
    )
    assert indexed["outcome"] == "continue"
    assert _submit(service, bibliography_id, "")["outcome"] == "accepted"

    catalogs = []
    ranges = []
    for task in service.ready_tasks():
        if task["stage"] != "citations":
            continue
        citation = service.get_task(task["task_id"])
        ranges.extend(citation["source"]["allowed_ranges"])
        catalogs.append(citation["bibliography"])
    assert sorted(ranges, key=lambda item: item["start_line"]) == [
        {"start_line": 1, "end_line": 3},
        {"start_line": 6, "end_line": 7},
    ]
    catalog = catalogs[0]
    assert catalog["type"] == "numeric"
    assert catalog["references"] == [
        {
            "id": "bib_1",
            "printed_text": "[1] Smith. 2020. A Book.",
            "region_id": f"bibreg_{revision_id}_1",
        },
        {
            "id": "bib_1_2",
            "printed_text": "[1] Brown. 2018. Other Book.",
            "region_id": f"bibreg_{revision_id}_2",
        },
        {
            "id": "bib_2",
            "printed_text": "[2] Jones. 2019. Paper.",
            "region_id": f"bibreg_{revision_id}_2",
        },
    ]
    assert catalog["regions"] == [
        {
            "region_id": f"bibreg_{revision_id}_1",
            "heading": "Notes",
            "start_line": 4,
            "end_line": 5,
        },
        {
            "region_id": f"bibreg_{revision_id}_2",
            "heading": "Literature",
            "start_line": 8,
            "end_line": 10,
        },
    ]


def test_reference_lists_are_typed_per_region(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        "Title\nNotes\n[1] Smith. 2020. A Book.\n"
        "References\nBrown, B. 2018. Other Book.\n",
    )
    run = service.ingest()
    ready = service.ingest_status(run["run_id"], verbose=True)["ready_tasks"][0]
    assert _submit(
        service,
        ready["task_id"],
        "\n".join(
            [
                "@@ [L1] @@",
                "<pc-title>Title</pc-title>",
                "@@ [L2] @@",
                '<pc-bibliography type="numeric"><pc-heading>Notes</pc-heading>',
                "@@ [L3] @@",
                "[1] Smith. 2020. A Book.</pc-bibliography>",
                "@@ [L4] @@",
                '<pc-bibliography type="author_year">'
                "<pc-heading>References</pc-heading>",
                "@@ [L5] @@",
                "Brown, B. 2018. Other Book.</pc-bibliography>",
            ]
        ),
    )["outcome"] == "accepted"

    bibliography_id = service.ready_tasks()[0]["task_id"]
    assert _submit(
        service,
        bibliography_id,
        "\n".join(
            [
                "@@ [L3] @@",
                '<pc-bib id="a">[1] Smith. 2020. A Book.</pc-bib>',
                "@@ [L5] @@",
                '<pc-bib id="b">Brown, B. 2018. Other Book.</pc-bib>',
            ]
        ),
    )["outcome"] == "continue"
    indexed = json.loads(
        service.store.read_text(
            ready["revision_id"], "bibliography.indexed.records.json"
        )
    )
    revision_id = ready["revision_id"]
    assert indexed["bibliography_type"]["resolved"] == "mixed"
    assert indexed["bibliography_type"]["regions"] == {
        f"bibreg_{revision_id}_1": "numeric",
        f"bibreg_{revision_id}_2": "author_year",
    }
    assert [reference["handle"] for reference in indexed["references"]] == [
        "bib_1",
        "bib_brown_2018",
    ]

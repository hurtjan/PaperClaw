from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService

FIXTURES = Path(__file__).parent / "fixtures" / "synthetic_docs"
DOC_IDS = sorted(path.stem for path in FIXTURES.glob("*.txt"))


def _expected_normalized(text: str) -> str:
    """Mirror the documented normalization rules: LF endings, per-line trailing
    whitespace stripped, exactly one trailing newline, sequential [L#] address."""
    unified = text.replace("\r\n", "\n").replace("\r", "\n")
    stripped = "\n".join(line.rstrip() for line in unified.split("\n"))
    body = stripped.rstrip("\n")
    if not body:
        return ""
    return "".join(
        f"[L{index}] {line}\n" for index, line in enumerate(body.split("\n"), 1)
    )


@pytest.mark.parametrize("doc_id", DOC_IDS)
def test_ingest_synthetic_doc_intake(tmp_path: Path, doc_id: str) -> None:
    body = (FIXTURES / f"{doc_id}.txt").read_text(encoding="utf-8")

    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"fixture")
    service._extract_pdf = lambda _: ExtractedPdf(  # type: ignore[method-assign]
        text=body,
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )

    run = service.ingest()

    assert run["state"] == "runnable"
    assert run["scan_complete"] is True
    assert len(run["imported"]) == 1
    revision_id = run["imported"][0]["revision_id"]
    artifacts = service.settings.artifacts / revision_id

    assert (artifacts / "source.pdf").read_bytes() == b"fixture"
    raw = artifacts / "raw.txt"
    normalized = artifacts / "normalized.txt"
    assert raw.is_file()
    assert normalized.is_file()

    # raw.txt is the extracted text verbatim.
    assert raw.read_text(encoding="utf-8") == body

    # normalized.txt carries sequential [L#] addressing and follows the
    # normalization rules (LF only, stripped trailing whitespace, one newline).
    normalized_text = normalized.read_text(encoding="utf-8")
    assert normalized_text == _expected_normalized(body)
    assert "\r" not in normalized_text
    assert normalized_text.endswith("\n")
    assert not normalized_text.endswith("\n\n")
    addressed = normalized_text.splitlines()
    assert addressed
    for index, line in enumerate(addressed, 1):
        prefix = f"[L{index}] "
        assert line.startswith(prefix)
        # Content carries no trailing whitespace (blank source lines address to
        # just the "[L#] " separator).
        assert line[len(prefix) :] == line[len(prefix) :].rstrip()

    structure_tasks = [task for task in run["tasks"] if task["stage"] == "structure"]
    assert len(structure_tasks) == 1
    assert structure_tasks[0]["state"] == "pending"
    assert structure_tasks[0]["phase"] == "main"
    assert [task for task in run["ready_tasks"] if task["stage"] == "structure"]

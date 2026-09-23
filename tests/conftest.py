from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService


@pytest.fixture
def ingest_service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> IngestService:
    service = IngestService(Settings(tmp_path))
    (service.settings.inbox / "paper.pdf").write_bytes(b"temporary lifecycle test source")
    monkeypatch.setattr(
        service,
        "_extract_pdf",
        lambda content: ExtractedPdf(
            text="Title\nAda Author\n2024\nSee Smith (2020).\nReferences\nSmith. 2020. A Book.\n",
            page_count=1,
            extractor="fixture",
            extractor_version="1",
        ),
    )
    return service

from collections.abc import Iterator
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import ExtractedPdf, IngestService


@pytest.fixture(autouse=True, scope="session")
def _offers_do_not_hide_tasks() -> Iterator[None]:
    """Most tests poll the ready list repeatedly; disable offer suppression.

    Tests of the once-only hand-out (tests/test_task_offers.py and the compact
    snapshot tests) set ``service.offer_seconds`` explicitly.
    """
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PAPERCLAW_OFFER_SECONDS", "0")
        yield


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


@pytest.fixture(autouse=True)
def _isolate_paperclaw_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # A session started on a live root exports these, and helpers such as
    # tests/test_legacy_rerun.py `_corpus` would then write into that real root.
    for name in (
        "PAPERCLAW_PROJECT_ROOT",
        "PAPERCLAW_CORPUS_DATABASE",
        "PAPERCLAW_SEARCH_DATABASE",
        "PAPERCLAW_OVERFLOW_DIR",
    ):
        monkeypatch.delenv(name, raising=False)

from pathlib import Path

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService


def test_services_do_not_hold_a_duckdb_connection_between_requests(tmp_path: Path) -> None:
    settings = Settings(tmp_path)
    first = IngestService(settings)
    second = IngestService(settings)

    assert first.ready_tasks() == []
    assert second.ready_tasks() == []

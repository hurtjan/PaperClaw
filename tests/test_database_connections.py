from pathlib import Path

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService


def test_services_do_not_hold_a_duckdb_connection_between_requests(tmp_path: Path) -> None:
    settings = Settings(tmp_path)
    first = IngestService(settings)
    second = IngestService(settings)

    assert first.ready_tasks() == []
    assert second.ready_tasks() == []


def test_schema_and_migrations_run_once_per_process_per_file(
    tmp_path: Path, monkeypatch
) -> None:
    from paperclaw_mcp import database

    calls = []
    real = database._migrate
    monkeypatch.setattr(database, "_migrate", lambda c: (calls.append(1), real(c))[1])
    settings = Settings(tmp_path)
    service = IngestService(settings)
    for _ in range(3):
        service.ready_tasks()
    assert len(calls) == 1
    # A file that was deleted is prepared again.
    settings.database.unlink()
    service.ready_tasks()
    assert len(calls) == 2

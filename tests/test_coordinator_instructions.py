import re
from pathlib import Path

from paperclaw_mcp import service as service_module
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

ROOT = Path(__file__).resolve().parents[1]


def _section(name: str) -> str:
    return service_module._coordinator_section(name)


def test_ingest_returns_full_protocol_and_resume_matches(ingest_service: IngestService) -> None:
    run = ingest_service.ingest()
    text = run["coordinator_instructions"]
    assert text == (ROOT / "src/paperclaw_mcp/prompts/coordinator.md").read_text(encoding="utf-8")
    for name in service_module._coordinator_sections():
        assert f"## {name}\n" in text
    for host in ("Claude Code", "Codex", "oh-my-pi"):
        assert f"### {host}\n" in text
    assert ingest_service.ingest_resume(run["run_id"], instructions=True)["coordinator_instructions"] == text
    assert "coordinator_instructions" not in ingest_service.ingest_continue(run["run_id"], [])
    assert "coordinator_instructions" not in ingest_service.ingest_status(run["run_id"])


def test_next_instruction_is_the_action_section(ingest_service: IngestService) -> None:
    run = ingest_service.ingest()
    assert run["state"] == "runnable"
    assert run["next"]["action"] == "delegate_ready_tasks"
    assert run["next"]["instruction"] == _section("delegate_ready_tasks")
    task_id = run["ready_tasks"][0]["task_id"]
    ingest_service.get_task(task_id)
    waiting = ingest_service.ingest_continue(run["run_id"], [])
    assert waiting["state"] == "waiting"
    assert waiting["next"]["action"] == "wait_for_workers"
    assert waiting["next"]["instruction"] == _section("wait_for_workers")


def test_completed_and_overview_instructions(tmp_path: Path) -> None:
    service = IngestService(Settings(tmp_path))
    run = service.ingest()
    assert run["next"]["instruction"] == _section("report_completed")
    assert run["next"]["terminal_meaning"] == _section("terminal_empty")
    overview = service.ingest_status()
    assert overview["next"]["instruction"] == _section("ingest_new_work")


def test_every_emitted_next_action_has_a_section() -> None:
    source = (ROOT / "src/paperclaw_mcp/service.py").read_text(encoding="utf-8")
    body = source[source.index("action = \"delegate_ready_tasks\""):]
    body = body[: body.index("worker_rows = ")]
    actions = set(re.findall(r'"([a-z_]+)"', body))
    emitted = {
        "delegate_ready_tasks",
        "wait_for_workers",
        "report_completed",
        "repair_worker_capability",
        "resume_run",
        "operator_intervention",
        "select_run_to_resume",
        "ingest_new_work",
        "wait_for_import",
    }
    assert emitted <= set(service_module._coordinator_sections())
    assert {a for a in actions if a in emitted} == emitted - {
        "select_run_to_resume",
        "ingest_new_work",
    }
    for name in ("worker_outcomes", "dispatch", "isolation", "resume", "restart", "host_dispatch"):
        assert name in service_module._coordinator_sections()

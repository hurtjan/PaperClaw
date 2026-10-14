import json
from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService


def test_run_debug_survives_restart_and_correlates_worker_calls(ingest_service: IngestService) -> None:
    run = ingest_service.ingest(debug=True)
    task_id = run["ready_tasks"][0]["task_id"]
    instruction = run["ready_tasks"][0]["worker_instruction"]
    assert instruction == (
        "You are a PaperClaw task agent. For run ID "
        f"{run['run_id']}, pull assigned task ID {task_id} with get_task and execute "
        "that task. Do nothing else."
    )
    global_ready = next(item for item in ingest_service.ready_tasks() if item["task_id"] == task_id)
    assert global_ready["worker_instruction"] == instruction
    restarted = IngestService(ingest_service.settings)
    task = restarted.get_task(task_id)
    result = restarted.read_task_lines(task_id, 1, 2, task["claim_token"])
    assert result["start_line"] == 1
    assert result["end_line"] == 2

    trace = ingest_service.settings.run_debug_trace(run["run_id"]).read_text()
    events = [json.loads(line) for line in trace.splitlines()]
    requests = {event["request_id"]: event for event in events if event["event"] == "tool.request"}
    results = {event["request_id"]: event for event in events if event["event"] == "tool.result"}
    assert {"ingest", "get_task", "read_task_lines"} <= {
        event["payload"]["tool"] for event in requests.values()
    }
    for request_id, request in requests.items():
        assert request["run_id"] == run["run_id"]
        response = results[request_id]
        assert response["run_id"] == run["run_id"]
        assert response["payload"]["tool"] == request["payload"]["tool"]
    read_request = next(event for event in requests.values() if event["payload"]["tool"] == "read_task_lines")
    assert read_request["payload"]["arguments"]["task_id"] == task_id
    assert results[read_request["request_id"]]["payload"]["result"]["paper_text"] == result["paper_text"]
    assert task["claim_token"] not in trace


def test_run_debug_records_exception_with_matching_request(
    ingest_service: IngestService, monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = ingest_service.ingest(debug=True)
    task_id = run["ready_tasks"][0]["task_id"]

    def unavailable_artifact(revision_id: str, artifact: str) -> str:
        raise OSError("injected artifact read failure")

    monkeypatch.setattr(ingest_service.store, "read_text", unavailable_artifact)
    with pytest.raises(OSError):
        ingest_service.get_task(task_id)

    events = [json.loads(line) for line in ingest_service.settings.run_debug_trace(run["run_id"]).read_text().splitlines()]
    request = next(event for event in events if event["event"] == "tool.request" and event["payload"]["tool"] == "get_task")
    error = next(event for event in events if event["event"] == "tool.error" and event["request_id"] == request["request_id"])
    assert error["run_id"] == request["run_id"] == run["run_id"]
    assert error["payload"]["tool"] == "get_task"
    assert "injected artifact read failure" in json.dumps(error["payload"]["error"])
    assert not any(event["event"] == "tool.result" and event["request_id"] == request["request_id"] for event in events)


def test_debug_disabled_run_does_not_write_trace(ingest_service: IngestService) -> None:
    run = ingest_service.ingest(debug=False)
    task_id = run["ready_tasks"][0]["task_id"]
    IngestService(ingest_service.settings).get_task(task_id)
    assert not ingest_service.settings.run_debug_trace(run["run_id"]).exists()


def test_process_debug_still_records_unassociated_calls(tmp_path: Path) -> None:
    settings = Settings(tmp_path, debug=True)
    service = IngestService(settings)
    assert service.get_task("t_missing")["error"] == "task_unavailable"

    events = [json.loads(line) for line in settings.debug_trace.read_text().splitlines()]
    request = next(event for event in events if event["event"] == "tool.request" and event["payload"]["tool"] == "get_task")
    result = next(event for event in events if event["event"] == "tool.result" and event["request_id"] == request["request_id"])
    assert request["payload"]["arguments"]["task_id"] == "t_missing"
    assert result["payload"]["result"]["error"] == "task_unavailable"


def test_host_events_are_explicit_run_correlated_and_redact_nested_tokens(ingest_service: IngestService) -> None:
    run = ingest_service.ingest(debug=True)
    task_id = run["ready_tasks"][0]["task_id"]
    claim = ingest_service.get_task(task_id)
    restarted = IngestService(ingest_service.settings)
    payload = {
        "task_id": task_id,
        "worker_id": "worker-1",
        "message": "worker interrupted",
        "details": [{"claim_token": claim["claim_token"]}],
    }
    recorded = restarted.record_run_event(run["run_id"], "worker_interrupted", payload)
    assert recorded["recorded"] is True

    trace = ingest_service.settings.run_debug_trace(run["run_id"]).read_text()
    events = [json.loads(line) for line in trace.splitlines()]
    host_events = [event for event in events if event["event"].startswith("host.")]
    assert len(host_events) == 1
    event = host_events[0]
    assert event["event"] == "host.worker_interrupted"
    assert event["run_id"] == run["run_id"]
    assert event["payload"]["task_id"] == task_id
    assert event["payload"]["worker_id"] == "worker-1"
    assert event["payload"]["message"] == payload["message"]
    assert claim["claim_token"] not in trace
    assert restarted.ingest_status(run["run_id"])["state"] == "waiting"

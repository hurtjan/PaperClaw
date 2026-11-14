"""Server-side, per-run isolation waiver: only for prepared synthetic roots."""

from __future__ import annotations

from datetime import datetime
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

from paperclaw_mcp import database
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService, ValidationError
from paperclaw_mcp.synthetic import (
    SYNTHETIC_FIXTURE_SHA256,
    SYNTHETIC_ROOT_KIND,
    SYNTHETIC_ROOT_MARKER,
    load_synthetic_root_marker,
    synthetic_inbox_violation,
)

ROOT_REPO = Path(__file__).resolve().parents[1]
FIXTURE = ROOT_REPO / "fixtures" / "live_ingestion_e2e" / "source.md"
FIXTURE_INBOX_NAME = "lantern-network-synthetic.md"
INBOX_REJECTION = "isolation_waiver is only allowed while the inbox holds only"
SOURCE_TEXT = "Title\nAda Author\n2024\nSee Smith (2020).\nReferences\nSmith. 2020. A Book.\n"
WAIVER_SENTENCE = (
    "This run is authorized to proceed despite broader host tool visibility; "
    "use only get_task, read_task_lines, submit_task and renew_task_lease, "
    "and only this task."
)
PRE_CHANGE_PREFLIGHT = (
    "Inspect the effective runtime profile/tool grants before dispatch. If isolation "
    "is unsupported or any required tool is missing, report capability_unavailable "
    "via ingest_continue; never substitute an unrestricted worker or read evidence "
    "in the coordinator."
)
PRE_CHANGE_RUNNABLE = (
    "Verify the named worker profile exists and its effective runtime tool surface "
    "is task-only. Dispatch each ready task once to its returned worker_agent, "
    "passing only that ready_tasks entry's worker_instruction string. Collect host "
    "outcomes and call ingest_continue."
)


def legacy_instruction(run_id: str, task_id: str) -> str:
    return (
        "You are a PaperClaw task agent. For run ID "
        f"{run_id}, pull assigned task ID {task_id} with get_task and execute "
        "that task. Do nothing else."
    )


def write_marker(root: Path, **overrides: object) -> None:
    """Write a marker naming the canonical fixture (what the prepare script writes)."""
    marker = {
        "kind": SYNTHETIC_ROOT_KIND,
        "fixture_sha256": SYNTHETIC_FIXTURE_SHA256,
        "created_at": "2026-01-01T00:00:00+00:00",
    }
    marker.update(overrides)
    (root / SYNTHETIC_ROOT_MARKER).write_text(json.dumps(marker), encoding="utf-8")


def make_service(tmp_path: Path, *, marker: bool, debug: bool = False) -> IngestService:
    """A root holding a real-looking paper, or, with ``marker``, a genuine
    synthetic root: valid marker plus the canonical fixture as the whole inbox."""
    root = tmp_path / "root"
    service = IngestService(Settings(root, debug=debug))
    if marker:
        (service.settings.inbox / FIXTURE_INBOX_NAME).write_bytes(FIXTURE.read_bytes())
        write_marker(root)
    else:
        (service.settings.inbox / "paper.txt").write_text(SOURCE_TEXT, encoding="utf-8")
    return service


def run_rows(service: IngestService) -> list[tuple]:
    connection = database.connect(service.settings.database)
    try:
        return connection.execute(
            "SELECT run_id, isolation_waiver FROM ingest_runs ORDER BY run_id"
        ).fetchall()
    finally:
        connection.close()


def source_count(service: IngestService) -> int:
    connection = database.connect(service.settings.database)
    try:
        return connection.execute("SELECT count(*) FROM sources").fetchone()[0]
    finally:
        connection.close()


# (a) rejected without a marker ------------------------------------------------


def test_waiver_without_marker_is_rejected_before_any_run_or_import(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=False)
    before = sorted(path.name for path in service.settings.inbox.iterdir())

    with pytest.raises(ValidationError, match="isolation_waiver is only allowed") as caught:
        service.ingest(debug=True, isolation_waiver=True)
    assert SYNTHETIC_ROOT_MARKER in str(caught.value)

    assert run_rows(service) == []
    assert source_count(service) == 0
    assert sorted(path.name for path in service.settings.inbox.iterdir()) == before
    assert list(service.settings.artifacts.iterdir()) == []
    assert not (service.settings.data / "debug").exists()


def test_rejected_waiver_is_traced_only_in_the_process_trace(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=False, debug=True)

    with pytest.raises(ValidationError):
        service.ingest(debug=True, isolation_waiver=True)

    assert run_rows(service) == []
    events = [
        json.loads(line)
        for line in service.settings.debug_trace.read_text().splitlines()
    ]
    request = next(event for event in events if event["event"] == "tool.request")
    assert request["run_id"] is None
    assert request["payload"]["arguments"] == {"debug": True, "isolation_waiver": True, "dispatch": "host"}
    assert any(event["event"] == "tool.error" for event in events)
    assert sorted(path.name for path in service.settings.data.joinpath("debug").iterdir()) == [
        "trace.jsonl"
    ]


# (b) malformed or foreign markers --------------------------------------------


@pytest.mark.parametrize(
    "content",
    [
        "",
        "not json",
        "[]",
        '"paperclaw_live_ingestion_e2e"',
        "{}",
        json.dumps({"kind": "something_else"}),
        json.dumps({"kind": None}),
        json.dumps({"fixture_sha256": "abc"}),
        json.dumps({"fixture_sha256": SYNTHETIC_FIXTURE_SHA256}),
        json.dumps({"kind": SYNTHETIC_ROOT_KIND}),
        json.dumps({"kind": SYNTHETIC_ROOT_KIND, "fixture_sha256": None}),
        json.dumps({"kind": SYNTHETIC_ROOT_KIND, "fixture_sha256": 12345}),
        json.dumps({"kind": SYNTHETIC_ROOT_KIND, "fixture_sha256": [SYNTHETIC_FIXTURE_SHA256]}),
        json.dumps({"kind": SYNTHETIC_ROOT_KIND, "fixture_sha256": ""}),
    ],
)
def test_malformed_or_wrong_kind_marker_is_rejected(tmp_path: Path, content: str) -> None:
    service = make_service(tmp_path, marker=False)
    (service.settings.root / SYNTHETIC_ROOT_MARKER).write_text(content, encoding="utf-8")

    assert load_synthetic_root_marker(service.settings.root) is None
    with pytest.raises(ValidationError, match="isolation_waiver is only allowed"):
        service.ingest(isolation_waiver=True)
    assert run_rows(service) == []
    assert source_count(service) == 0


def test_marker_that_is_a_directory_is_rejected(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=False)
    (service.settings.root / SYNTHETIC_ROOT_MARKER).mkdir()

    assert load_synthetic_root_marker(service.settings.root) is None
    with pytest.raises(ValidationError, match="isolation_waiver is only allowed"):
        service.ingest(isolation_waiver=True)


def test_missing_root_or_marker_loads_as_none(tmp_path: Path) -> None:
    assert load_synthetic_root_marker(tmp_path / "absent") is None
    assert load_synthetic_root_marker(tmp_path) is None


# (b2) the marker is bound to the fixture's content ----------------------------


def test_fixture_hash_constant_matches_the_canonical_fixture() -> None:
    assert hashlib.sha256(FIXTURE.read_bytes()).hexdigest() == SYNTHETIC_FIXTURE_SHA256


def test_kind_only_forged_marker_over_a_real_paper_is_rejected(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=False)
    (service.settings.root / SYNTHETIC_ROOT_MARKER).write_text(
        json.dumps({"kind": SYNTHETIC_ROOT_KIND}), encoding="utf-8"
    )

    assert load_synthetic_root_marker(service.settings.root) is None
    with pytest.raises(ValidationError, match="isolation_waiver is only allowed") as caught:
        service.ingest(debug=True, isolation_waiver=True)
    assert SYNTHETIC_ROOT_MARKER in str(caught.value)
    assert run_rows(service) == []
    assert source_count(service) == 0


def test_self_consistent_forged_marker_over_a_real_paper_is_rejected(tmp_path: Path) -> None:
    # The forger names the hash of the paper actually sitting in the inbox.
    service = make_service(tmp_path, marker=False)
    forged = hashlib.sha256(SOURCE_TEXT.encode()).hexdigest()
    assert forged != SYNTHETIC_FIXTURE_SHA256
    write_marker(service.settings.root, fixture_sha256=forged)

    assert load_synthetic_root_marker(service.settings.root) is None
    with pytest.raises(ValidationError, match="isolation_waiver is only allowed"):
        service.ingest(isolation_waiver=True)
    assert run_rows(service) == []
    assert source_count(service) == 0


def test_marker_with_a_wrong_fixture_hash_is_rejected_even_over_the_fixture(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path, marker=True)
    write_marker(service.settings.root, fixture_sha256="0" * 64)

    assert load_synthetic_root_marker(service.settings.root) is None
    with pytest.raises(ValidationError, match="isolation_waiver is only allowed"):
        service.ingest(isolation_waiver=True)
    assert run_rows(service) == []
    assert source_count(service) == 0


def test_marker_from_the_prepare_style_helper_is_accepted(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True)

    marker = load_synthetic_root_marker(service.settings.root)

    assert marker is not None
    assert marker["fixture_sha256"] == SYNTHETIC_FIXTURE_SHA256
    assert synthetic_inbox_violation(service.settings.root) is None


def _stage_fixture_only_inbox_then(service: IngestService, damage: str) -> str:
    """Corrupt a valid synthetic inbox; return the name the rejection must cite."""
    inbox = service.settings.inbox
    fixture = inbox / FIXTURE_INBOX_NAME
    if damage == "extra_file":
        (inbox / "extra.txt").write_text(SOURCE_TEXT, encoding="utf-8")
        return "extra.txt"
    if damage == "hidden_file":
        (inbox / ".hidden.txt").write_text(SOURCE_TEXT, encoding="utf-8")
        return ".hidden.txt"
    if damage == "different_file":
        fixture.write_text(SOURCE_TEXT, encoding="utf-8")
        return FIXTURE_INBOX_NAME
    if damage == "modified_fixture":
        fixture.write_bytes(FIXTURE.read_bytes() + b"\n")
        return FIXTURE_INBOX_NAME
    if damage == "oversized_file":
        fixture.write_bytes(b"x" * (2 << 20))
        return FIXTURE_INBOX_NAME
    if damage == "subdirectory":
        (inbox / "sub").mkdir()
        return "sub"
    if damage == "nested_fixture_copy":
        (inbox / "sub").mkdir()
        (inbox / "sub" / FIXTURE_INBOX_NAME).write_bytes(FIXTURE.read_bytes())
        return "sub"
    if damage == "symlink_to_fixture":
        (inbox / "link.md").symlink_to(fixture)
        return "link.md"
    if damage == "empty_inbox":
        fixture.unlink()
        return "no synthetic fixture in inbox"
    raise AssertionError(damage)


INBOX_DAMAGE = [
    "extra_file",
    "hidden_file",
    "different_file",
    "modified_fixture",
    "oversized_file",
    "subdirectory",
    "nested_fixture_copy",
    "symlink_to_fixture",
    "empty_inbox",
]


@pytest.mark.parametrize("damage", INBOX_DAMAGE)
def test_valid_marker_with_a_non_fixture_inbox_is_rejected_before_any_run(
    tmp_path: Path, damage: str
) -> None:
    service = make_service(tmp_path, marker=True)
    assert synthetic_inbox_violation(service.settings.root) is None
    cited = _stage_fixture_only_inbox_then(service, damage)
    before = sorted(path.name for path in service.settings.inbox.iterdir())

    reason = synthetic_inbox_violation(service.settings.root)
    assert reason is not None and cited in reason
    with pytest.raises(ValidationError, match=INBOX_REJECTION) as caught:
        service.ingest(debug=True, isolation_waiver=True)
    assert cited in str(caught.value)

    assert run_rows(service) == []
    assert source_count(service) == 0
    assert sorted(path.name for path in service.settings.inbox.iterdir()) == before
    assert list(service.settings.artifacts.iterdir()) == []


def test_missing_inbox_is_a_violation(tmp_path: Path) -> None:
    reason = synthetic_inbox_violation(tmp_path / "no-such-root")

    assert reason is not None and "no synthetic fixture in inbox" in reason


def test_duplicate_fixture_copies_are_not_a_violation(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True)
    (service.settings.inbox / "copy.md").write_bytes(FIXTURE.read_bytes())

    assert synthetic_inbox_violation(service.settings.root) is None


def test_a_waiver_run_refuses_a_non_fixture_file_added_before_a_resume_rescan(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path, marker=True)
    run_id = service.ingest(isolation_waiver=True)["run_id"]
    assert source_count(service) == 1

    # An interrupted scan is the only state in which ingest_resume rescans.
    connection = database.connect(service.settings.database)
    try:
        connection.execute(
            "UPDATE ingest_runs SET scan_complete = false WHERE run_id = ?", [run_id]
        )
    finally:
        connection.close()
    intruder = service.settings.inbox / "real-paper.txt"
    intruder.write_text(SOURCE_TEXT, encoding="utf-8")

    with pytest.raises(ValidationError, match="isolation_waiver run refuses to import") as caught:
        service.ingest_resume(run_id)
    assert "real-paper.txt" in str(caught.value)

    assert source_count(service) == 1, "nothing may be imported from the intruder"
    blocked = service.ingest_status(run_id)
    assert blocked["state"] == "blocked"
    assert blocked["scan_complete"] is False
    assert blocked["isolation_waiver"] is True

    # Once the inbox is fixture-only again the same run resumes normally.
    intruder.unlink()
    resumed = service.ingest_resume(run_id)
    assert resumed["scan_complete"] is True
    assert resumed["isolation_waiver"] is True
    assert source_count(service) == 1


def test_a_swap_after_the_inbox_check_still_cannot_import_other_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Defense in depth: even if the inbox check were raced, the bytes actually
    # read for import must hash to the fixture.
    from paperclaw_mcp import service_imports as service_module

    service = make_service(tmp_path, marker=True)
    (service.settings.inbox / FIXTURE_INBOX_NAME).write_text(SOURCE_TEXT, encoding="utf-8")
    monkeypatch.setattr(service_module, "synthetic_inbox_violation", lambda root: None)

    with pytest.raises(ValidationError, match="not the synthetic fixture"):
        service.ingest(isolation_waiver=True)

    assert source_count(service) == 0
    [(run_id, waiver)] = run_rows(service)
    assert waiver is True
    assert service.ingest_status(run_id)["state"] == "blocked"


def test_non_waiver_runs_ignore_the_synthetic_inbox_rules(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True)
    (service.settings.inbox / "paper.txt").write_text(SOURCE_TEXT, encoding="utf-8")
    (service.settings.inbox / "sub").mkdir()

    run = service.ingest()

    assert run["isolation_waiver"] is False
    assert source_count(service) == 2
    assert run_rows(service) == [(run["run_id"], False)]


# (c) valid marker -------------------------------------------------------------


def test_valid_marker_persists_and_reports_the_waiver_everywhere(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True, debug=True)

    run = service.ingest(debug=True, isolation_waiver=True)
    run_id = run["run_id"]
    assert run["isolation_waiver"] is True
    assert run_rows(service) == [(run_id, True)]
    assert run["ready_tasks"], "the synthetic source must produce a ready task"

    policy = run["next"]["dispatch_policy"]
    assert policy["isolation_waiver"] is True
    assert policy["task_only_tool_surface_required"] is False
    for phrase in (
        "isolation_waiver",
        "authorized to dispatch to the returned worker_agent",
        "record_run_event",
        "get_task, read_task_lines, submit_task and renew_task_lease",
        "only their one assigned task",
    ):
        assert phrase in policy["capability_preflight"]
    assert "isolation_waiver" in run["next"]["instruction"]
    assert run["next"]["instruction"] == service.ingest_status(run_id, verbose=True)["cookbook"]["runnable"]

    def check(snapshot: dict) -> None:
        assert snapshot["run_id"] == run_id
        assert snapshot["isolation_waiver"] is True
        assert snapshot["next"]["dispatch_policy"]["isolation_waiver"] is True
        assert snapshot["ready_tasks"]
        for task in snapshot["ready_tasks"]:
            assert task["worker_instruction"] == (
                legacy_instruction(run_id, task["task_id"]) + " " + WAIVER_SENTENCE
            )
            assert task["worker_instruction"].endswith(WAIVER_SENTENCE)

    check(run)
    check(service.ingest_status(run_id))
    check(service.ingest_resume(run_id))
    check(service.ingest_continue(run_id, []))
    listed = service.ingest_status()["unfinished_runs"]
    assert [item["isolation_waiver"] for item in listed] == [True]
    for task in service.ready_tasks():
        assert task["worker_instruction"].endswith(WAIVER_SENTENCE)

    # The flag is durable across a fresh service over the same root.
    check(IngestService(service.settings).ingest_status(run_id))

    trace = [
        json.loads(line)
        for line in service.settings.run_debug_trace(run_id).read_text().splitlines()
    ]
    started = next(
        event
        for event in trace
        if event["event"] == "tool.request" and event["payload"]["tool"] == "ingest"
    )
    assert started["payload"]["arguments"]["isolation_waiver"] is True


def test_marker_alone_does_not_enable_the_waiver(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True)

    run = service.ingest()

    assert run["isolation_waiver"] is False
    assert run_rows(service) == [(run["run_id"], False)]
    for task in run["ready_tasks"]:
        assert task["worker_instruction"] == legacy_instruction(run["run_id"], task["task_id"])


def test_waiver_is_per_run(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=True)
    waived = service.ingest(isolation_waiver=True)["run_id"]
    (service.settings.inbox / "second.txt").write_text(SOURCE_TEXT + "Second.\n", encoding="utf-8")
    plain = service.ingest()["run_id"]

    flags = dict(run_rows(service))
    assert flags == {waived: True, plain: False}
    by_task = {task["task_id"]: task["worker_instruction"] for task in service.ready_tasks()}
    waived_ids = {
        task["task_id"] for task in service.ingest_status(waived)["ready_tasks"]
    }
    assert waived_ids
    for task_id, instruction in by_task.items():
        assert instruction.endswith(WAIVER_SENTENCE) == (task_id in waived_ids)


# (d) default behaviour unchanged ----------------------------------------------


def test_default_ingest_has_no_waiver_and_pre_change_text(tmp_path: Path) -> None:
    service = make_service(tmp_path, marker=False)

    run = service.ingest()

    assert run["isolation_waiver"] is False
    assert run_rows(service) == [(run["run_id"], False)]
    assert run["ready_tasks"]
    for task in run["ready_tasks"]:
        assert task["worker_instruction"] == legacy_instruction(run["run_id"], task["task_id"])
    policy = run["next"]["dispatch_policy"]
    assert policy["isolation_waiver"] is False
    assert policy["task_only_tool_surface_required"] is True
    assert policy["capability_preflight"] == PRE_CHANGE_PREFLIGHT
    assert run["next"]["instruction"] == PRE_CHANGE_RUNNABLE
    assert "cookbook" not in run
    full = service.ingest_status(run["run_id"], verbose=True)
    assert full["cookbook"]["runnable"] == PRE_CHANGE_RUNNABLE
    assert full["cookbook"] == service.ingest_status()["cookbook"]
    for snapshot in (
        service.ingest_status(run["run_id"]),
        service.ingest_resume(run["run_id"]),
        service.ingest_continue(run["run_id"], []),
    ):
        assert snapshot["isolation_waiver"] is False
        assert snapshot["next"]["dispatch_policy"]["capability_preflight"] == PRE_CHANGE_PREFLIGHT


# (e) schema upgrade -----------------------------------------------------------

WAIVER_COLUMN = "    isolation_waiver BOOLEAN NOT NULL DEFAULT FALSE,\n"
NULLABLE_WAIVER_COLUMN = "    isolation_waiver BOOLEAN DEFAULT FALSE,\n"


def waiver_column_info(connection) -> tuple:
    (row,) = [
        row
        for row in connection.execute("PRAGMA table_info('ingest_runs')").fetchall()
        if row[1] == "isolation_waiver"
    ]
    return row


def seed_legacy_database(path: Path, column_sql: str) -> None:
    import duckdb

    assert WAIVER_COLUMN in database._SCHEMA
    legacy = duckdb.connect(str(path))
    legacy.execute(database._SCHEMA.replace(WAIVER_COLUMN, column_sql))
    legacy.execute("INSERT INTO sources VALUES ('src_old', 'deadbeef', 'old.txt', 1, current_timestamp)")
    legacy.execute(
        "INSERT INTO revisions VALUES ('rev_old', 'src_old', 'ing_old', 'x', '1', 1, true, 'active', current_timestamp)"
    )
    legacy.execute(
        "INSERT INTO tasks(task_id, revision_id, stage, state) VALUES ('t_old', 'rev_old', 'structure', 'pending')"
    )
    legacy.execute(
        "INSERT INTO ingest_runs(run_id, scan_complete, blocked_reason) VALUES ('run_old', true, 'kept')"
    )
    legacy.execute("INSERT INTO run_tasks VALUES ('run_old', 't_old')")
    legacy.execute(
        "INSERT INTO run_workers(association_id, run_id, task_id, outcome) VALUES ('w_old', 'run_old', 't_old', 'lost')"
    )
    if column_sql:
        legacy.execute("UPDATE ingest_runs SET isolation_waiver = NULL")
    legacy.close()


@pytest.mark.parametrize(
    "column_sql", ["", NULLABLE_WAIVER_COLUMN], ids=["column-missing", "column-nullable"]
)
def test_existing_database_upgrades_to_a_not_null_false_column(
    tmp_path: Path, column_sql: str
) -> None:
    import duckdb

    path = tmp_path / "root" / "data" / "paperclaw.duckdb"
    path.parent.mkdir(parents=True)
    seed_legacy_database(path, column_sql)

    for _ in range(2):  # reopening an already upgraded database stays a no-op
        connection = database.connect(path)
        try:
            _, _, kind, notnull, default, _ = waiver_column_info(connection)
            assert kind == "BOOLEAN"
            assert notnull is True
            assert default is not None
            assert connection.execute(
                "SELECT run_id, isolation_waiver, scan_complete, blocked_reason FROM ingest_runs"
            ).fetchall() == [("run_old", False, True, "kept")]
            assert connection.execute("SELECT * FROM run_tasks").fetchall() == [
                ("run_old", "t_old")
            ]
            assert connection.execute(
                "SELECT association_id, run_id, task_id, outcome FROM run_workers"
            ).fetchall() == [("w_old", "run_old", "t_old", "lost")]

            # The column now behaves exactly like a freshly created one.
            connection.execute("INSERT INTO ingest_runs(run_id) VALUES ('run_new')")
            assert connection.execute(
                "SELECT isolation_waiver FROM ingest_runs WHERE run_id = 'run_new'"
            ).fetchone() == (False,)
            with pytest.raises(duckdb.ConstraintException):
                connection.execute(
                    "INSERT INTO ingest_runs(run_id, isolation_waiver) VALUES ('run_null', NULL)"
                )
            with pytest.raises(duckdb.ConstraintException):
                connection.execute("INSERT INTO run_tasks VALUES ('run_missing', 't_old2')")
            connection.execute("DELETE FROM ingest_runs WHERE run_id = 'run_new'")
        finally:
            connection.close()

    snapshot = IngestService(Settings(tmp_path / "root")).ingest_status("run_old")
    assert snapshot["isolation_waiver"] is False
    assert [task["worker_instruction"] for task in snapshot["ready_tasks"]] == [
        legacy_instruction("run_old", "t_old")
    ]


def test_fresh_database_defines_the_column_not_null_false(tmp_path: Path) -> None:
    connection = database.connect(tmp_path / "root" / "data" / "paperclaw.duckdb")
    try:
        _, _, kind, notnull, default, _ = waiver_column_info(connection)
        assert (kind, notnull) == ("BOOLEAN", True)
        assert default is not None
    finally:
        connection.close()


# (f) the prepare script's marker ------------------------------------------------


def test_prepare_script_marker_is_accepted_end_to_end(tmp_path: Path) -> None:
    spec = importlib.util.spec_from_file_location(
        "prepare_live_ingestion_e2e", ROOT_REPO / "scripts" / "prepare_live_ingestion_e2e.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    root = module.prepare(tmp_path / "synthetic-root")

    marker = load_synthetic_root_marker(root)
    assert marker is not None
    assert marker["kind"] == SYNTHETIC_ROOT_KIND
    assert marker["fixture_sha256"] == hashlib.sha256(module.SOURCE.read_bytes()).hexdigest()
    assert datetime.fromisoformat(marker["created_at"]).tzinfo is not None
    assert module.SYNTHETIC_ROOT_MARKER == SYNTHETIC_ROOT_MARKER
    assert sorted(path.name for path in (root / "inbox").iterdir()) == [module.INBOX_NAME]

    run = IngestService(Settings(root)).ingest(debug=True, isolation_waiver=True)
    assert run["isolation_waiver"] is True
    assert run["ready_tasks"]
    assert all(
        task["worker_instruction"].endswith(WAIVER_SENTENCE) for task in run["ready_tasks"]
    )

"""Task payload cap/paging and failed-task robustness."""
from __future__ import annotations

import dataclasses
import json
import re
from pathlib import Path

import pytest

from fm_helpers import answer_front_matter
from paperclaw_mcp.config import Settings
from paperclaw_mcp.query import compact
from paperclaw_mcp.service import IngestService
from test_ingest_recovery import _STRUCTURE, _finish_structured_enrichment


def _to_contexts(service: IngestService) -> tuple[str, str]:
    """Drive the tiny fixture paper until its citation_contexts task is ready."""
    run = service.ingest()
    for _ in range(30):
        ready = service.ready_tasks()
        for item in ready:
            if item["stage"] == "citation_contexts":
                return run["run_id"], item["task_id"]
        item = next(i for i in ready if i["stage"] != "summaries")
        task_id = item["task_id"]
        if item["stage"] == "front_matter":
            answer_front_matter(service, task_id)
            continue
        task = service.get_task(task_id)
        if item["stage"] == "structure":
            content = _STRUCTURE
        elif item["stage"] == "bibliography" and task["phase"] == "index":
            content = '@@ [L6] @@\n<pc-bib id="bib_1">Smith. 2020. A Book.</pc-bib>'
        elif item["stage"] == "bibliography":
            content = (
                '@@ [L6] @@\n<pc-bib id="bib_1"><pc-author>Smith</pc-author>. '
                "<pc-year>2020</pc-year>. <pc-title>A Book</pc-title>.</pc-bib>"
            )
        elif item["stage"] == "citations":
            content = '@@ [L4] @@\nSee <pc-cite ref="bib_0">Smith (2020)</pc-cite>.'
        else:
            content = ""
        # A rejected submission keeps the claim; resubmit with the same token.
        while service.submit_task(task_id, content, task["claim_token"]).get(
            "outcome"
        ) == "retry_required":
            pass
    raise AssertionError("no citation_contexts task")


def _cap(service: IngestService, chars: int) -> None:
    service.settings = dataclasses.replace(service.settings, max_task_payload_chars=chars)


def _fake_assignment(count: int) -> dict:
    return {
        "kind": "citation_contexts",
        "occurrences": [
            {
                "occurrence_id": f"occ_rev_X_{i}",
                "source_units": [f"L{1 + i % 4}"],
                "reference_ids": [f"ref_rev_X_{i}"],
                "handles": [f"h{i}"],
                "visible_text": f"[{i}]",
                "status": "resolved",
                "context": {
                    "current": {"source_units": [f"L{1 + i % 4}"], "text": f"{i} " + "c" * 700},
                    "before": None,
                    "after": None,
                },
            }
            for i in range(count)
        ],
        "references": [
            {"reference_id": f"ref_rev_X_{i}", "handle": f"h{i}", "printed_text": "p" * 50}
            for i in range(count)
        ],
    }


def _parse_read(reply: str) -> tuple[dict, dict | None, dict[int, str]]:
    """(header fields, assignment JSON line or None, {line: text}) of a text read."""
    head, *rest = reply.split("\n")
    assert head.startswith("#task ")
    fields = dict(part.split("=", 1) for part in head.split() if "=" in part)
    assignment = json.loads(rest.pop(0)) if rest and rest[0].startswith("{") else None
    rows = {int(r.split("\t")[0][1:]): r.split("\t", 1)[1] for r in rest if r}
    return fields, assignment, rows


def test_large_task_is_paged_and_every_reply_fits_the_cap(
    ingest_service: IngestService, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, task_id = _to_contexts(ingest_service)
    full = _fake_assignment(40)
    monkeypatch.setattr(ingest_service, "_structured_assignment", lambda *a: full)
    cap = 16000
    _cap(ingest_service, cap)
    task = ingest_service.get_task(task_id)
    assert len(ingest_service.wire(task)) <= cap
    assignment = task["assignment"]
    assert assignment["paged"] and assignment["item_count"] == 40
    assert "PAGED ASSIGNMENT" in task["instructions"]
    # The first page rides inline: exactly what read_task_lines would return.
    first = assignment["pages"][0]
    again = ingest_service.read_task_lines(
        task_id, first["start_line"], first["end_line"], task["claim_token"]
    )
    assert task["first_read"] == re.sub(r" lease_left=\d+", "", again) and task["first_read"].startswith("#task")
    seen: list[str] = []
    for page in assignment["pages"]:
        start = page["start_line"]
        while start is not None:
            reply = ingest_service.read_task_lines(
                task_id, start, page["end_line"], task["claim_token"]
            )
            assert len(reply) <= cap
            header, view, _ = _parse_read(reply)
            assert view["occ_prefix"] == "occ_rev_X_"
            seen += [view["occ_prefix"] + row[0] for row in view["occ"]["rows"]]
            start = int(header["next"]) if "next" in header else None
    assert sorted(seen) == sorted(o["occurrence_id"] for o in full["occurrences"])
    assert len(seen) == len(set(seen))
    assert len(assignment["pages"]) > 1
    # A small cap still pages and every reply fits it.
    _cap(ingest_service, 4000)
    for page in assignment["pages"]:
        small = ingest_service.read_task_lines(
            task_id, page["start_line"], page["end_line"], task["claim_token"]
        )
        assert len(small) <= 4000


def test_small_task_is_inline_compact_and_read_is_plain_text(
    ingest_service: IngestService,
) -> None:
    _, task_id = _to_contexts(ingest_service)
    task = ingest_service.get_task(task_id)
    assignment = task["assignment"]
    assert "paged" not in assignment and assignment["occ_prefix"].startswith("occ_rev_")
    assert assignment["occ"]["cols"][:3] == ["id", "line", "cited"]
    wire = ingest_service.wire(task)
    assert "\n" not in wire and ": " not in wire.split('"instructions"')[0]  # one compact line
    assert not {"accepted_fragment_count", "warning_count", "previous_attempt"} & set(task)
    reply = ingest_service.read_task_lines(task_id, 1, 2, task["claim_token"])
    assert re.sub(r" lease_left=\d+", "", reply) == f"#task {task_id} lines 1-2\nL1\t<pc-title>Title</pc-title>\nL2\tAda Author"
    error = ingest_service.read_task_lines(task_id, 1, 99, task["claim_token"])
    assert error["error"] == "invalid_line_range"


def test_read_window_fills_the_cap_and_giant_lines_are_marked(
    ingest_service: IngestService,
) -> None:
    _cap(ingest_service, 3000)
    lines = [f"[L{n}] " + "x" * 500 for n in range(1, 101)]
    scope = [{"start": 1, "end": 100}]
    reply = ingest_service._render_read("t", 2, scope, lines, None, {}, 1, 100)
    header, _, rows = _parse_read(reply)
    assert len(reply) <= 3000 and 4 <= len(rows) < 100  # not the old fixed 200 lines
    assert header["next"] == str(max(rows) + 1) and f"1-{max(rows)}" in reply.split("\n")[0]
    giant = ingest_service._enforce_cap(
        ingest_service._render_read("t", 2, scope, ["[L1] " + "y" * 50000], None, {}, 1, 1)
    )
    assert len(giant) <= 3000 and "truncated" in giant
    # Blank lines are omitted; a gap in numbering stands for them.
    blank = ingest_service._render_read(
        "t", 2, scope, ["[L1] a", "[L2] ", "[L3] b"], None, {}, 1, 3
    )
    assert blank == "#task t lines 1-3\nL1\ta\nL3\tb"


def _judge(ids: list[str]) -> str:
    return json.dumps(
        {
            "contexts": [
                {"occurrence_id": i, "purpose": "support", "stance": "neutral",
                 "claim": "Cited for the stated point.", "confidence": "medium"}
                for i in ids
            ]
        }
    )


def test_v2_task_accepts_short_prefixed_and_full_ids(ingest_service: IngestService) -> None:
    _, task_id = _to_contexts(ingest_service)
    task = ingest_service.get_task(task_id)
    (short,) = [row[0] for row in task["assignment"]["occ"]["rows"]]
    with ingest_service._database() as database:
        assert database.execute(
            "SELECT format_version FROM tasks WHERE task_id = ?", [task_id]
        ).fetchone() == (2,)
    assert ingest_service.submit_task(task_id, _judge([f"occ_{short}"]), task["claim_token"])[
        "outcome"
    ] == "accepted"


def test_pre_existing_v1_task_keeps_the_old_format_and_full_ids(
    ingest_service: IngestService,
) -> None:
    _, task_id = _to_contexts(ingest_service)
    with ingest_service._database() as database:  # a task created before versions existed
        database.execute("UPDATE tasks SET format_version = NULL WHERE task_id = ?", [task_id])
    task = ingest_service.get_task(task_id)
    (occurrence,) = task["assignment"]["occurrences"]
    assert "LEGACY ASSIGNMENT FORMAT" in task["instructions"] and "occ" not in task["assignment"]
    assert ingest_service.submit_task(
        task_id, _judge([occurrence["occurrence_id"]]), task["claim_token"]
    )["outcome"] == "accepted"


def test_failed_task_is_degraded_commented_and_revision_gets_ready(
    ingest_service: IngestService,
) -> None:
    run_id, task_id = _to_contexts(ingest_service)
    for _ in range(8):
        task = ingest_service.get_task(task_id)
        ingest_service.submit_task(
            task_id, "", task["claim_token"],
            decline={"code": "cannot_complete", "reason": "too big"},
        )
    result = ingest_service.ingest_continue(run_id, [])
    assert not any(b["code"] == "attempts_exhausted" for b in result["blockers"])
    _finish_structured_enrichment(ingest_service)
    status = ingest_service.ingest_continue(run_id, [], full_review=True)
    assert status["state"] == "completed"
    entry = status["review"][0]
    assert entry["status"] == "ready_to_finalize_with_warnings"
    assert any(c["comment"] == "failed: cannot_complete: too big" for c in entry["comments"])


def test_new_run_starts_while_another_run_is_unfinished(
    ingest_service: IngestService,
) -> None:
    first = ingest_service.ingest()
    (ingest_service.settings.inbox / "second.pdf").write_bytes(b"another source")
    second = ingest_service.ingest()
    assert second["run_id"] != first["run_id"]
    unfinished = ingest_service.ingest_status()["unfinished_runs"]
    assert {first["run_id"], second["run_id"]} <= {r["run_id"] for r in unfinished}
    assert ingest_service.ingest_resume(first["run_id"])["run_id"] == first["run_id"]


@pytest.mark.parametrize(
    "enabled, failing, held",
    [(False, False, False), (True, False, False), (True, True, False), (True, False, True)],
)
def test_auto_finalize(
    ingest_service: IngestService,
    monkeypatch: pytest.MonkeyPatch,
    enabled: bool,
    failing: bool,
    held: bool,
) -> None:
    run_id, _ = _to_contexts(ingest_service)
    _finish_structured_enrichment(ingest_service)
    _cap(ingest_service, 16000)
    ingest_service.settings = dataclasses.replace(ingest_service.settings, auto_finalize=enabled)
    calls: list[str] = []
    if held:  # a self match to an existing (legacy) publication needs a human
        with ingest_service._database() as database:
            database.execute(
                "UPDATE match_decisions SET decision = 'match', target_id = 'legacy_pub_1' WHERE direction = 'self'"
            )

    def fake(revision_id: str, on_duplicate: str | None = None) -> dict:
        calls.append(revision_id)
        if failing:
            raise ValueError("boom")
        return {"publication_state": "published"}

    monkeypatch.setattr(ingest_service, "finalize_revision", fake)
    first = ingest_service.ingest_continue(run_id, [])
    # Overview: one row per changed revision; an unchanged review is a count.
    assert first["review"]["cols"][:2] == ["revision_id", "status"]
    row = dict(zip(first["review"]["cols"], first["review"]["rows"][0]))
    assert row["title"] is None or len(row["title"]) <= 60
    assert isinstance(row["issues"], dict) and row["issues"]
    assert row["self_match"] == ("legacy_pub_1" if held else None)
    assert row["needs_review"] == ("self_match legacy_pub_1" if held else None)
    again = ingest_service.ingest_continue(run_id, [])
    assert again["review"] == [] and again["review_unchanged"] == len(first["review"]["rows"])
    # Trimmed replies: smaller, and the instruction is sent once per action.
    shaped_first = ingest_service.shape_reply(first)
    shaped_again = ingest_service.shape_reply(again)
    if again["next"]["action"] == first["next"]["action"]:
        assert "instruction" in shaped_first["next"] and "instruction" not in shaped_again["next"]
        assert set(shaped_again["next"]) <= {"action", "next_call", "terminal"}
    assert len(compact(shaped_again)) < len(compact(again)) * 0.6
    assert not {"attention", "blockers", "ready_tasks", "review", "isolation_waiver"} & set(shaped_again)
    print("reply chars before/after:", len(compact(again)), len(compact(shaped_again)))
    status = ingest_service.ingest_continue(run_id, [], full_review=True)
    assert len(status["review"]) == len(first["review"]["rows"]) and status["review_unchanged"] == 0
    # review_detail merges duplicate issue units into one group per (task, code).
    revision_id = first["review"]["rows"][0][0]
    with ingest_service._database() as database:
        task_id = database.execute(
            "SELECT task_id FROM tasks WHERE revision_id = ? AND issues IS NOT NULL LIMIT 1", [revision_id]
        ).fetchone()[0]
        database.execute(
            "UPDATE tasks SET issues = ? WHERE task_id = ?",
            [json.dumps([
                {"code": "dup", "units": ["L3"], "resolution": "server_fallback"},
                {"code": "dup", "units": ["L1", "L2", "L3"], "resolution": "confirmed"},
            ]), task_id],
        )
    detail = ingest_service.review_detail(revision_id)
    (group,) = [g for g in detail["issues"] if g["code"] == "dup"]
    assert group["task_id"] == task_id and group["units"] == "L1-L3" and group["n"] == 2
    assert group["resolutions"] == {"server_fallback": 1, "confirmed": 1}
    assert ingest_service.review_detail(revision_id, code="nope")["issues"] == []
    assert len(calls) == (1 if enabled and not held else 0)  # never retried
    comments = [c for r in status["review"] for c in r.get("comments", [])]
    if not enabled:
        assert not comments
    elif held:
        assert comments[0]["kind"] == "needs_review"
        assert comments[0]["comment"] == "needs_review: self_match legacy_pub_1"
    elif failing:
        assert comments[0]["comment"].startswith("failed: auto-finalize")
    else:
        assert comments[0]["kind"] == "auto_finalize_done"


def test_oversized_citations_reply_never_truncates_instructions(
    ingest_service: IngestService, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = ingest_service
    run = service.ingest()
    task_id = ""
    for _ in range(30):
        ready = service.ready_tasks()
        found = [i for i in ready if i["stage"] == "citations"]
        if found:
            task_id = found[0]["task_id"]
            break
        item = next(i for i in ready if i["stage"] != "summaries")
        if item["stage"] == "front_matter":
            answer_front_matter(service, item["task_id"])
            continue
        task = service.get_task(item["task_id"])
        if item["stage"] == "structure":
            content = _STRUCTURE
        elif item["stage"] == "bibliography" and task["phase"] == "index":
            content = '@@ [L6] @@\n<pc-bib id="bib_1">Smith. 2020. A Book.</pc-bib>'
        else:
            content = (
                '@@ [L6] @@\n<pc-bib id="bib_1"><pc-author>Smith</pc-author>. '
                "<pc-year>2020</pc-year>. <pc-title>A Book</pc-title>.</pc-bib>"
            )
        while service.submit_task(
            item["task_id"], content, task["claim_token"]
        ).get("outcome") == "retry_required":
            pass
    assert task_id and run["run_id"]
    real = service.store.read_text

    def fat(revision_id: str, name: str) -> str:
        text = real(revision_id, name)
        if name != "bibliography.records.json":
            return text
        data = json.loads(text)
        data["references"] = [
            {**data["references"][0], "handle": f"bib_{i}", "printed_text": "x" * 900}
            for i in range(30)
        ]
        return json.dumps(data)

    monkeypatch.setattr(service.store, "read_text", fat)
    probe = service.get_task(task_id)
    instructions = probe["instructions"]
    assert "pc-" in instructions
    # Release and re-claim under a cap the bibliography alone overflows.
    with service._database() as database:
        database.execute("UPDATE tasks SET state='pending' WHERE task_id=?", [task_id])
    cap = len(instructions) + 6000
    _cap(service, cap)
    task = service.get_task(task_id)
    assert task["instructions"] == instructions
    assert len(service.wire(task)) <= cap
    bibliography = task["bibliography"]
    assert bibliography["paged"] and bibliography["reference_count"] == 30
    assert bibliography["ids_in_order"][0] == "bib_0"
    assert "references" not in bibliography
    region = bibliography["regions"][0]
    ref_page = service.read_task_lines(
        task_id, region["start_line"], region["end_line"], task["claim_token"]
    )
    assert "context-only" in ref_page.split("\n")[0] and "pc-bib" in ref_page
    reply = service.read_task_lines(task_id, 1, 4, task["claim_token"])
    assert isinstance(reply, str), reply
    assert reply.startswith("#task")
    result = service.submit_task(
        task_id, '@@ [L4] @@\nSee <pc-cite ref="bib_0">Smith (2020)</pc-cite>.', task["claim_token"]
    )
    assert "accepted" in json.dumps(result)


def test_real_paper_shards_follow_the_worker_token_budget(tmp_path: Path) -> None:
    import re

    lines = (
        Path(__file__).parent / "fixtures" / "real_papers" / "glitter-or-gold-epjds.md"
    ).read_text(encoding="utf-8").split("\n")
    refs = next(i for i, l in enumerate(lines) if re.match(r"#+ References", l))
    costs = [len(line) + 6 for line in lines]
    available = [i < refs for i in range(len(lines))]
    boundaries = {i + 1 for i, l in enumerate(lines) if l.startswith("#")}
    base = IngestService(Settings(tmp_path))
    assert base.settings.max_task_payload_chars == 45000
    fixed = len(base._prompt("citations")) + 123 * 200
    body = sum(costs[:refs])
    for tokens in (100000, 30000):
        service = IngestService(
            Settings(tmp_path, worker_context_tokens=tokens)
        )
        budget = service._shard_budget_chars("citations", fixed)
        expected = (
            (min(tokens, 90000) - (fixed + 3000) / 3.5) * 0.85 / 2.5 * 3.5
        )
        assert abs(budget - expected) < 5
        shards = service._plan_shards(costs, available, budget, boundaries)
        if tokens == 100000:
            ctx = sum(costs[refs:])  # reference region is read as context
            cb = service._shard_budget_chars("citations", fixed + ctx)
            cs = service._plan_shards(costs, available, cb, boundaries)
            assert len(cs) >= 2 and all(b - a + 1 <= 450 for a, b in cs)
            for a, b in cs:
                est = (
                    (fixed + ctx + 3000 + sum(costs[a - 1 : b]) * 2.5) / 3.5
                )
                assert est < 90000
        assert shards[0][0] == 1 and shards[-1][1] == refs
        assert all(b + 1 == c for (_, b), (c, _) in zip(shards, shards[1:]))
        assert all(sum(costs[a - 1 : b]) <= budget for a, b in shards)
        assert len(shards) >= -(-body // budget)
        assert len(shards) <= -(-body // budget) + 1
        if tokens == 100000:
            assert len(shards) >= 2  # 137k chars of body vs a ~135k budget (was 3 x 200 lines)
        else:
            assert len(shards) > 2

"""Auto-finalize review: self match on the own target confirms; probable links hold only when the policy says so."""
from __future__ import annotations

from test_autopilot import PAPERS, _start

from paperclaw_mcp.autopilot import normalize_policy


def _setup(tmp_path, monkeypatch, *, target, decisions, policy):
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:1], policy={"max_workers": 1})
    run_id = reply["run_id"]
    service.dispatcher.stop()
    with service._database() as db:
        rev = db.execute(
            "SELECT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?", [run_id]
        ).fetchone()[0]
        db.execute("UPDATE revisions SET status = 'ready_to_finalize', target_publication_id = ? WHERE revision_id = ?", [target, rev])
        for direction, item, decision, tgt, conf in decisions:
            db.execute(
                "INSERT INTO match_decisions(revision_id, direction, item_id, decision, target_id, origin, confidence, score, signals) "
                "VALUES (?, ?, ?, ?, ?, 'worker', ?, 5.5, CAST('[]' AS JSON))",
                [rev, direction, item, decision, tgt, conf],
            )
        service.ap_store_policy(db, run_id, {**normalize_policy(policy), "auto_finalize": True})
    service._ap_cache.pop(run_id, None)
    done: list[str] = []
    monkeypatch.setattr(service, "finalize_revision", lambda r, on_duplicate=None: done.append(r) or {"publication_state": "published"})
    return service, run_id, rev, done


def _comments(service, rev):
    with service._database() as db:
        return [(k, c) for k, c in db.execute("SELECT kind, comment FROM revision_comments WHERE revision_id = ?", [rev]).fetchall()]


_SELF_OWN = ("self", "self", "match", "legacy_pub_1", "probable")
_LINK = ("forward", "ref1", "match", "pub_x", "probable")


def test_legacy_target_self_match_and_probable_link_finalize_with_note(tmp_path, monkeypatch) -> None:
    service, run_id, rev, done = _setup(
        tmp_path, monkeypatch, target="legacy_pub_1", decisions=[_SELF_OWN, _LINK], policy={"hold_probable_links": False}
    )
    service._auto_finalize(run_id)
    assert done == [rev]
    notes = [c for k, c in _comments(service, rev) if k == "note"]
    assert any("probable links: ref1" in n and "pub_x" in n for n in notes)
    assert any("self match on target probable" in n for n in notes)
    text, full = service._ap_report(run_id, service.ap_policy(run_id), *_report_args(service, run_id))
    assert "finalized with probable links" in text
    assert "## Review notes" in full and "probable links: ref1" in full


def _report_args(service, run_id):
    with service._database() as db:
        revs = service._ap_revisions(db, run_id)
        comments = db.execute("SELECT c.comment_id, c.revision_id, c.kind, c.comment FROM revision_comments c").fetchall()
        tasks = db.execute("SELECT t.task_id, t.revision_id, t.stage, t.state, t.attempts, t.max_attempts, t.created_at, t.claimed_at, t.accepted_at, NULL FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?", [run_id]).fetchall()
    return (_esc(service, run_id), revs, comments, tasks, {r[0]: "finalized" for r in revs})


def _esc(service, run_id):
    with service._database() as db:
        return service._ap_rows(db, run_id)


def test_self_match_on_other_publication_holds(tmp_path, monkeypatch) -> None:
    service, run_id, rev, done = _setup(
        tmp_path, monkeypatch, target="legacy_pub_1",
        decisions=[("self", "self", "match", "other_pub", "exact")], policy={"hold_probable_links": False},
    )
    service._auto_finalize(run_id)
    assert not done
    assert ("needs_review", "needs_review: self_match other_pub (target legacy_pub_1)") in _comments(service, rev)


def test_self_match_on_other_target_revision_holds(tmp_path, monkeypatch) -> None:
    service, run_id, rev, done = _setup(
        tmp_path, monkeypatch, target="legacy_pub_1",
        decisions=[("self", "self", "match", "rev:other", "exact")], policy={"hold_probable_links": False},
    )
    service._auto_finalize(run_id)
    assert not done
    assert ("needs_review", "needs_review: self_match rev:other (target legacy_pub_1)") in _comments(service, rev)


def test_normal_run_holds_probable_link_unless_policy_off(tmp_path, monkeypatch) -> None:
    service, run_id, rev, done = _setup(tmp_path, monkeypatch, target=None, decisions=[_LINK], policy={})
    service._auto_finalize(run_id)
    assert not done and ("needs_review", "needs_review: probable_match") in _comments(service, rev)
    with service._database() as db:  # same revision, policy switched off (as set_policy would)
        db.execute("DELETE FROM revision_comments WHERE revision_id = ?", [rev])
        service.ap_store_policy(db, run_id, {**normalize_policy({"hold_probable_links": False}), "auto_finalize": True})
    service._ap_cache.pop(run_id, None)
    service._auto_finalize(run_id)
    assert done == [rev]


def test_manual_finalize_closes_hold_and_counts_finalized(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:2], policy={"max_workers": 1})
    run_id = reply["run_id"]
    service.dispatcher.stop()
    with service._database() as db:
        revs = [r[0] for r in db.execute(
            "SELECT DISTINCT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ? ORDER BY 1",
            [run_id]).fetchall()]
    assert len(revs) == 2
    for r in revs:
        service._ap_escalate(run_id, "revision", "needs_review", "needs review", revision_id=r)
    service._ap_cache.pop(run_id, None)
    assert service.ap_status(run_id)["counts"]["revisions"].get("held") == 2

    class _Corpus:
        def finalize_revision(self, **kw):
            if kw["revision_id"] == revs[1]:
                raise RuntimeError("boom")
            return {"state": "published"}

    monkeypatch.setattr(service, "_corpus", lambda: _Corpus())
    monkeypatch.setattr(service, "_archive_source", lambda r: {"state": "unknown_source"})
    try:
        service.finalize_revision(revs[1])
    except RuntimeError:
        pass
    assert service.ap_status(run_id)["held"] == 2  # a failing finalize closes nothing
    service.finalize_revision(revs[0])
    service.finalize_revision(revs[0])  # idempotent
    status = service.ap_status(run_id)
    assert status["counts"]["revisions"].get("finalized") == 1 and status["counts"]["revisions"].get("held") == 1
    assert status["held"] == 1
    assert [h["revision_id"] for h in service.run_holds(run_id)["holds"]] == [revs[1]]
    with service._database() as db:
        assert db.execute("SELECT resolution FROM run_escalations WHERE revision_id = ?", [revs[0]]).fetchone()[0] == "finalized_manually"


def test_auto_finalize_with_open_escalation_writes_one_comment_and_manual_failure_is_swallowed(tmp_path, monkeypatch) -> None:
    service, run_id, rev, done = _setup(tmp_path, monkeypatch, target=None, decisions=[], policy={})
    esc = service._ap_escalate(run_id, "revision", "awaiting_finalize", "awaiting", revision_id=rev)
    with service._database() as db:  # as run_authorize_finalize does; auto then publishes it
        db.execute("UPDATE run_escalations SET resolved_at = now(), resolution = 'authorized' WHERE escalation_id = ?", [esc["escalation_id"]])
    monkeypatch.setattr(service, "finalize_revision", type(service).finalize_revision.__get__(service))  # real one; stub only the corpus
    monkeypatch.setattr(service, "_archive_source", lambda r: {"state": "unknown_source"})

    class _Corpus:
        def finalize_revision(self, **kw):
            return {"state": "published"}

    monkeypatch.setattr(service, "_corpus", lambda: _Corpus())
    service._auto_finalize(run_id)
    kinds = [(k, c) for k, c in _comments(service, rev) if k == "auto_finalize_done"]
    assert len(kinds) == 1 and "manually" not in kinds[0][1]
    # manual path: a failing hold close is swallowed
    def boom(r):
        raise RuntimeError("db down")
    monkeypatch.setattr(service, "_close_holds_on_finalize", boom)
    out = service.finalize_revision(rev)
    assert out["publication_state"] == "published" and "db down" in out["hold_close_error"]


# ---- lock deferral of auto-finalize --------------------------------------------------------------
import duckdb  # noqa: E402
import pytest  # noqa: E402

import paperclaw_mcp.service_finalize as service_mod  # noqa: E402

_LOCK = duckdb.IOException('Could not set lock on file "x": Conflicting lock is held in python3.11 (PID 1)')


def _lock_setup(tmp_path, monkeypatch, locks):
    """Like _setup, but finalize raises the lock error while `locks[0] > 0`."""
    service, run_id, rev, done = _setup(tmp_path, monkeypatch, target="legacy_pub_1", decisions=[_SELF_OWN], policy={})

    def finalize(r, on_duplicate=None):
        if locks[0] > 0:
            locks[0] -= 1
            raise _LOCK
        done.append(r)
        return {"publication_state": "published"}

    monkeypatch.setattr(service, "finalize_revision", finalize)
    return service, run_id, rev, done


def test_lock_conflicts_are_deferred_then_finalize(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(service_mod, "LOCK_RETRY_GATE_SECONDS", 0)
    locks = [2]
    service, run_id, rev, done = _lock_setup(tmp_path, monkeypatch, locks)
    for _ in range(3):
        service._auto_finalize(run_id)
    assert done == [rev]
    kinds = [k for k, _ in _comments(service, rev)]
    assert kinds.count("finalize_deferred_closed") == 2 and "auto_finalize_failed" not in kinds
    assert "auto_finalize_done" in kinds
    with service._database() as db:
        assert db.execute("SELECT count(*) FROM run_escalations WHERE kind = 'auto_finalize_failed'").fetchone()[0] == 0


def test_lock_conflicts_hold_after_limit_with_retry_option_and_retry_finalizes(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(service_mod, "LOCK_RETRY_GATE_SECONDS", 0)
    locks = [99]
    service, run_id, rev, done = _lock_setup(tmp_path, monkeypatch, locks)
    for _ in range(20):
        service._auto_finalize(run_id)
    comments = _comments(service, rev)
    assert [k for k, _ in comments].count("finalize_deferred_closed") == 19
    assert any(k == "auto_finalize_failed" and "Could not set lock" in c for k, c in comments)
    service.ap_tick(run_id)
    with service._database() as db:
        row = db.execute("SELECT escalation_id FROM run_escalations WHERE kind = 'auto_finalize_failed'").fetchone()
    assert row is not None
    from paperclaw_mcp.autopilot import _KIND_OPTIONS as KIND_OPTIONS
    assert {"retry", "skip_revision"} <= set(KIND_OPTIONS["auto_finalize_failed"])
    locks[0] = 0
    service.run_resolve(row[0], "retry")
    service._auto_finalize(run_id)
    assert done == [rev]


def test_lock_deferrals_do_not_pause_run(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS, policy={"max_workers": 1})
    run_id = reply["run_id"]
    service.dispatcher.stop()
    with service._database() as db:
        revs = [r[0] for r in db.execute(
            "SELECT DISTINCT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?", [run_id]).fetchall()]
        for rev in revs:
            db.execute("UPDATE revisions SET status = 'ready_to_finalize' WHERE revision_id = ?", [rev])
        service.ap_store_policy(db, run_id, {**normalize_policy({"hold_probable_links": False}), "auto_finalize": True})

    def finalize(r, on_duplicate=None):
        raise _LOCK

    monkeypatch.setattr(service, "finalize_revision", finalize)
    for _ in range(4):
        service._auto_finalize(run_id)
        service.ap_tick(run_id)
    assert len(revs) >= 3
    kinds = {e['kind'] for e in _esc(service, run_id)}  # (a stopped dispatcher may add dispatcher_stalled)
    assert not any(k.startswith('systemic') or k == 'auto_finalize_failed' for k in kinds), kinds


def test_lock_deferral_is_time_gated(tmp_path, monkeypatch) -> None:
    locks = [99]
    service, run_id, rev, done = _lock_setup(tmp_path, monkeypatch, locks)
    service._auto_finalize(run_id)
    service._auto_finalize(run_id)  # within the 30 s gate: no attempt, no comment
    assert locks[0] == 98
    assert [k for k, _ in _comments(service, rev)].count("finalize_deferred") == 1


def test_one_revision_error_does_not_block_others(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS[:2], policy={"max_workers": 1})
    run_id = reply["run_id"]
    service.dispatcher.stop()
    with service._database() as db:
        revs = sorted(r[0] for r in db.execute(
            "SELECT DISTINCT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?", [run_id]).fetchall())
        for rev in revs:
            db.execute("UPDATE revisions SET status = 'ready_to_finalize' WHERE revision_id = ?", [rev])
        service.ap_store_policy(db, run_id, {**normalize_policy({}), "auto_finalize": True})
    done: list[str] = []
    monkeypatch.setattr(service, "finalize_revision", lambda r, on_duplicate=None: done.append(r) or {"publication_state": "published"})

    def verdict(database, revision_id, policy):
        if revision_id == revs[0]:
            raise RuntimeError("comment write failed")
        return None, []

    monkeypatch.setattr(service, "_review_verdict", verdict)
    service._auto_finalize(run_id)
    assert done == [revs[1]]

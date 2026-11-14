"""Ready tasks come out paper by paper (oldest revision first), not stage by stage across papers."""
from __future__ import annotations

from test_autopilot import PAPERS, _start


def test_ready_tasks_follow_oldest_revision_and_finish_a_paper_first(tmp_path, monkeypatch) -> None:
    service, reply = _start(tmp_path, monkeypatch, PAPERS, policy={"max_workers": 3})
    run_id = reply["run_id"]
    service.dispatcher.stop()
    with service._database() as db:
        revs = [r[0] for r in db.execute(
            "SELECT DISTINCT t.revision_id FROM run_tasks rt JOIN tasks t ON t.task_id = rt.task_id WHERE rt.run_id = ?",
            [run_id]).fetchall()]
        assert len(revs) == 3
        # make the revisions' age order differ from task-creation order: revs[2] oldest, then revs[0], then revs[1]
        for rev, ts in zip([revs[2], revs[0], revs[1]], ["2020-01-01 00:00:01", "2020-01-01 00:00:02", "2020-01-01 00:00:03"]):
            db.execute("UPDATE revisions SET created_at = ? WHERE revision_id = ?", [ts, rev])
    order = [revs[2], revs[0], revs[1]]
    first = service.ready_tasks([run_id])
    seen = [t["revision_id"] for t in first]
    assert seen == [r for r in order if r in seen] and seen[0] == order[0]
    # accept the oldest paper's first task: its next task must come before the other papers' tasks
    head = first[0]["task_id"]
    with service._database() as db:
        db.execute("UPDATE tasks SET state = 'accepted' WHERE task_id = ?", [head])
        db.execute("UPDATE tasks SET offered_at = NULL WHERE task_id != ?", [head])
    again = service.ready_tasks([run_id])
    revs_again = [t["revision_id"] for t in again]
    assert head not in [t["task_id"] for t in again]
    assert revs_again == sorted(revs_again, key=order.index)


def test_legacy_rerun_keeps_callers_order_and_dedups(tmp_path) -> None:
    import duckdb

    from paperclaw_mcp.service import IngestService
    from test_legacy_rerun import TEXT, _corpus

    settings = _corpus(tmp_path)
    con = duckdb.connect(str(settings.corpus_database))
    try:
        con.execute("INSERT INTO legacy_papers(paper_id, raw_text) VALUES ('d', ?)", [TEXT + "d"])
        con.execute(
            "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
            "VALUES ('legacy_pub_d', 'legacy:d', 'Old', '[]', 2000, 'legacy_owned', '{}')"
        )
    finally:
        con.close()
    service = IngestService(settings)
    ids = ["legacy_pub_d", "legacy_pub_a", "legacy_pub_b", "legacy_pub_a"]
    reply = service.legacy_rerun(publication_ids=ids, autopilot=False, dispatch="host")
    assert len(reply["revision_ids"]) == 3
    with service._database() as db:
        rows = db.execute(
            "SELECT target_publication_id, created_at FROM revisions WHERE ingest_id = ? ORDER BY created_at, revision_id",
            [reply["run_id"]],
        ).fetchall()
    assert [r[0] for r in rows] == ["legacy_pub_d", "legacy_pub_a", "legacy_pub_b"]
    assert len({r[1] for r in rows}) == 3  # separate transactions: distinct created_at, no tie

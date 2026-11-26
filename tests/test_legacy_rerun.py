"""Step 5b run side: target-mode import, selection, schema gate (integration-style).

The import -> stages -> target finalize -> undo end-to-end test is a follow-up.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.autopilot import normalize_policy
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

TEXT = "Intro\n\nSome legacy full text about widgets.\n"


def _corpus(root: Path, target: int | None = None) -> Settings:
    settings = Settings(root)
    path = settings.corpus_database
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        corpus_module._migrate(con, target=target) if target else corpus_module._migrate(con)
        con.execute("CREATE TABLE legacy_papers (paper_id VARCHAR, raw_text VARCHAR)")
        con.execute("INSERT INTO legacy_papers(paper_id, raw_text) VALUES ('a', ?), ('b', ?), ('c', '')", [TEXT, TEXT + "b"])
        for pid in ("a", "b", "c"):
            con.execute(
                "INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                "VALUES (?, ?, 'Old', '[]', 2000, 'legacy_owned', '{}')",
                [f"legacy_pub_{pid}", f"legacy:{pid}"],
            )
    finally:
        con.close()
    return settings


def test_run_db_gains_target_column(tmp_path: Path) -> None:
    service = IngestService(Settings(tmp_path))
    with service._database() as db:
        assert "target_publication_id" in {r[1] for r in db.execute("PRAGMA table_info('revisions')").fetchall()}


def test_import_is_idempotent_and_selection_skips_in_flight(tmp_path: Path) -> None:
    service = IngestService(_corpus(tmp_path))
    first = service.import_legacy_target("legacy_pub_a")
    assert service.import_legacy_target("legacy_pub_a") == first
    with service._database() as db:
        row = db.execute("SELECT target_publication_id, extractor, status FROM revisions WHERE revision_id = ?", [first]).fetchone()
        assert row == ("legacy_pub_a", "legacy_rerun", "processing")
        assert db.execute("SELECT count(*) FROM tasks WHERE revision_id = ? AND stage = 'structure'", [first]).fetchone()[0] == 1
    assert service.store.read_text(first, "normalized.txt")

    reply = service.legacy_rerun(publication_ids=["legacy_pub_a", "legacy_pub_b", "legacy_pub_c", "pub_nope"], autopilot=False, dispatch="host")
    skipped = {s["publication_id"]: s["reason"] for s in reply["skipped"]}
    assert skipped["legacy_pub_a"] == "re-run already in flight"
    assert skipped["legacy_pub_c"] == "no readable text"
    assert len(reply["revision_ids"]) == 1 and reply["run_id"]
    with service._database() as db:
        assert db.execute("SELECT target_publication_id FROM revisions WHERE revision_id = ?", reply["revision_ids"]).fetchone() == ("legacy_pub_b",)

    assert skipped["pub_nope"] == "not a legacy publication"

    # corpus-only undo (no run-DB 'undone' outcome): a retired revision is never live
    with service._corpus()._connection() as con:
        con.execute(
            "INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at, status) "
            "VALUES ('legacy_pub_a', ?, 'finalized', true, 'x', CAST('{}' AS JSON), current_timestamp, 'retired')", [first])
    again = service.legacy_rerun(publication_ids=["legacy_pub_a"], autopilot=False, dispatch="host")
    assert len(again["revision_ids"]) == 1 and again["revision_ids"][0] != first

    limited = IngestService(_corpus(tmp_path / "two")).legacy_rerun(limit=1, autopilot=False, dispatch="host")
    assert len(limited["revision_ids"]) == 1


def test_discard_unfinished_revision_frees_the_publication(tmp_path: Path) -> None:
    """run_control discard_revision: a stopped batch's unfinished revision stops blocking legacy_rerun."""
    service = IngestService(_corpus(tmp_path))
    reply = service.legacy_rerun(publication_ids=["legacy_pub_a", "legacy_pub_b"], autopilot=False, dispatch="host")
    run_id, (first, second) = reply["run_id"], reply["revision_ids"]
    with service._database() as db:  # an autopilot run without workers (as after stop_run)
        service.ap_store_policy(db, run_id, normalize_policy({"max_workers": 1}))
    service._ap_cache.pop(run_id, None)

    with service._database() as db:  # a claimed task blocks the discard
        db.execute("UPDATE tasks SET state = 'running' WHERE revision_id = ?", [first])
    with pytest.raises(Exception, match="running"):
        service.run_control(run_id, "discard_revision", revision_id=first)
    with service._database() as db:
        db.execute("UPDATE tasks SET state = 'pending' WHERE revision_id = ?", [first])

    out = service.run_control(run_id, "discard_revision", revision_id=first, note="batch stopped")
    assert out["ok"] and out["publication_id"] == "legacy_pub_a" and out["was"] == "processing" and out["aborted_tasks"] == 1
    assert service.run_control(run_id, "discard_revision", revision_id=first)["note"] == "already removed"
    service.maintain(run_id)  # the settle pass must not revive a discarded revision's aborted tasks
    assert all(t["revision_id"] != first for t in service.ready_tasks([run_id]))
    with service._database() as db:  # rows kept, only states change
        assert db.execute("SELECT status FROM revisions WHERE revision_id = ?", [first]).fetchone() == ("removed",)
        assert db.execute("SELECT state FROM tasks WHERE revision_id = ?", [first]).fetchall() == [("aborted",)]
        assert db.execute("SELECT kind FROM revision_comments WHERE revision_id = ?", [first]).fetchall() == [("discarded",)]
        # a removed revision that still got an open task (as after the 2026-11-14 revival): discard closes it
        db.execute("UPDATE tasks SET state = 'pending' WHERE revision_id = ?", [first])
    out = service.run_control(run_id, "discard_revision", revision_id=first)
    assert out["note"] == "already removed" and out["aborted_tasks"] == 1
    with service._database() as db:  # nor is a discarded revision's aborted front_matter task settled
        (task,) = db.execute("SELECT task_id FROM tasks WHERE revision_id = ?", [first]).fetchone()
        db.execute("INSERT INTO tasks SELECT * REPLACE ('t_fm' AS task_id, 'front_matter' AS stage) FROM tasks WHERE task_id = ?", [task])
        db.execute("INSERT INTO run_tasks SELECT * REPLACE ('t_fm' AS task_id) FROM run_tasks WHERE task_id = ?", [task])
    service.maintain(run_id)
    with service._database() as db:
        assert db.execute("SELECT state FROM tasks WHERE task_id = 't_fm'").fetchone() == ("aborted",)
        assert db.execute("SELECT status FROM revisions WHERE revision_id = ?", [first]).fetchone() == ("removed",)

    again = service.legacy_rerun(publication_ids=["legacy_pub_a", "legacy_pub_b"], autopilot=False, dispatch="host")
    assert {s["publication_id"]: s["reason"] for s in again["skipped"]} == {"legacy_pub_b": "re-run already in flight"}
    assert len(again["revision_ids"]) == 1 and again["revision_ids"][0] not in {first, second}

    with service._corpus()._connection() as con:  # finalized (in the corpus): refused
        con.execute(
            "INSERT INTO publication_revisions(publication_id, revision_id, workflow_status, source_complete, artifact_sha256, provenance, finalized_at, status) "
            "VALUES ('legacy_pub_b', ?, 'finalized', true, 'x', CAST('{}' AS JSON), current_timestamp, 'active')", [second])
    with pytest.raises(Exception, match="finalized"):
        service.run_control(run_id, "discard_revision", revision_id=second)


def test_refused_below_schema_10(tmp_path: Path) -> None:
    service = IngestService(_corpus(tmp_path, target=9))
    with pytest.raises(Exception, match="schema >= 10"):
        service.legacy_rerun(autopilot=False, dispatch="host")
    with pytest.raises(Exception, match="schema >= 10"):
        service.import_legacy_target("legacy_pub_a")


# ---- end to end: legacy_rerun -> pipeline -> target finalize -> undo -> re-run -------------

import stat  # noqa: E402
import sys  # noqa: E402

from paperclaw_mcp import dispatch  # noqa: E402
from paperclaw_mcp.corpus import CorpusStore  # noqa: E402

import test_autopilot as ap  # noqa: E402
from test_finalize_links import _paper  # noqa: E402
from test_target_finalize import _seed_legacy  # noqa: E402

X = "legacy_pub_x"
FIXTURE = "01_author_year_trial"


def _start_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> IngestService:
    root = tmp_path / "root"
    wrapper = tmp_path / "fake_wrapper.py"
    # the fake worker looks its fixture up by source name; a legacy source has none -> pin it
    text = ap._WRAPPER.format(here=str(ap.HERE)).replace(
        'state["stem"] = _name.rsplit(".", 1)[0]', f'state["stem"] = {FIXTURE!r}')
    wrapper.write_text(text)
    script = tmp_path / "claude"
    script.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{wrapper}" "$@"\n')
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    for key, value in {"PAPERCLAW_PROJECT_ROOT": str(root), "PAPERCLAW_CLAUDE_BIN": str(script),
                       "PAPERCLAW_WORKER_STALL_SECONDS": "600", "PAPERCLAW_OFFER_SECONDS": "0"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(dispatch, "BACKOFF_SECONDS", 0.2)
    monkeypatch.setattr(dispatch, "POLL_SECONDS", 0.2)
    monkeypatch.setattr(dispatch, "STALL_SECONDS", 120.0)
    monkeypatch.delenv("PAPERCLAW_CORPUS_DATABASE", raising=False)
    monkeypatch.delenv("PAPERCLAW_AUTO_FINALIZE", raising=False)
    settings = Settings(root)
    service = IngestService(settings)
    store = CorpusStore(settings.corpus_database)
    _seed_legacy(store)
    with store._connection() as con:
        con.execute("UPDATE legacy_papers SET raw_text = ? WHERE paper_id = 'x'",
                    [(ap.FIXTURES / f"{FIXTURE}.txt").read_text(encoding="utf-8")])
    # a pipeline pub that one reference of the fixture paper can match
    seed = tmp_path / "seed"
    seed.mkdir()
    _paper(seed, "rev_ref", title="Fare timing and evening ridership in small transit systems")
    store.finalize_revision(workflow_db=seed / "workflow.duckdb", artifact_root=seed / "artifacts", revision_id="rev_ref")
    with store._connection() as con:  # make the pub look like the paper cited as "Dalen, Noor. 2022"
        con.execute("UPDATE publication_keys SET first_author = 'dalen', year = 2022 WHERE publication_id = 'pub_rev_ref'")
        con.execute("UPDATE publications SET authors = CAST('[\"Dalen, Noor\"]' AS JSON), year = 2022 WHERE publication_id = 'pub_rev_ref'")
    return service


def _q(service: IngestService, sql: str, params: list | None = None) -> list:
    with service._corpus()._read_connection() as con:
        return con.execute(sql, params or []).fetchall()


def test_legacy_rerun_end_to_end_undo_and_rerun(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    service = _start_env(tmp_path, monkeypatch)
    pub_before = _q(service, "SELECT title, authors, year FROM publications WHERE publication_id = ?", [X])
    reply = service.legacy_rerun(publication_ids=[X], autopilot=True, dispatch="server")
    run_id, (rev1,) = reply["run_id"], reply["revision_ids"]
    try:
        ap._wait(lambda: service.run_status(run_id)["state"] == "awaiting_finalize")
        service.run_authorize_finalize(run_id)
        ap._wait(lambda: len(ap._done_events(service, run_id)) == 1)
    finally:
        service.dispatcher.stop()
    assert _q(service, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [X]) == [(rev1,)]
    assert _q(service, "SELECT title, authors, year FROM publications WHERE publication_id = ?", [X]) == pub_before
    assert _q(service, "SELECT revision_id, status FROM publication_revisions WHERE publication_id = ? ORDER BY revision_id", [X]) == sorted(
        [("legacy:x", "active"), (rev1, "active")])
    assert _q(service, "SELECT count(*) FROM publication_revisions WHERE revision_id = ? AND previous_state IS NOT NULL", [rev1]) == [(1,)]
    assert _q(service, "SELECT count(*) FROM publication_revisions WHERE revision_id = ? AND json_extract_string(provenance, '$.origin') = 'legacy_rerun'", [rev1]) == [(1,)]
    for table in ("sections", "document_summaries"):
        assert {r[0] for r in _q(service, f"SELECT revision_id FROM {table} WHERE publication_id = ?", [X])} == {"legacy:x", rev1}
    assert {r[0] for r in _q(service, "SELECT revision_id FROM text_lines WHERE publication_id = ?", [X])} == {"legacy:x", rev1}
    # (reference linking to the pipeline pub is covered by test_target_finalize: the fake worker
    # harness yields year-only reference fields, so nothing can match here)
    assert service.legacy_rerun(publication_ids=[X], autopilot=False, dispatch="host")["revision_ids"] == []

    counts = lambda: [_q(service, f"SELECT count(*) FROM {t}")[0][0] for t in ("sections", "bibliography_references", "document_summaries", "publication_revisions", "reference_links")]
    before = counts()
    undo = service.legacy_rerun_undo([X])["results"][X]
    assert undo["ok"], undo
    assert _q(service, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [X]) == [("legacy:x",)]
    assert _q(service, "SELECT status FROM publication_revisions WHERE revision_id = ?", [rev1]) == [("retired",)]
    assert counts() == before
    # rev1 left the ingestion database when the next run was asked for (archived), so the corpus alone decides
    assert undo.get("run_db") == "not tracked"
    with service._database() as db:
        assert db.execute("SELECT outcome FROM archived_revisions WHERE revision_id = ?", [rev1]).fetchone() == ("published",)

    # same bytes again: a NEW revision (the retired one is not reused), and finalize switches again
    reply2 = service.legacy_rerun(publication_ids=[X], autopilot=True, dispatch="server")
    (rev2,) = reply2["revision_ids"]
    assert rev2 != rev1
    try:
        ap._wait(lambda: service.run_status(reply2["run_id"])["state"] == "awaiting_finalize")
        service.run_authorize_finalize(reply2["run_id"])
        ap._wait(lambda: len(ap._done_events(service, reply2["run_id"])) == 1)
    finally:
        service.dispatcher.stop()
    assert _q(service, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [X]) == [(rev2,)]
    assert dict(_q(service, "SELECT revision_id, status FROM publication_revisions WHERE publication_id = ?", [X])) == {
        "legacy:x": "active", rev1: "retired", rev2: "active"}


def test_redone_stage_keeps_the_target_also_after_the_old_revision_was_archived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_rerun_stage on a legacy re-run revision: the new revision still publishes as the legacy
    publication.  A revision made before the target was copied (no target of its own) inherits it
    from the revision it supersedes, also once that one left the ingestion database."""
    service = _start_env(tmp_path, monkeypatch)
    reply = service.legacy_rerun(publication_ids=[X], autopilot=True, dispatch="server")
    run_id, (rev1,) = reply["run_id"], reply["revision_ids"]

    def status(rev: str) -> tuple | None:
        with service._database() as db:
            return db.execute("SELECT status FROM revisions WHERE revision_id = ?", [rev]).fetchone()

    try:
        ap._wait(lambda: service.run_status(run_id)["state"] == "awaiting_finalize")
        rev2 = service.rerun_stage(run_id, rev1, "bibliography", strong=True)["new_revision_id"]
        with service._database() as db:
            assert db.execute("SELECT target_publication_id FROM revisions WHERE revision_id = ?", [rev2]).fetchone() == (X,)
            # as made before the fix: no target of its own
            db.execute("UPDATE revisions SET target_publication_id = NULL WHERE revision_id = ?", [rev2])
        service._archive_revision(rev1, "superseded", None)  # the superseded revision leaves the database
        assert status(rev1) is None
        ap._wait(lambda: (status(rev2) or ("",))[0].startswith("ready_to_finalize"))
        service.run_authorize_finalize(run_id)
        ap._wait(lambda: len(ap._done_events(service, run_id)) == 1)
    finally:
        service.dispatcher.stop()
    assert ap._kinds(service, run_id, "needs_review") == []
    assert _q(service, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [X]) == [(rev2,)]
    assert _q(service, "SELECT json_extract_string(provenance, '$.origin') FROM publication_revisions WHERE revision_id = ?", [rev2]) == [("legacy_rerun",)]
    assert _q(service, "SELECT count(*) FROM publications WHERE publication_id = ?", ["pub_" + rev2]) == [(0,)]
    undo = service.legacy_rerun_undo([X])["results"][X]
    assert undo["ok"] and "run_db" not in undo, undo  # tracked through the inherited target
    assert _q(service, "SELECT representative_revision_id FROM publications WHERE publication_id = ?", [X]) == [("legacy:x",)]

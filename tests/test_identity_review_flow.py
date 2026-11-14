"""Identity review workflow (step 9b) end to end on the synthetic legacy corpus with the real corpus functions:
maintenance run through the server dispatcher with a fake worker, apply, no-op re-apply, undo (new publications
retired and hidden from search), re-apply (revived), and the degrade and manual-decide paths."""
from __future__ import annotations

import json
import stat
import sys
import time
from pathlib import Path

import duckdb
import pytest

from paperclaw_mcp import identity_review_legacy as legacy
from paperclaw_mcp.config import Settings
from paperclaw_mcp.query import QueryService
from paperclaw_mcp.service import IngestService, ValidationError

sys.path.insert(0, str(Path(__file__).parent))
from fixtures.legacy_identity import build_corpus  # noqa: E402

KURZ = "arch:kurz_2008_urban|live:benjamini_1995_controlling"  # human queue: a route-A wrong alias
HANEL = "arch:hanel_2005_phase|live:feynman_1964_magnetic"  # llm queue: DOI collision
KURZ_PUB, HANEL_PUB = "legacy_pub_kurz_2008_urban", "legacy_pub_hanel_2005_phase"

# The fake worker decides by pair (handle -> pair_id from the run's assignment table): HANEL is a route-A different
# (doi), the biely pair is unsure, the escalated untitled pair is a different that the escalation turns into unsure,
# everything else is same/probable.
FAKE_WORKER = '''
import os, re, sys
from pathlib import Path
from paperclaw_mcp.config import Settings
from paperclaw_mcp.service import IngestService

DECISIONS = {"hanel_2005_phase": "[different] [doi]", "biely_2007_prisoner": "[unsure]", "untitled_2014_arch": "[different] [title]"}
task_id = re.search(r"task ID (\\S+) with", sys.argv[sys.argv.index("-p") + 1]).group(1)
service = IngestService(Settings(Path(os.environ["PAPERCLAW_PROJECT_ROOT"])))
task = service.get_task(task_id)
handles = re.findall(r"^@@(p\\d+)@@ A:", task["assignment"], re.M)
assert handles == task["handles"], (handles, task["handles"])
with service._database() as database:
    pair_of = dict(database.execute(
        """SELECT s.handle, s.pair_id FROM identity_assignments s JOIN tasks t
           ON t.revision_id = s.revision_id AND t.stage = s.stage WHERE t.task_id = ?""", [task_id]).fetchall())
lines = []
for handle in handles:
    pair_id = pair_of[handle]
    choice = next((v for k, v in DECISIONS.items() if pair_id.startswith(f"arch:{k}|")), "[same] [probable]")
    lines.append(f"@@{handle}@@ " + choice)
service.submit_task(task_id, "\\n".join(lines + ["DONE"]), task["claim_token"])
'''


def _connect(path: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(path), read_only=True)


def _search_ids(corpus: Path, query: str) -> set[str]:
    return {row[0] for row in QueryService(corpus).search(query, limit=100)["rows"]}


@pytest.fixture()
def env(tmp_path, monkeypatch):
    corpus = build_corpus(tmp_path)
    # Route A/C evidence (P0c) is read from a directory path default: point it at a copy owned by this test.
    p0c = tmp_path / "p0c"
    (p0c / "scratch").mkdir(parents=True)
    (p0c / "scratch" / "doi_ownership.json").write_text(json.dumps([
        {"archive_id": "hanel_2005_phase", "canonical_id": "feynman_1964_magnetic", "owner": "archive_first"}]))
    monkeypatch.setattr(legacy, "DEFAULT_P0C_DIR", p0c)
    root = tmp_path / "root"
    script = tmp_path / "worker.py"
    script.write_text(FAKE_WORKER)
    claude = tmp_path / "claude"
    claude.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n')
    claude.chmod(claude.stat().st_mode | stat.S_IEXEC)
    for key, value in {"PAPERCLAW_PROJECT_ROOT": str(root), "PAPERCLAW_CORPUS_DATABASE": str(corpus),
                       "PAPERCLAW_CLAUDE_BIN": str(claude)}.items():
        monkeypatch.setenv(key, value)
    return IngestService(Settings(root)), corpus


def test_identity_run_through_dispatcher_apply_and_undo(env) -> None:
    service, corpus = env
    report = service.identity_review(dry_run=True)
    assert report["pairs"] == 20 and report["llm_tasks"] == 1
    assert report["queues"] == {"llm": 9, "auto": 10, "human": 1}
    with service._database() as database:
        assert database.execute("SELECT count(*) FROM revisions").fetchone()[0] == 0

    run = service.identity_review(dry_run=False, dispatch="server")
    run_id = run["run_id"]
    deadline, text = time.monotonic() + 60, ""
    try:
        while time.monotonic() < deadline:
            text = service.ingest_continue(run_id, [], wait_seconds=5)
            if text.rsplit("next: ", 1)[-1].strip() != "poll":
                break
    finally:
        service.dispatcher.stop()
    assert text.rsplit("next: ", 1)[-1].strip() == "done", text
    with service._database() as database:
        assert {r[0] for r in database.execute("SELECT state FROM tasks").fetchall()} == {"accepted"}
        origins = dict(database.execute("SELECT origin, count(*) FROM identity_decisions GROUP BY origin").fetchall())
    assert origins == {"worker": 9, "auto": 10}

    # The pseudo-revision is never finalizable.
    with pytest.raises(Exception):
        service.finalize_revision(run["revision_id"])
    view = service.review_detail(run_id, view="identity")
    assert view["counts"] == {"human": 1, "unsure": 1, "escalate": 1}, view["counts"]

    # The reviewer settles the human-queue wrong alias by hand (route-A different: its legacy_id moves).
    service.identity_review_decide(KURZ, "different", reason="title", run_id=run_id)
    applied = service.identity_review_apply(run_id)
    batch_id, counts = applied["batch_id"], applied["counts"]
    assert batch_id == "identity_" + run_id and applied["decisions"] == 20
    assert counts["reviews"] == 20 and counts["skipped_noop"] == 0 and counts["new_pubs"] == 5
    assert counts["pending_human"] == 2  # the biely unsure and the escalated untitled pair

    con = _connect(corpus)
    try:
        assert con.execute("SELECT COUNT(*) FROM identity_reviews WHERE batch_id = ? AND status = 'accepted'", [batch_id]).fetchone() == (20,)
        assert con.execute("SELECT origin FROM identity_reviews WHERE pair_id = ? AND status = 'accepted'", [KURZ]).fetchone() == ("manual",)
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [KURZ_PUB]).fetchone() == ("legacy_owned",)
        # the archive-only side of the DOI split has no data of its own: a stub (KURZ has an abstract and text)
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [HANEL_PUB]).fetchone() == ("legacy_stub",)
        identifiers = set(con.execute("SELECT publication_id, scheme, value FROM publication_identifiers").fetchall())
        assert (KURZ_PUB, "legacy_id", "kurz_2008_urban") in identifiers
        assert ("legacy_pub_benjamini_1995_controlling", "legacy_id", "kurz_2008_urban") not in identifiers
        assert (HANEL_PUB, "doi", "10.1000/shared") in identifiers
        relations = {(a, b, k) for a, b, k in con.execute(
            "SELECT publication_id, related_publication_id, kind FROM publication_relations WHERE status = 'accepted'").fetchall()}
        assert (KURZ_PUB, "legacy_pub_benjamini_1995_controlling", "legacy_alias_reviewed") in relations
        assert len(relations) == counts["relations"]
    finally:
        con.close()
    assert KURZ_PUB in _search_ids(corpus, "Urban park")

    # re-apply: every decision is already stored, so nothing is written
    again = service.identity_review_apply(run_id)["counts"]
    assert again["skipped_noop"] == 20 and again["reviews"] == 0 and again["relations"] == 0 and again["new_pubs"] == 0

    # undo: relations and moves are superseded, the new publications are retired (never deleted) and leave search
    undone = service.identity_review_undo(batch_id)
    assert undone["counts"]["new_pubs"] == 5 and undone["counts"]["reviews"] == 20
    con = _connect(corpus)
    try:
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [KURZ_PUB]).fetchone() == ("retired",)
        assert con.execute("SELECT state FROM publications WHERE publication_id = ?", [HANEL_PUB]).fetchone() == ("retired",)
        assert con.execute("SELECT COUNT(*) FROM publication_relations WHERE status = 'accepted' AND batch_id = ?", [batch_id]).fetchone() == (0,)
    finally:
        con.close()
    assert KURZ_PUB not in _search_ids(corpus, "Urban park")
    assert KURZ_PUB not in {row[0] for row in service._corpus().search_columnar("Urban park", limit=100, exclude_states=["retired"])["rows"]}
    # an exact-id lookup still answers (audit), and its state says why it is retired
    assert QueryService(corpus).publication(KURZ_PUB)["state"] == "retired"
    with service._database() as database:
        assert database.execute("SELECT state FROM identity_batches WHERE batch_id = ?", [batch_id]).fetchone() == ("undone",)

    # re-apply after undo revives the same publications and accepted view
    revived = service.identity_review_apply(run_id)["counts"]
    assert revived["reviews"] == 20 and revived["new_pubs"] == 5
    assert KURZ_PUB in _search_ids(corpus, "Urban park")


def test_identity_degrade_and_manual_decide(env) -> None:
    service, corpus = env
    run = service.identity_review(dry_run=False, dispatch="host")
    run_id = run["run_id"]
    with pytest.raises(ValidationError, match="undecided"):
        service.identity_review_apply(run_id)
    task_id = service.ready_tasks([run_id])[0]["task_id"]
    for attempt in range(8):
        task = service.get_task(task_id)
        reply = service.submit_task(task_id, "garbage", task["claim_token"])
        assert reply["outcome"] == ("retry_required" if attempt < 7 else "accepted_with_warnings"), reply
    with service._database() as database:
        rows = database.execute("SELECT decision, origin FROM identity_decisions WHERE origin = 'degraded'").fetchall()
    assert len(rows) == 9 and set(rows) == {("unsure", "degraded")}

    # a manual decision replaces the degraded unsure and is what the apply writes
    service.identity_review_decide(HANEL, "same", "probable", run_id=run_id)
    applied = service.identity_review_apply(run_id)
    assert applied["counts"]["reviews"] == 20
    con = _connect(corpus)
    try:
        assert con.execute("SELECT decision, confidence, origin FROM identity_reviews WHERE pair_id = ? AND status = 'accepted'",
                           [HANEL]).fetchone() == ("same", "probable", "manual")
    finally:
        con.close()
    with pytest.raises(ValidationError):
        service.identity_review_decide(HANEL, "different", None, "nonsense", run_id=run_id)

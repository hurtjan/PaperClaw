"""A finished paper leaves the ingestion database; its rows live on in its artifact folder.

One synthetic four-paper run (the matching-stage documents, which cite each other) is finalized
half, archived, then finalized to the end; the links must come out as in a run that was never
archived.
"""
from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from paperclaw_mcp import ingest_store
from paperclaw_mcp.database import compact_database, connect
from paperclaw_mcp.service_archive import STATE_FILE

from test_matching_stage import _drive, _rows

_PER_REVISION = ("tasks", "match_candidates", "match_assignments", "match_decisions")


def _corpus_rows(session: dict[str, Any], sql: str) -> list[tuple]:
    with session["service"]._corpus()._read_connection() as con:
        return con.execute(sql).fetchall()


def _links(session: dict[str, Any]) -> list[tuple]:
    """(citing source name, reference title, cited source name) of every accepted link."""
    name = {f"pub_{revision}": slug for slug, revision in session["revisions"].items()}
    rows = _corpus_rows(
        session,
        """SELECT b.publication_id, l.accepted_reference_id, l.publication_id
           FROM reference_links l JOIN bibliography_references b ON b.reference_id = l.accepted_reference_id
           WHERE l.status = 'accepted'""",
    )
    return sorted((name[a], reference.split("_")[-1], name[c]) for a, reference, c in rows)


def _count(session: dict[str, Any], table: str, revision_id: str) -> int:
    return _rows(session, f"SELECT count(*) FROM {table} WHERE revision_id = ?", [revision_id])[0][0]


def test_finished_papers_leave_the_database_and_later_links_still_form(tmp_path: Path) -> None:
    control = _drive(tmp_path / "control")
    for slug in ("d1", "d2", "d3", "d4"):
        control["service"].finalize_revision(control["revisions"][slug])
    expected = _links(control)
    assert expected, "the fixture run must produce links between its papers"

    session = _drive(tmp_path / "archived")
    service, revisions = session["service"], session["revisions"]
    first, second = revisions["d1"], revisions["d2"]
    before = {table: _count(session, table, first) for table in _PER_REVISION}  # as the run left it
    for revision in (first, second):
        service.finalize_revision(revision)

    # Finalize wrote the paper's rows to its folder, with the texts it then cleared.
    state = json.loads(gzip.open(service.store.revision_path(first, STATE_FILE), "rt", encoding="utf-8").read())
    submissions = state["at_finalize"]["task_submissions"]
    assert any(row[submissions["columns"].index("content")] for row in submissions["rows"])
    assert _rows(session, "SELECT count(*) FROM task_submissions s JOIN tasks t ON t.task_id = s.task_id "
                          "WHERE t.revision_id = ? AND s.content <> ''", [first]) == [(0,)]

    result = service.archive_finished()
    assert result["archived"] == {"published": 2}

    # The two published papers are gone from every table; the two waiting ones are untouched.
    for revision in (first, second):
        for table in (*_PER_REVISION, "revisions"):
            assert _count(session, table, revision) == 0, table
    assert _rows(session, "SELECT count(*) FROM tasks t LEFT JOIN revisions r ON r.revision_id = t.revision_id "
                          "WHERE r.revision_id IS NULL") == [(0,)]
    assert _rows(session, "SELECT count(*) FROM run_tasks rt LEFT JOIN tasks t ON t.task_id = rt.task_id "
                          "WHERE t.task_id IS NULL") == [(0,)]
    assert sorted(r[0] for r in _rows(session, "SELECT revision_id FROM revisions")) == sorted(
        [revisions["d3"], revisions["d4"]])
    assert sorted(_rows(session, "SELECT revision_id, outcome, publication_id FROM archived_revisions")) == sorted(
        [(first, "published", f"pub_{first}"), (second, "published", f"pub_{second}")])

    # Views of the run and of an archived revision still answer.
    assert service.ingest_status(session["run_id"])["run_id"] == session["run_id"]
    again = service.finalize_revision(first)
    assert again["state"] == "already_finalized" and again["publication_id"] == f"pub_{first}"

    # The same file dropped into the inbox again is not imported.
    (service.settings.inbox / "d1.pdf").write_bytes(b"d1")
    service.ingest()
    assert sorted(r[0] for r in _rows(session, "SELECT revision_id FROM revisions")) == sorted(
        [revisions["d3"], revisions["d4"]])

    # The remaining papers finalize and link to the archived ones exactly as without archiving.
    for slug in ("d3", "d4"):
        service.finalize_revision(revisions[slug])
    assert _links(session) == expected

    # A second pass takes the rest, and the rows can be put back, with what finalize cleared.
    assert service.archive_finished()["archived"] == {"published": 2}
    assert _rows(session, "SELECT count(*) FROM revisions") == [(0,)]
    assert _rows(session, "SELECT count(*) FROM match_decisions") == [(0,)]
    restored = service.restore_archived(first)
    assert restored["restored"]["tasks"] == before["tasks"]
    assert {table: _count(session, table, first) for table in _PER_REVISION} == before
    assert _rows(session, "SELECT count(*) FROM task_submissions s JOIN tasks t ON t.task_id = s.task_id "
                          "WHERE t.revision_id = ? AND s.content <> ''", [first])[0][0] > 0
    assert _rows(session, "SELECT count(*) FROM archived_revisions WHERE revision_id = ?", [first]) == [(0,)]


def test_a_working_run_keeps_its_papers(tmp_path: Path) -> None:
    session = _drive(tmp_path, answer_matching=False)  # a matching task is still pending
    service = session["service"]
    database = connect(session["database"])
    try:
        assert ingest_store.archive_candidates(database) == []
    finally:
        database.close()
    assert service.archive_finished()["archived"] == {}


def test_compaction_keeps_every_row(tmp_path: Path) -> None:
    session = _drive(tmp_path)
    service = session["service"]
    for revision in session["revisions"].values():
        service.finalize_revision(revision)
    service.archive_finished(compact=False)
    counts = {t: _rows(session, f'SELECT count(*) FROM "{t}"')[0][0] for t in ("ingest_runs", "archived_revisions")}
    result = compact_database(session["database"], min_free_bytes=0)
    assert result["compacted"] and result["bytes"] <= result["bytes_before"]
    assert {t: _rows(session, f'SELECT count(*) FROM "{t}"')[0][0] for t in counts} == counts
    assert service.ingest_status(session["run_id"])["run_id"] == session["run_id"]


def test_an_undone_publication_is_archived_as_retired(tmp_path: Path) -> None:
    session = _drive(tmp_path)
    service, revisions = session["service"], session["revisions"]
    for revision in revisions.values():
        service.finalize_revision(revision)
    with service._corpus()._connection() as con:  # what legacy_rerun_undo leaves behind
        con.execute("UPDATE publication_revisions SET status = 'retired' WHERE revision_id = ?", [revisions["d1"]])
    assert service.archive_finished(compact=False)["archived"] == {"published": 3, "retired": 1}
    assert _rows(session, "SELECT outcome FROM archived_revisions WHERE revision_id = ?", [revisions["d1"]]) == [("retired",)]
    assert _rows(session, "SELECT count(*) FROM revisions") == [(0,)]

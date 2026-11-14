"""Forward matching stage over the d1-d4 cross-citing documents.

Link-only: matching writes frozen offers and decisions to the workflow
database and a write-once ``matches.json``; it never creates a paper row.
Scenarios (each paper cites one other):
  d1 -> d2  exact title, all authors            (auto, same-run ``rev:`` target)
  d2 -> d1  exact title, all authors, DOI entry (auto, same-run ``rev:`` target)
  d3 -> d1  fuzzy title variant, year - 1       (worker band)
  d4 -> --  shares only its first author        (no candidate, no link)
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import duckdb
import pytest

from fm_helpers import answer_front_matter
from paperclaw_mcp import corpus as corpus_module
from paperclaw_mcp.config import Settings
from paperclaw_mcp.corpus import CorpusStore, write_publication_keys
from paperclaw_mcp.database import connect
from paperclaw_mcp.service import ExtractedPdf, IngestService

FIXTURES = Path(__file__).parent / "fixtures" / "matching_docs"
DOCS = ("d1", "d2", "d3", "d4")

SPECS: dict[str, dict[str, Any]] = {
    "d1": {
        "title": "Late-Shift Transit Reliability and Fare Credits",
        "authors": ["Voss, Elian", "Ilyas, Maren", "Nadir, Priya"],
        "year": 2026,
        "citation": "(Ilyas, Reeve, and Sato 2026)",
        "entry": {
            "title": "Platform Signage and Evening Boarding Accuracy",
            "authors": ["Ilyas, Maren", "Reeve, Tomas", "Sato, Lian"],
            "year": 2026,
            "doi": None,
        },
    },
    "d2": {
        "title": "Platform Signage and Evening Boarding Accuracy",
        "authors": ["Ilyas, Maren", "Reeve, Tomas", "Sato, Lian"],
        "year": 2026,
        "citation": "(Voss, Ilyas, and Nadir 2026)",
        "entry": {
            "title": "Late-Shift Transit Reliability and Fare Credits",
            "authors": ["Voss, Elian", "Ilyas, Maren", "Nadir, Priya"],
            "year": 2026,
            "doi": "10.5555/imagined.lstr.2026.7",
        },
    },
    "d3": {
        "title": "Evening Service Cuts and Boarding Profile Recovery",
        "authors": ["Reeve, Tomas", "Sato, Lian"],
        "year": 2026,
        "citation": "(Voss and Ilyas 2025)",
        "entry": {
            "title": "Late-Shift Transit Reliability and Fare Credit Scheme",
            "authors": ["Voss, Elian", "Ilyas, Maren"],
            "year": 2025,
            "doi": None,
        },
    },
    "d4": {
        "title": "Depot Weather Delays and Driver Overtime",
        "authors": ["Voss, Elena", "Reyes, Omar"],
        "year": 2026,
        "citation": "(Voss 2026)",
        "entry": {
            "title": "Depot Benchmarking Notes on Vehicle Cleaning",
            "authors": ["Voss, Elian"],
            "year": 2026,
            "doi": None,
        },
    },
}


# Harness

def _body(slug: str) -> str:
    return (FIXTURES / f"{slug}.txt").read_text(encoding="utf-8")


def _lines(slug: str) -> list[str]:
    return _body(slug).split("\n")


def _line_of(slug: str, text: str) -> int:
    return _lines(slug).index(text) + 1


def _entry_line(slug: str) -> int:
    lines = _lines(slug)
    start = lines.index("References") + 1
    entries = [
        index for index, line in enumerate(lines[start:], start + 1) if line.strip()
    ]
    assert len(entries) == 1, (slug, entries)
    return entries[0]


def _find_outside(
    printed: str,
    value: str,
    used: list[tuple[int, int]],
) -> tuple[int, int] | None:
    start = 0
    while True:
        found = printed.find(value, start)
        if found < 0:
            return None
        end = found + len(value)
        if all(end <= lower or found >= upper for lower, upper in used):
            return found, end
        start = found + 1


def _mark(printed: str, fields: list[tuple[str, str]]) -> str:
    """Wrap each field value in its pc-* marker without changing visible text."""
    used: list[tuple[int, int]] = []
    spans: list[tuple[int, int, str, str]] = []
    for tag, value in fields:
        placement = _find_outside(printed, value, used)
        assert placement is not None, (tag, value, printed)
        used.append(placement)
        spans.append((placement[0], placement[1], tag, value))
    spans.sort()
    out: list[str] = []
    cursor = 0
    for start, end, tag, value in spans:
        out.append(printed[cursor:start])
        out.append(f"<pc-{tag}>{value}</pc-{tag}>")
        cursor = end
    out.append(printed[cursor:])
    return "".join(out)


def _service(root: Path, slugs: tuple[str, ...] = DOCS) -> IngestService:
    service = IngestService(Settings(root))
    bodies = {slug.encode(): _body(slug) for slug in slugs}
    service._extract_pdf = lambda content: ExtractedPdf(  # type: ignore[method-assign]
        text=bodies[content],
        page_count=1,
        extractor="fixture",
        extractor_version="1",
    )
    for slug in slugs:
        (service.settings.inbox / f"{slug}.pdf").write_bytes(slug.encode())
    return service


def _submit(
    service: IngestService,
    task_id: str,
    content: str,
    task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if task is None:
        task = service.get_task(task_id)
    assert "claim_token" in task, task
    return service.submit_task(task_id, content, task["claim_token"])


def _structure_fragment(slug: str) -> str:
    spec = SPECS[slug]
    lines = _lines(slug)
    entry_line = _entry_line(slug)
    parts = [
        f"@@ [L{_line_of(slug, spec['title'])}] @@",
        f"<pc-title>{spec['title']}</pc-title>",
    ]
    for author in spec["authors"]:
        parts += [
            f"@@ [L{_line_of(slug, author)}] @@",
            f"<pc-author>{author}</pc-author>",
        ]
    parts += [
        f"@@ [L{_line_of(slug, str(spec['year']))}] @@",
        f"<pc-year>{spec['year']}</pc-year>",
        f"@@ [L{_line_of(slug, 'References')}] @@",
        '<pc-bibliography type="author_year"><pc-heading>References</pc-heading>',
        f"@@ [L{entry_line}] @@",
        lines[entry_line - 1] + "</pc-bibliography>",
    ]
    return "\n".join(parts)


def _enrichment_fragment(slug: str, handle: str) -> str:
    spec = SPECS[slug]
    entry = spec["entry"]
    fields: list[tuple[str, str]] = [("title", entry["title"])]
    fields += [("author", author) for author in entry["authors"]]
    if entry["doi"]:
        fields.append(("doi", entry["doi"]))
    fields.append(("year", str(entry["year"])))
    entry_line = _entry_line(slug)
    return (
        f"@@ [L{entry_line}] @@\n"
        f'<pc-bib id="{handle}">'
        f"{_mark(_lines(slug)[entry_line - 1], fields)}</pc-bib>"
    )


def _citation_fragment(slug: str, task: dict[str, Any]) -> str:
    lines = _lines(slug)
    visible = SPECS[slug]["citation"]
    line_number = next(
        index + 1 for index, text in enumerate(lines) if visible in text
    )
    marked = lines[line_number - 1].replace(
        visible,
        f'<pc-cite ref="{task["bibliography"]["references"][0]["id"]}">{visible}</pc-cite>',
    )
    return f"@@ [L{line_number}] @@\n{marked}"




def _answer(service: IngestService, task: dict[str, Any], slug: str) -> None:
    """Answer one ready non-matching task the way a coordinator's worker would."""
    stage = task["stage"]
    if stage == "structure":
        result = _submit(service, task["task_id"], _structure_fragment(slug))
        assert result["outcome"] == "accepted", result
    elif stage == "bibliography" and task["phase"] == "index":
        entry_line = _entry_line(slug)
        result = _submit(
            service,
            task["task_id"],
            f"@@ [L{entry_line}] @@\n"
            f'<pc-bib id="proposed">{_lines(slug)[entry_line - 1]}</pc-bib>',
        )
        assert result["outcome"] == "continue", result
    elif stage == "bibliography":
        records = json.loads(
            service.store.read_text(task["revision_id"], "bibliography.indexed.records.json")
        )
        handle = records["references"][0]["handle"]
        result = _submit(service, task["task_id"], _enrichment_fragment(slug, handle))
        assert result["outcome"] in {"accepted", "accepted_with_warnings"}, result
    elif stage == "citations":
        claimed = service.get_task(task["task_id"])
        result = _submit(service, task["task_id"], _citation_fragment(slug, claimed), claimed)
        assert result["outcome"] in {"accepted", "accepted_with_warnings"}, result
    elif stage == "front_matter":
        answer_front_matter(service, task["task_id"])
    else:
        raise AssertionError(f"unexpected stage {stage}")


def _worker_lines(claimed: dict[str, Any]) -> str:
    """Match every handle to its best offer as ``[probable]``."""
    lines = [
        f"@@{handle}@@ [match] @@{offers[0]['target_id']}@@ [probable]"
        for handle, offers in claimed["candidates"].items()
        if offers
    ]
    return "\n".join([*lines, "DONE"]) + "\n"


def _degrade_enrichment(service: IngestService, task: dict[str, Any]) -> None:
    """Close a context/summary task with its server-degraded empty result."""
    with service._database() as database:
        database.execute(
            "UPDATE tasks SET max_attempts = 1 WHERE task_id = ?", [task["task_id"]]
        )
    claimed = service.get_task(task["task_id"])
    result = service.submit_task(task["task_id"], "{}", claimed["claim_token"])
    assert result["outcome"] in {"accepted", "accepted_with_warnings"}, result


def _drive(
    root: Path,
    *,
    slugs: tuple[str, ...] = DOCS,
    answer_matching: bool = True,
    service: IngestService | None = None,
) -> dict[str, Any]:
    service = service or _service(root, slugs)
    run = service.ingest()
    return _continue(service, run["run_id"], slugs, answer_matching=answer_matching)


def _continue(
    service: IngestService,
    run_id: str,
    slugs: tuple[str, ...],
    *,
    answer_matching: bool,
) -> dict[str, Any]:
    database = connect(service.settings.database)
    try:
        rows = database.execute(
            "SELECT r.revision_id, s.source_name FROM revisions r JOIN sources s ON s.source_id = r.source_id"
        ).fetchall()
    finally:
        database.close()
    revisions = {name.removesuffix(".pdf"): revision_id for revision_id, name in rows}
    slug_of = {revision_id: slug for slug, revision_id in revisions.items()}
    while True:
        pending = service.ready_tasks()
        enrichment = [t for t in pending if t["stage"] in {"citation_contexts", "summaries"}]
        review = [t for t in pending if t["stage"] == "matching"]
        wave = [t for t in pending if t not in enrichment and t not in review]
        if wave:
            for task in wave:
                _answer(service, task, slug_of[task["revision_id"]])
        elif review and answer_matching:
            for task in review:
                claimed = service.get_task(task["task_id"])
                result = service.submit_task(
                    task["task_id"], _worker_lines(claimed), claimed["claim_token"]
                )
                assert result["outcome"] in {"accepted", "accepted_with_warnings"}, result
        elif enrichment:
            for task in enrichment:
                _degrade_enrichment(service, task)
        else:
            break
    return {
        "service": service,
        "run_id": run_id,
        "revisions": revisions,
        "database": service.settings.database,
    }


# ---------------------------------------------------------------------------
# Helpers over the workflow database and corpus
# ---------------------------------------------------------------------------


def _rows(session: dict[str, Any], sql: str, params: list[Any] | None = None) -> list[tuple]:
    database = connect(session["database"])
    try:
        return database.execute(sql, params or []).fetchall()
    finally:
        database.close()


def _decisions(session: dict[str, Any], slug: str) -> dict[str, dict[str, Any]]:
    rows = _rows(
        session,
        """SELECT direction, item_id, decision, target_id, origin, confidence, score
           FROM match_decisions WHERE revision_id = ?""",
        [session["revisions"][slug]],
    )
    return {
        direction: {
            "item": item,
            "decision": decision,
            "target": target,
            "origin": origin,
            "confidence": confidence,
            "score": score,
        }
        for direction, item, decision, target, origin, confidence, score in rows
    }


def _matches(session: dict[str, Any], slug: str) -> dict[str, Any]:
    service: IngestService = session["service"]
    return json.loads(service.store.read_text(session["revisions"][slug], "matches.json"))


def _status(session: dict[str, Any], slug: str) -> str:
    return _rows(
        session,
        "SELECT status FROM revisions WHERE revision_id = ?",
        [session["revisions"][slug]],
    )[0][0]


def _matching_tasks(session: dict[str, Any], slug: str) -> list[tuple]:
    return _rows(
        session,
        "SELECT task_id, state, attempts FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%'",
        [session["revisions"][slug]],
    )


def _seed_corpus(path: Path, publications: list[dict[str, Any]]) -> CorpusStore:
    """A schema-v2 corpus holding bare publications with blocking keys."""
    store = CorpusStore(path)
    with store._connection() as con:
        for item in publications:
            con.execute(
                """INSERT INTO publications(publication_id, representative_revision_id,
                       title, authors, year, state, manifest)
                   VALUES (?, ?, ?, ?, ?, 'finalized', '{}')""",
                [
                    item["id"],
                    "rev_" + item["id"],
                    item["title"],
                    json.dumps(item["authors"]),
                    item["year"],
                ],
            )
            write_publication_keys(con, item["id"], item["title"], item["authors"], item["year"])
            for scheme, value in item.get("identifiers", {}).items():
                con.execute(
                    "INSERT INTO publication_identifiers(publication_id, scheme, value) VALUES (?, ?, ?)",
                    [item["id"], scheme, value],
                )
    return store


# ---------------------------------------------------------------------------
# Same-run scenarios: auto, worker, none
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def converged(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    session = _drive(tmp_path_factory.mktemp("matching-converged"))
    assert session["service"].ingest_status(session["run_id"])["state"] == "completed"
    return session


@pytest.fixture
def fresh(tmp_path: Path) -> dict[str, Any]:
    """Same documents, stopped with the worker-band matching task pending."""
    return _drive(tmp_path, answer_matching=False)


def test_auto_matches_resolve_to_same_run_revisions(converged: dict[str, Any]) -> None:
    d1, d2 = converged["revisions"]["d1"], converged["revisions"]["d2"]
    forward = _decisions(converged, "d1")["forward"]
    assert (forward["decision"], forward["origin"]) == ("match", "auto")
    assert forward["target"] == f"rev:{d2}"
    assert forward["confidence"] == "exact"
    assert forward["score"] >= 6.0
    assert _decisions(converged, "d2")["forward"]["target"] == f"rev:{d1}"
    assert _matching_tasks(converged, "d1") == []


def test_worker_band_match_is_recorded_with_worker_origin(converged: dict[str, Any]) -> None:
    d1 = converged["revisions"]["d1"]
    forward = _decisions(converged, "d3")["forward"]
    assert (forward["decision"], forward["origin"], forward["confidence"]) == (
        "match",
        "worker",
        "probable",
    )
    assert forward["target"] == f"rev:{d1}"
    assert 3.5 <= forward["score"] < 6.0
    assert [(row[1]) for row in _matching_tasks(converged, "d3")] == ["accepted"]


def test_shared_first_author_only_gets_no_link(converged: dict[str, Any]) -> None:
    forward = _decisions(converged, "d4")["forward"]
    assert (forward["decision"], forward["origin"], forward["target"]) == ("none", "auto", None)
    assert _matching_tasks(converged, "d4") == []
    assert _matches(converged, "d4")["summary"]["unmatched"] == 1


def test_self_decision_exists_for_every_paper_and_none_matches(converged: dict[str, Any]) -> None:
    for slug in DOCS:
        own = _decisions(converged, slug)["self"]
        assert (own["item"], own["decision"], own["target"]) == ("self", "none", None)


def test_matches_json_manifest_and_status(converged: dict[str, Any]) -> None:
    service: IngestService = converged["service"]
    for slug in DOCS:
        revision = converged["revisions"][slug]
        assert _status(converged, slug) in {"ready_to_finalize", "ready_to_finalize_with_warnings"}
        manifest = json.loads(service.store.read_text(revision, "manifest.json"))
        assert manifest["stages"]["matching"] == "accepted"
        assert "matches" in manifest["artifacts"]
        assert manifest["matches"] == _matches(converged, slug)["summary"]
    summary = _matches(converged, "d3")["summary"]
    assert (summary["matched"], summary["worker"], summary["probable"]) == (1, 1, 1)
    assert _matches(converged, "d3")["decisions"][1]["handle"].startswith("bib_")


def test_no_rows_are_created_for_unmatched_references(converged: dict[str, Any]) -> None:
    tables = {row[0] for row in _rows(converged, "SELECT table_name FROM information_schema.tables")}
    assert not tables & {"papers", "paper_authors"}
    assert not CorpusStore(converged["service"].settings.corpus_database).path.exists()


def test_review_lists_probable_matches_and_counts(converged: dict[str, Any]) -> None:
    status = converged["service"].ingest_status(converged["run_id"], full_review=True)
    entries = {item["revision_id"]: item for item in status["review"]}
    d3 = entries[converged["revisions"]["d3"]]["matches"]
    assert d3["counts"] == {"auto_none": 1, "worker_match": 1}
    assert [item["target_id"] for item in d3["probable"]] == [f"rev:{converged['revisions']['d1']}"]
    assert "self" not in d3  # no self match: omitted


def test_matching_task_payload_and_tier(fresh: dict[str, Any]) -> None:
    service: IngestService = fresh["service"]
    status = service.ingest_status(fresh["run_id"], verbose=True)  # compact entries carry no stage
    ready = [task for task in status["ready_tasks"] if task["stage"] == "matching"]
    assert [task["worker_agent"] for task in ready] == ["paperclaw-worker-standard"]
    claimed = service.get_task(ready[0]["task_id"])
    assert claimed["response_format"] == "decision_lines"
    assert "accepted_fragment_count" not in claimed  # zero is omitted
    (reference,) = claimed["references"]
    assert reference["printed_text"].startswith("Voss, Elian")
    assert reference["fields"]["year"] == 2025
    handle = reference["handle"]
    (offer,) = claimed["candidates"][handle]
    assert offer["target_id"] == f"rev:{fresh['revisions']['d1']}"
    assert {"score", "signals", "title_sim_band", "authors_shared", "year_diff", "title", "authors", "year", "doi", "rank"} <= set(offer)
    # read_task_lines stays inside the reference's source line.
    first = reference["source_units"][0]
    line = int(first[1:])
    assert f"L{line}\t" in service.read_task_lines(ready[0]["task_id"], line, line, claimed["claim_token"])
    assert "context-only" in service.read_task_lines(ready[0]["task_id"], 1, 1, claimed["claim_token"]).split("\n")[0]


def test_unoffered_target_is_rejected_then_retry_accepts(fresh: dict[str, Any]) -> None:
    service: IngestService = fresh["service"]
    (task,) = [t for t in service.ready_tasks() if t["stage"] == "matching"]
    claimed = service.get_task(task["task_id"])
    handle = claimed["references"][0]["handle"]
    other = f"rev:{fresh['revisions']['d4']}"
    result = service.submit_task(
        task["task_id"], f"@@{handle}@@ [match] @@{other}@@ [exact]\n", claimed["claim_token"]
    )
    assert result["outcome"] == "retry_required"
    assert result["diagnostics"][0]["line"] == handle
    assert _decisions(fresh, "d3").get("forward") is None  # nothing recorded yet
    retry = service.get_task(task["task_id"])
    assert retry["previous_attempt"]["diagnostics"]
    accepted = service.submit_task(task["task_id"], f"@@{handle}@@ [no]\nDONE\n", retry["claim_token"])
    assert accepted["outcome"] == "accepted"
    assert accepted["artifact"] == "matches.json"
    forward = _decisions(fresh, "d3")["forward"]
    assert (forward["decision"], forward["origin"], forward["target"]) == ("none", "worker", None)


def test_missing_and_malformed_lines_are_rejected(fresh: dict[str, Any]) -> None:
    service: IngestService = fresh["service"]
    (task,) = [t for t in service.ready_tasks() if t["stage"] == "matching"]
    claimed = service.get_task(task["task_id"])
    result = service.submit_task(task["task_id"], "DONE\n", claimed["claim_token"])
    assert result["outcome"] == "retry_required"
    assert any("decision" in item["instruction"] for item in result["diagnostics"])
    assert _matching_tasks(fresh, "d3")[0][1] == "running"  # claim stays open


def test_exhausted_attempts_degrade_to_server_decision(fresh: dict[str, Any]) -> None:
    service: IngestService = fresh["service"]
    (task,) = [t for t in service.ready_tasks() if t["stage"] == "matching"]
    with service._database() as database:
        database.execute("UPDATE tasks SET max_attempts = 2 WHERE task_id = ?", [task["task_id"]])
    for attempt in range(2):
        claimed = service.get_task(task["task_id"])
        result = service.submit_task(task["task_id"], "garbage\n", claimed["claim_token"])
    assert result["outcome"] in {"accepted", "accepted_with_warnings"}
    forward = _decisions(fresh, "d3")["forward"]
    assert (forward["origin"], forward["decision"]) == ("degraded", "none")  # stored score < 6.0
    assert _status(fresh, "d3") != "matching_pending"
    assert _matches(fresh, "d3")["document"]["status"] == "complete_with_degraded"
    review = [i for i in service.ingest_status(fresh["run_id"], full_review=True)["review"] if i["revision_id"] == fresh["revisions"]["d3"]]
    assert any("retries_exhausted" in issue["resolutions"] for issue in review[0]["issues"])


def test_degrade_keeps_valid_worker_lines_and_decisive_scores_match(fresh: dict[str, Any]) -> None:
    service: IngestService = fresh["service"]
    (task,) = [t for t in service.ready_tasks() if t["stage"] == "matching"]
    with service._database() as database:
        database.execute("UPDATE tasks SET max_attempts = 1 WHERE task_id = ?", [task["task_id"]])
        database.execute(
            "UPDATE match_candidates SET score = 6.4 WHERE revision_id = ?",
            [fresh["revisions"]["d3"]],
        )
    claimed = service.get_task(task["task_id"])
    service.submit_task(task["task_id"], "garbage\n", claimed["claim_token"])
    forward = _decisions(fresh, "d3")["forward"]
    assert (forward["origin"], forward["decision"]) == ("degraded", "match")
    assert forward["target"] == f"rev:{fresh['revisions']['d1']}"


# ---------------------------------------------------------------------------
# Corpus candidates (schema v2), v1 corpus, missing corpus
# ---------------------------------------------------------------------------


def _corpus_session(tmp_path: Path, slugs: tuple[str, ...], publications: list[dict[str, Any]]) -> dict[str, Any]:
    service = _service(tmp_path, slugs)
    _seed_corpus(service.settings.corpus_database, publications)
    return _drive(tmp_path, slugs=slugs, service=service)


def test_corpus_doi_hit_and_decoys_use_sql_blocking(tmp_path: Path) -> None:
    # d2 cites d1's title with d1's DOI; the corpus holds that work plus a
    # same-first-author decoy and an unrelated paper.
    session = _corpus_session(
        tmp_path,
        ("d2",),
        [
            {
                "id": "pub_target",
                "title": "Late-Shift Transit Reliability and Fare Credits",
                "authors": ["Voss, Elian", "Ilyas, Maren", "Nadir, Priya"],
                "year": 2026,
                "identifiers": {"doi": "10.5555/imagined.lstr.2026.7"},
            },
            {
                "id": "pub_decoy",
                "title": "Voss on Something Else Entirely",
                "authors": ["Voss, Elian"],
                "year": 2026,
            },
            {"id": "pub_other", "title": "Unrelated", "authors": ["Zed, Z"], "year": 1990},
        ],
    )
    forward = _decisions(session, "d2")["forward"]
    assert (forward["target"], forward["origin"], forward["confidence"]) == ("pub_target", "auto", "exact")
    candidates = _rows(session, "SELECT target_id FROM match_candidates WHERE revision_id = ? AND direction = 'forward'", [session["revisions"]["d2"]])
    assert [row[0] for row in candidates] == ["pub_target"]
    assert _matches(session, "d2")["summary"]["matched"] == 1


def test_self_match_against_corpus_publication_is_reported(tmp_path: Path) -> None:
    session = _corpus_session(
        tmp_path,
        ("d4",),
        [
            {
                "id": "pub_same_work",
                "title": SPECS["d4"]["title"],
                "authors": SPECS["d4"]["authors"],
                "year": 2026,
            }
        ],
    )
    own = _decisions(session, "d4")["self"]
    assert (own["decision"], own["target"], own["origin"]) == ("match", "pub_same_work", "auto")
    status = session["service"].ingest_status(session["run_id"], full_review=True)
    (entry,) = status["review"]
    assert entry["matches"]["self"]["target_id"] == "pub_same_work"


def test_v1_corpus_yields_no_candidates_and_logs(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    service = _service(tmp_path, ("d4",))
    path = service.settings.corpus_database
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(corpus_module._SCHEMA_V1)
    con.execute("INSERT INTO corpus_schema VALUES (1, current_timestamp)")
    con.close()
    with caplog.at_level(logging.WARNING):
        session = _drive(tmp_path, slugs=("d4",), service=service)
    assert "schema < 2" in caplog.text
    assert _decisions(session, "d4")["forward"]["decision"] == "none"
    assert session["service"].ingest_status(session["run_id"])["state"] == "completed"


def test_missing_corpus_is_an_empty_corpus(converged: dict[str, Any]) -> None:
    assert not converged["service"].settings.corpus_database.exists()


# ---------------------------------------------------------------------------
# Locked corpus -> matching_pending -> resumed
# ---------------------------------------------------------------------------


def test_locked_corpus_defers_matching_until_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(corpus_module, "_LOCK_RETRY_SECONDS", 0.2)
    service = _service(tmp_path, ("d3",))
    _seed_corpus(service.settings.corpus_database, [])
    holder = duckdb.connect(str(service.settings.corpus_database))
    try:
        session = _drive(tmp_path, slugs=("d3",), service=service)
        run_id = session["run_id"]
        assert _status(session, "d3") == "matching_pending"
        assert _decisions(session, "d3") == {}
        assert not (service.settings.artifacts / session["revisions"]["d3"] / "matches.json").exists()
        status = service.ingest_status(run_id)
        assert status["state"] == "blocked"
        assert {"code": "matching_pending", "revision_ids": [session["revisions"]["d3"]]} == {
            key: value for key, value in status["blockers"][-1].items() if key != "detail"
        }
        assert status["next"]["action"] == "resume_run"
        # Resume while still locked changes nothing.
        assert service.ingest_resume(run_id)["state"] == "blocked"
        assert _status(session, "d3") == "matching_pending"
    finally:
        holder.close()
    resumed = service.ingest_resume(run_id)
    assert _status(session, "d3") != "matching_pending"
    assert _decisions(session, "d3")["self"]["decision"] == "none"
    assert resumed["state"] in {"completed", "runnable", "waiting"}
    # No d1 in this run: the single reference has no candidate, so it completes.
    final = _continue(service, run_id, ("d3",), answer_matching=True)
    assert final["service"].ingest_status(run_id)["state"] == "completed"
    assert _matches(session, "d3")["summary"]["unmatched"] == 1


def test_ingest_continue_retries_a_deferred_matching(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(corpus_module, "_LOCK_RETRY_SECONDS", 0.1)
    service = _service(tmp_path, ("d4",))
    _seed_corpus(service.settings.corpus_database, [])
    holder = duckdb.connect(str(service.settings.corpus_database))
    try:
        session = _drive(tmp_path, slugs=("d4",), service=service)
        assert _status(session, "d4") == "matching_pending"
    finally:
        holder.close()
    service.ingest_continue(session["run_id"], [])
    assert _decisions(session, "d4")["forward"]["decision"] == "none"


def test_deferred_matching_retry_is_throttled_for_continue_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(corpus_module, "_LOCK_RETRY_SECONDS", 0.1)
    service = _service(tmp_path, ("d4",))
    _seed_corpus(service.settings.corpus_database, [])
    holder = duckdb.connect(str(service.settings.corpus_database))
    try:
        session = _drive(tmp_path, slugs=("d4",), service=service)
        assert _status(session, "d4") == "matching_pending"
        attempts: list[str] = []
        real = service._plan_matching

        def counting(database, run_id, revision_id, task_id):
            attempts.append(revision_id)
            return real(database, run_id, revision_id, task_id)

        monkeypatch.setattr(service, "_plan_matching", counting)
        run_id = session["run_id"]
        service.ingest_continue(run_id, [])
        service.ingest_continue(run_id, [])
        service.ingest_continue(run_id, [])
        assert len(attempts) == 1  # retried once, then backed off
        service.ingest_resume(run_id)
        assert len(attempts) == 2  # an explicit resume always retries
        service.matching_retry_seconds = 0
        service.ingest_continue(run_id, [])
        assert len(attempts) == 3
    finally:
        holder.close()


# ---------------------------------------------------------------------------
# Revisions that were ready before the matching stage
# ---------------------------------------------------------------------------


def test_ingest_reopens_ready_revisions_without_matches(tmp_path: Path) -> None:
    session = _drive(tmp_path, slugs=("d4",))
    service: IngestService = session["service"]
    revision = session["revisions"]["d4"]
    # Simulate a revision accepted before the stage existed.
    path = service.settings.artifacts / revision
    (path / "matches.json").unlink()
    manifest = json.loads((path / "manifest.json").read_text())
    for key in ("matches",):
        manifest.pop(key)
    manifest["artifacts"] = ["citation_contexts", "summaries"]
    manifest["stages"].pop("matching")
    (path / "manifest.json").write_text(json.dumps(manifest))
    with service._database() as database:
        database.execute("DELETE FROM match_decisions")
        database.execute("DELETE FROM match_candidates")
    assert _status(session, "d4") in {"ready_to_finalize", "ready_to_finalize_with_warnings"}

    run = service.ingest()  # empty inbox scan: same sources already imported
    assert (path / "matches.json").is_file()
    new_manifest = json.loads((path / "manifest.json").read_text())
    assert new_manifest["stages"]["matching"] == "accepted"
    assert new_manifest["matches"]["unmatched"] == 1
    assert _status(session, "d4") in {"ready_to_finalize", "ready_to_finalize_with_warnings"}
    assert _decisions(session, "d4")["forward"]["decision"] == "none"
    assert run["state"] == "completed"


def test_ingest_reopen_creates_worker_task_for_review_band(tmp_path: Path) -> None:
    session = _drive(tmp_path, slugs=("d1", "d3"))
    service: IngestService = session["service"]
    d3 = session["revisions"]["d3"]
    path = service.settings.artifacts / d3
    (path / "matches.json").unlink()
    manifest = json.loads((path / "manifest.json").read_text())
    manifest.pop("matches")  # the pre-matching manifest has no matches section
    (path / "manifest.json").write_text(json.dumps(manifest))
    with service._database() as database:
        database.execute("DELETE FROM match_assignments WHERE revision_id = ?", [d3])
        database.execute("DELETE FROM match_decisions WHERE revision_id = ?", [d3])
        database.execute("DELETE FROM match_candidates WHERE revision_id = ?", [d3])
        old = "(SELECT task_id FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%')"
        for table in ("task_submissions", "run_workers", "run_tasks"):
            database.execute(f"DELETE FROM {table} WHERE task_id IN {old}", [d3])
    with service._database() as database:  # separate transaction: DuckDB FK rule
        database.execute("DELETE FROM tasks WHERE revision_id = ? AND stage LIKE 'matching:%'", [d3])
    run = service.ingest_status(service.ingest()["run_id"], verbose=True)
    assert _status(session, "d3") == "enriching"
    assert [task["stage"] for task in run["ready_tasks"]] == ["matching"]
    assert run["state"] == "runnable"
    claimed = service.get_task(run["ready_tasks"][0]["task_id"])
    result = service.submit_task(
        run["ready_tasks"][0]["task_id"], _worker_lines(claimed), claimed["claim_token"]
    )
    assert result["outcome"] == "accepted"
    assert (path / "matches.json").is_file()
    assert _status(session, "d3") in {"ready_to_finalize", "ready_to_finalize_with_warnings"}

from __future__ import annotations

import json
from pathlib import Path

import pytest

from paperclaw_mcp import cli
from paperclaw_mcp.query import QueryService


class FakeService:
    def search(self, query, limit=20, exclude_states=None):
        return {"columns": ["id", "year", "title"], "rows": [["p1", 2020, "A\ttitle\nwrapped"]], "total": 1, "truncated": False}

    def publication(self, pid):
        return None if pid == "nope" else {"publication_id": pid, "revision_id": "r", "state": "ok", "year": 2020,
                                           "authors": ["A B", "C D"], "title": "T", "manifest": {"k": [1]}}

    def cited_by(self, pid, limit=200, include_contexts=False, include_s2=True, offset=0):
        ctx = {"occurrence_id": "o1", "purpose": "background", "stance": "contests", "confidence": 0.9,
               "claim": "c", "context": {"current": {"text": "line1\nline2"}}}
        row = {"citing_publication_id": "c1", "citing_title": "Citer", "citing_year": 2021, "source": "printed",
               "occurrences": 1}
        row["contexts" if include_contexts else "mentions"] = [ctx] if include_contexts else [
            {"occurrence_id": "o1", "purpose": "background", "stance": "contests"}]
        s2 = {"citing_publication_id": "s2_1", "citing_title": "S2", "source": "s2", "state": "s2_stub"}
        return {"citing": [row, s2], "total": 2, "truncated": False, "by_stance": {"contests": 1}, "by_purpose": {}}

    def text(self, pid, lines=None, section_id=None):
        if pid == "gone":
            return {"publication_id": pid, "error": "no stored text for this publication (or corpus schema < 9)"}
        return {"publication_id": pid, "revision_id": "r", "source": "pipeline", "n_lines": 120,
                "lines": ["L29 first line", "L30 "], "truncated": True, "next": "L31-L120"}


@pytest.fixture
def fake(monkeypatch):
    monkeypatch.setattr(cli, "_service", lambda: FakeService())


def test_search_tsv_sanitizes_fields(fake, capsys):
    assert cli.main(["search", "x"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines == ["id\tyear\ttitle", "p1\t2020\tA title wrapped"]


def test_search_json_lines(fake, capsys):
    cli.main(["search", "x", "--json"])
    assert json.loads(capsys.readouterr().out) == {"id": "p1", "year": 2020, "title": "A\ttitle\nwrapped"}


def test_cited_by_contexts_one_row_per_mention(fake, capsys):
    cli.main(["cited-by", "T", "--contexts"])
    rows = [line.split("\t") for line in capsys.readouterr().out.splitlines()]
    header = rows[0]
    assert header[:6] == ["citing_id", "target_id", "occurrence_id", "purpose", "stance", "confidence"]
    assert rows[1][:5] == ["c1", "T", "o1", "background", "contests"]
    assert rows[1][-1] == "line1 line2"
    assert rows[2][0] == "s2_1" and rows[2][2] == ""
    assert all(len(r) == len(header) for r in rows)


def test_cited_by_plain_summarizes_mentions(fake, capsys):
    cli.main(["cited-by", "T"])
    rows = [line.split("\t") for line in capsys.readouterr().out.splitlines()]
    d = dict(zip(rows[0], rows[1]))
    assert d["purposes"] == "background" and d["stances"] == "contests" and d["title"] == "Citer"


def test_pub_tsv_and_unknown_id(fake, capsys):
    assert cli.main(["pub", "p1"]) == 0
    d = dict(zip(*[l.split("\t") for l in capsys.readouterr().out.splitlines()]))
    assert d["authors"] == "A B; C D" and d["manifest"] == '{"k":[1]}'
    assert cli.main(["pub", "nope"]) == 1
    assert "unknown publication id" in capsys.readouterr().err


def test_sql_error_exits_nonzero_without_traceback(tmp_path, monkeypatch, capsys):
    db = tmp_path / "c.duckdb"
    import duckdb
    duckdb.connect(str(db)).close()
    monkeypatch.setattr(cli, "_service", lambda: QueryService(db))
    assert cli.main(["sql", "SELECT 1 AS a, 'x' AS b"]) == 0
    assert capsys.readouterr().out == "a\tb\n1\tx\n"
    assert cli.main(["sql", "DROP TABLE t"]) == 1
    err = capsys.readouterr().err
    assert err.startswith("error:") and "Traceback" not in err
    assert cli.main(["sql", "SELEC nonsense"]) == 1


def test_missing_database_is_user_error(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cli, "_service", lambda: QueryService(tmp_path / "none.duckdb"))
    assert cli.main(["schema"]) == 1
    assert "does not exist" in capsys.readouterr().err


def test_guide_brief_and_topic(capsys):
    assert cli.main(["guide"]) == 0
    assert "`run(" in capsys.readouterr().out
    assert cli.main(["guide", "graph"]) == 0
    assert "## topic: graph" in capsys.readouterr().out


def test_search_no_stubs_pushes_filter_into_query(tmp_path, monkeypatch, capsys):
    from test_citation_contexts import _finalized

    service = _finalized(tmp_path)
    with service.store._connection() as con:
        for i in range(150):
            con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                        f"VALUES ('stub_{i}', 'r{i}', 'Aaa carbon {i}', '[]', 2020, 'legacy_stub', '{{}}')")
        for i in range(3):
            con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                        f"VALUES ('real_{i}', 'q{i}', 'Zzz carbon {i}', '[]', 2020, 'ready', '{{}}')")
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(service.path))
    assert cli.main(["search", "carbon", "--limit", "10"]) == 0
    assert "real_0" not in capsys.readouterr().out
    assert cli.main(["search", "carbon", "--limit", "10", "--no-stubs", "--json"]) == 0
    cap = capsys.readouterr()
    assert [json.loads(l)["id"] for l in cap.out.splitlines()] == ["real_0", "real_1", "real_2"]
    assert service.search("carbon")["total"] == 153  # default unchanged
    assert service.search("carbon", exclude_states=["legacy_stub"])["total"] == 3
    assert cli.main(["rank", "--no-stubs", "--limit", "5"]) == 0
    assert cli.main(["related", "pub_rev_1", "--no-stubs"]) in (0, 1)


def test_truncation_note_counts_cut_rows(fake, monkeypatch, capsys):
    monkeypatch.setattr(FakeService, "search", lambda self, q, limit=20, exclude_states=None: {
        "columns": ["id"], "rows": [["a"]], "total": 5, "truncated": True})
    cli.main(["search", "x"])
    assert "4 rows cut" in capsys.readouterr().err


def test_cited_by_with_contexts_only_and_printed_only(fake, capsys):
    cli.main(["cited-by", "T", "--contexts", "--with-contexts-only", "--printed-only"])
    ids = [l.split("\t")[0] for l in capsys.readouterr().out.splitlines()[1:]]
    assert ids == ["c1"]


def test_real_corpus_judged_context_roundtrip(tmp_path, monkeypatch, capsys):
    from test_citation_contexts import _finalized

    service = _finalized(tmp_path)
    with service.store._connection() as con:
        con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('pub_target', 'rev_t', 'Target', '[]', 2020, 'ready', '{}')")
        con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                    "VALUES ('l1', 'ref_1', 'pub_target', 'doi', 'auto', 'exact', 'accepted')")
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(service.path))
    for argv, key in ((["cited-by", "pub_target", "--contexts"], "citing_id"), (["refs", "pub_rev_1", "--contexts"], "reference_id")):
        assert cli.main(argv) == 0
        lines = capsys.readouterr().out.splitlines()
        row = dict(zip(lines[0].split("\t"), lines[1].split("\t")))
        assert row["occurrence_id"] == "occ_1" and row["purpose"] == "method" and row["stance"] == "supporting"
        assert row["confidence"] == "high" and row["claim"] == "Uses A's method." and row["text"] == "(A)"
        assert key in row


def test_py_chain_filters_rows(fake, capsys):
    assert cli.main(["search", "x", "--py", 'cols("id")']) == 0
    assert capsys.readouterr().out.splitlines() == ["id", "p1"]


def test_py_chain_error_exit_2(fake, capsys):
    assert cli.main(["search", "x", "--py", "nosuchstep()"]) == 2
    assert capsys.readouterr().err.startswith("error:")


def test_text_prints_line_and_text_and_notes_the_cut(fake, capsys):
    assert cli.main(["text", "p1", "--lines", "L29-L30, L103"]) == 0
    out, err = capsys.readouterr()
    assert out.splitlines() == ["line\ttext", "L29\tfirst line", "L30\t"]
    assert 'continue with --lines "L31-L120"' in err and "revision r" in err
    assert cli.main(["text", "p1", "--section", "sec_1", "--json"]) == 0
    assert json.loads(capsys.readouterr().out.splitlines()[0]) == {"line": "L29", "text": "first line"}


def test_text_flags_and_no_py(capsys):
    args = cli._parser().parse_args(["text", "p1", "--lines", "L1-L2", "--section", "sec_1"])
    assert (args.id, args.lines, args.section) == ("p1", "L1-L2", "sec_1")
    with pytest.raises(SystemExit):
        cli._parser().parse_args(["text", "p1", "--py", 'cols("line")'])
    capsys.readouterr()


def test_text_errors_exit_1(fake, capsys):
    assert cli.main(["text", "gone"]) == 1
    assert "no stored text" in capsys.readouterr().err
    assert cli.main(["text", "p1", "--lines", "1", "--section", "sec_1"]) == 1
    assert "not both" in capsys.readouterr().err



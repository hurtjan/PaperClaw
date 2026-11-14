from __future__ import annotations

import pytest

from paperclaw_mcp import server
from paperclaw_mcp.engine import execute


class Fake:
    calls: list = []

    def _cols(self, n):
        return {"columns": ["id", "year", "title"], "rows": [[f"p{i}", 2000 + i, f"T{i}"] for i in range(n)],
                "total": n, "truncated": False}

    def search(self, query, limit=20, exclude_states=None):
        self.calls.append(("search", limit))
        return self._cols(5)

    def sql(self, query, max_rows=50):
        self.calls.append(("sql", max_rows))
        return self._cols(3)

    def rank(self, seeds=None, limit=50, reverse=False, include_s2=True, exclude_seeds=True, states=None, exclude_states=None):
        self.calls.append(("rank", limit))
        return self._cols(4)

    def related(self, seeds, method="cocited", limit=50, include_s2=True, exclude_states=None):
        self.calls.append(("related", limit))
        return self._cols(2)

    def cited_by(self, publication_id, limit=200, include_contexts=False, include_s2=True, offset=0):
        self.calls.append(("cited_by", limit))
        return {"citing": [{"citing_publication_id": "c1", "citing_year": 2021, "citing_title": "C", "source": "printed",
                            "mentions": [{"purpose": "background", "stance": "contests"}]}],
                "total": 1, "truncated": False}

    def references(self, publication_id):
        return [{"reference_id": "r1", "link": {"publication_id": "t", "method": "m"}, "printed_text": "x"}]

    def citations(self, publication_id):
        return [{"occurrence_id": "o1", "references": [{"reference_id": "r1"}], "purpose": "p"}]

    def summaries(self, publication_id):
        return {"paper": {"status": "ok", "summary": "S"}, "sections": []}

    def analysis(self, publication_id, kind=None):
        return [{"record_id": "a", "kind": "k", "status": "s", "payload": {"x": 1}}]

    def publication(self, publication_id):
        return {"publication_id": publication_id, "title": "T", "authors": ["A"]}


def run(script):
    out, ok = execute(script, None, Fake())
    assert ok, out
    return out.splitlines()


def test_each_tool_with_chain():
    assert run("search q | py 'count()'") == ["n", "5"]
    assert len(run("sql 'select 1' | py '[:2]'")) == 3                     # header + 2 rows
    assert run("related a | py 'cols(\"id\")'")[0] == "id"
    assert run("cited-by x | py '[:5]'")[1].split("\t")[0] == "c1"
    assert run("cited-by x --contexts | py '[:5]'")[0].split("\t")[1] == "target_id"
    assert run("refs x | py '[:5]'")[1].split("\t")[0] == "r1"
    assert run("citations x | py '[:5]'")[1].split("\t")[0] == "o1"
    assert run("summaries x | py '[:5]'")[1].split("\t")[0] == "paper"
    assert run("analysis x | py '[:5]'")[1].split("\t")[3] == '{"x":1}'
    assert run("pub x | py '[:5]'")[1].split("\t")[0] == "x"


def test_internal_page_enlarged(monkeypatch, capsys):
    # the page enlargement lives in chain_table, which only the CLI --py flag reaches (the engine has no --py)
    from paperclaw_mcp import cli

    Fake.calls = []
    monkeypatch.setattr(cli, "_service", lambda: Fake())
    for argv in (["search", "q", "--py", "[:1]"], ["sql", "select 1", "--py", "[:1]"],
                 ["cited-by", "x", "--py", "[:1]"], ["rank", "--py", "[:1]"]):
        assert cli.main(argv) == 0
    assert dict(Fake.calls) == {"search": 100, "sql": 500, "cited_by": 1000, "rank": 300}


def test_chain_error_returns_error_dict():
    out, ok = execute("search q | py 'nosuchstep()'", None, Fake())
    assert not ok and "nosuchstep" in out


def test_run_search_limit_and_py_count(monkeypatch):
    from paperclaw_mcp.engine import execute

    fake = Fake()
    out, ok = execute("search q --limit 5", None, fake)
    assert ok and out.splitlines()[0] == "id\tyear\ttitle" and len(out.splitlines()) == 6
    out, ok = execute("search q --limit 5 | py 'count()'", None, fake)
    assert ok and out.splitlines() == ["n", "5"]


# ---- hardening (task 4)
import time

from paperclaw_mcp import chain as ch


def table(n):
    return ["id", "v"], [[f"p{i}", i] for i in range(n)]


def test_deadline_stops_slow_where(monkeypatch):
    monkeypatch.setattr(ch, "CHAIN_DEADLINE", 0.0)
    cols, rows = table(5000)
    with pytest.raises(ch.ChainError, match="chain too slow"):
        ch.apply_chain("where(r.v>=0)", cols, rows)


def test_expr_node_cap():
    cols, rows = table(3)
    with pytest.raises(ch.ChainError, match="too large"):
        ch.apply_chain("where(" + "+".join(["1"] * 400) + ">0)", cols, rows)


def test_regex_budget_is_cumulative_regex_time_not_wallclock(monkeypatch):
    cols, rows = table(3)
    time.sleep(0.01)
    assert ch.apply_chain('grep("p1")', cols, rows)[1] == [["p1", 1]]
    monkeypatch.setattr(ch, "REGEX_BUDGET", 0.0)
    with pytest.raises(ch.ChainError, match="too slow"):
        ch.apply_chain('grep("p1")', cols, rows)


def _gsvc():
    class S:
        def publication(self, pid):
            return {"year": 2000, "state": "ok", "authors": ["A"], "title": "T"}

        def references(self, pid):
            return []
    return S()


def test_max_three_graph_steps_and_pub_no_duplicate_columns():
    from paperclaw_mcp.chain_graph import register_graph_steps
    register_graph_steps()
    cols, rows = table(2)
    c, r = ch.apply_chain('pub("id").pub("id")', cols, rows, context=_gsvc())
    assert c.count("year") == 1 and len(c) == len(set(c)) + 0 and all(len(x) == len(c) for x in r)
    with pytest.raises(ch.ChainError, match="at most 3 graph steps"):
        ch.apply_chain('pub("id").pub("id").pub("id").pub("id")', cols, rows, context=_gsvc())


def test_graph_time_does_not_consume_chain_deadline(monkeypatch):
    from paperclaw_mcp.chain_graph import register_graph_steps
    register_graph_steps()
    monkeypatch.setattr(ch, "CHAIN_DEADLINE", 0.05)

    class Slow(_gsvc().__class__):
        def publication(self, pid):
            time.sleep(0.1)
            return super().publication(pid)

    cols, rows = table(1)
    assert ch.apply_chain('pub("id").grep("p0")', cols, rows, context=Slow())[1]


def test_graph_total_budget(monkeypatch):
    from paperclaw_mcp.chain_graph import register_graph_steps
    register_graph_steps()
    monkeypatch.setattr(ch, "GRAPH_TOTAL_BUDGET", 0.0)
    cols, rows = table(1)
    with pytest.raises(ch.ChainError, match="too long"):
        ch.apply_chain('pub("id")', cols, rows, context=_gsvc())


def test_internal_errors_are_generic(monkeypatch, capsys):
    from paperclaw_mcp import cli

    class Boom(Fake):
        def search(self, query, limit=20, exclude_states=None):
            raise RuntimeError("/secret/path.duckdb locked")

    monkeypatch.setattr(cli, "_service", lambda: Boom())
    assert cli.main(["search", "x", "--py", "count()"]) == 2
    err = capsys.readouterr().err
    assert "internal error in chain step search" in err and "secret" not in err

    class Boom2(Fake):
        def publication(self, pid):
            raise KeyError("/secret")
    from paperclaw_mcp.chain_graph import register_graph_steps
    register_graph_steps()
    out, ok = execute("search q | py 'pub(\"id\")'", None, Boom2())
    assert not ok and "internal error in chain step pub" in out and "secret" not in out


def test_cli_internal_error_exit_2(monkeypatch, capsys):
    from paperclaw_mcp import cli

    class Boom(Fake):
        def search(self, query, limit=20, exclude_states=None):
            raise RuntimeError("/secret")

    monkeypatch.setattr(cli, "_service", lambda: Boom())
    assert cli.main(["search", "x", "--py", "count()"]) == 2
    assert "secret" not in capsys.readouterr().err


def test_state_is_per_call():
    import threading
    cols, rows = table(3)
    res = []
    t = threading.Thread(target=lambda: res.append(ch.apply_chain('grep("p2")', cols, rows)[1]))
    t.start(); t.join()
    assert res == [[["p2", 2]]] and ch._state.get() is None


def test_search_limit_caps_rows_fed_to_chain():
    from paperclaw_mcp.engine import execute

    fake = Fake()
    Fake.calls = []
    execute("search q --limit 8 | py 'count()'", None, fake)
    execute("search q | py 'count()'", None, fake)
    assert Fake.calls == [("search", 8), ("search", 20)]

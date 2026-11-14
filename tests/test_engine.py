"""Script engine (`run` tool, `paperclaw run`): end-to-end over a synthetic corpus built like tests/test_cli_parity.py."""
from __future__ import annotations

import asyncio

import pytest

from paperclaw_mcp import cli, engine, server
from test_cli_parity import _corpus


@pytest.fixture
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.delenv("PAPERCLAW_OVERFLOW_DIR", raising=False)
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    service = _corpus(tmp_path)
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(service.path))
    with service.store._connection() as con:
        for i, year in enumerate([2018, 2019, 2021, 2022]):
            con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                        f"VALUES ('c{i}', 'rc{i}', 'Carbon target {i}', '[\"A B\"]', {year}, 'ready', '{{}}')")
    return service


def run(svc, script, key="k"):
    return engine.run_script(script, key, svc).splitlines()


def test_pipeline_header_carry_ids_count_by_and_awk_trap(svc):
    head = "id\tyear\tfirst_author\tn_authors\tstate\ttitle"
    # built-in -> grep (keeps the header) -> our stages; `paperclaw <cmd>` is the same as `<cmd>`
    out = run(svc, "paperclaw search carbon | grep -v 'target 0' | where 'year > 2018' | cols id,year | sort -r year")
    assert out == ["id\tyear", "c3\t2022", "c2\t2021", "c1\t2019"]
    # grep drops the header line: the carried header is put back for our stage
    out = run(svc, "search carbon | grep Carbon | sort -k2nr | head 2")
    assert out == [head, "c3\t2022\tA B\t1\tready\tCarbon target 3", "c2\t2021\tA B\t1\tready\tCarbon target 2"]
    # `-` = ids of the piped table, into a graph command, then count_by and sort
    assert run(svc, "search target | cited-by - | count_by citing_id | sort -k2nr | head") == ["citing_id\tn", "pub_rev_1\t1"]
    out = run(svc, "search carbon | ids | pub -")
    assert out[0].startswith("publication_id\t") and [r.split("\t")[0] for r in out[1:]] == ["c0", "c1", "c2", "c3"]
    # the awk trap: awk sees the header line ("year" > 2018 is true); `body` drops it
    assert run(svc, "search carbon | awk -F'\\t' '$2>2018'")[0] == head
    assert run(svc, "search carbon | body | awk -F'\\t' '$2>2018'")[0].startswith("c1\t2019")
    # text-only tail (header gone after cut): plain line semantics
    assert run(svc, "search carbon | cut -f2 | sort -rn | head -2") == ["2022", "2021"]
    # errors become `# error:` lines; the rest of the output stays
    out = run(svc, "pub nope")
    assert out == ["# error: pub: unknown publication id: nope"]


@pytest.mark.parametrize("script, word", [
    ("search x > /tmp/x", "redirects"), ("search x < /etc/passwd", "redirects"), ("search $(echo x)", "$(...)"),
    ("X=1 search x", "assignments"), ("f(){ echo hi; }; f", "dynamic"), ("curl http://example.com", "not allowed"),
    ("rm -rf x", "not allowed"), ("cat /etc/passwd", "not allowed"), ("search $HOME", "expansions"),
    ("paperclaw cap", "unknown command"), (";".join(["search x"] * 17), "more than 16"),
    ("for i in 1 2; do search x; done", "loops are not allowed"), ("while true; do search x; done", "loops"),
    ("until false; do search x; done", "loops"), ("select i in a b; do search x; done", "loops"),
    ("for ((i=0;i<3;i++)); do search x; done", "loops"), ("search x && while true; do search x; done", "loops"),
    ("search x | awk '{system(\"ls\")}'", "awk"), ("search x | awk '{getline; print}'", "awk"),
    ("search x | awk '{print ENVIRON[\"HOME\"]}'", "awk"), ("search x | awk '{@f()}'", "awk"),
    ("search x | awk '{print $1 > \"f\"}'", "awk"), ("search x | awk '{print $1 >> \"f\"}'", "awk"),
    ("search x | awk '{print $1 | \"sh\"}'", "awk"),
    ("search x | sed -i s/a/b/", "sed"), ("search x | sed -ni p", "sed"), ("search x | sed 'w out'", "sed"),
    ("search x | sed -n '1W out'", "sed"), ("search x | sed 'e'", "sed"), ("search x | sed 's/a/b/w out'", "sed"),
    ("search x | sed 's/a/b/e'", "sed"),
    ("\\for i in 1 2; do search x; done", "backslash"), ("f\\\nor i in 1 2; do search x; done", "loops"),
    ("\\while search x; do search x; done", "backslash"),
    ("search x | sed --expression='1w /tmp/zz'", "sed"), ("search x | sed --expression='1e id'", "sed"),
    ("search x | sed --expression 1w", "sed"), ("search x | sed --file=x", "sed"), ("search x | sed --in-place=.b p", "sed"),
])
def test_guard_denies_with_clear_message(svc, script, word):
    out = engine.run_script(script, "k", svc)
    assert out.startswith("# error: ") and word in out, out


def test_cap_footer_and_out_n_gives_the_rest(svc, tmp_path):
    q = "sql 'SELECT range AS n FROM range(150)' --max-rows 500"
    out = run(svc, q)
    assert out[0] == "n" and len(out) == 61 and out[59] == "58"
    assert out[-1] == "# 151 lines, showing 60 -> out 1"
    assert (tmp_path / "tmp" / "paperclaw" / "k" / "out1.tsv").is_file()
    rest = run(svc, "out 1")                      # header + rows 59.. (itself capped again)
    assert rest[0] == "n" and rest[1] == "59" and rest[-1].endswith("-> out 2")
    assert run(svc, "out 1 | tail 2") == ["n", "148", "149"]          # via a pipe, header carried
    assert run(svc, "out 1 | where 'n > 146'") == ["n", "147", "148", "149"]
    assert run(svc, "out 77") == ["# error: out: no overflow file out77.tsv in this session"]


def test_trailing_note_is_visible_after_overflow_footer(svc):
    text = "\n\n".join('{src:x:S1 "a"}' for _ in range(70))
    out = engine.run_scripts("check", "k", svc, text).splitlines()
    assert out[-2] == "# 72 lines, showing 60 -> out 1"
    assert out[-1].startswith("# 70 tags: 0 ok, 70 problems, 70 malformed")


def test_long_trailing_note_is_clipped_after_footer(svc):
    long_note = "# " + "y" * 998                       # 1000 chars
    text = "\n".join(["h", *["row"] * 70, long_note])
    out = engine.cap_output(text, engine.Run(svc, "k")).splitlines()
    assert out[-2].startswith("# 72 lines, showing 60 -> out ")
    assert out[-1] == f"# {'y' * (engine.CAP_LINE - 2)}...[+{1000 - engine.CAP_LINE} chars]"


def test_run_tool_takes_a_list_of_two_scripts(svc):
    s = server.query_server()
    out = s._tool_manager.get_tool("run").fn(["pub c1", "search carbon | where 'year > 2020' | cols id"])
    assert out.startswith("## [1/2] pub c1\npublication_id\t")
    assert "## [2/2] search carbon | where 'year > 2020' | cols id\nid\nc2\nc3" in out
    # through the MCP call path (running event loop)
    res = asyncio.run(s.call_tool("run", {"script": "search carbon | head 1"}))
    text = "".join(getattr(c, "text", "") for c in (res[0] if isinstance(res, tuple) else res))
    assert text.splitlines()[1].startswith("c0\t2018")


def test_cli_run_subcommand(svc, capsys):
    assert cli.main(["run", "search carbon | where 'year > 2020' | cols id"]) == 0
    assert capsys.readouterr().out == "id\nc2\nc3\n"
    assert cli.main(["run", "rm x"]) == 1
    assert "# error:" in capsys.readouterr().out


def test_guide_run_examples_work(svc):
    import json
    import re

    from paperclaw_mcp.guide import guide_text, topics

    run_tool = server.query_server()._tool_manager.get_tool("run").fn
    text = "\n".join([guide_text(), *(guide_text(t) for t in topics())])
    calls = re.findall(r"`run\(([^`]*)\)`", text)
    calls = [c for c in calls if c[0] in "\"["]
    assert len(calls) >= 15
    for call in calls:
        call, _, inp = call.partition(", input=")
        scripts = json.loads(call.replace("PUB", "pub_rev_1"))
        out = run_tool(scripts, input="no tags here" if inp else None)
        assert "# error" not in out, (call, out[:300])



@pytest.mark.parametrize("script", [
    "search carbon | grep 'for x'", "search carbon | grep '\\.'", "search carbon | awk -F'\\t' '$2>2018 {print $1}'", "search carbon | awk '{print ($2>3)}'",
    "search carbon | sed -n 's/Carbon/C/p'", "search carbon | sed 's/a/b/g;2d'", "search carbon | grep 'while|until'",
])
def test_guard_allows_harmless_text_tools(svc, script):
    assert "# error" not in engine.run_script(script, "k", svc)


def test_leftmost_id_column_ids_col_and_empty_stdin_and_sql_500_in_run(svc):
    # leftmost id-like column wins; `ids COL` picks another
    assert run(svc, "search carbon | cols year,id | ids")[:2] == ["id", "c0"]
    assert run(svc, "search carbon | ids year")[:3] == ["id", "2018", "2019"]
    # empty `-`: header plus a note
    out = run(svc, "search nomatchzzz | ids | pub -")
    assert out[0].startswith("publication_id\t") and out[-1] == "# 0 ids from stdin"
    # sql in run returns 120 rows (not 50); the cap footer and `out N` hold the rest
    out = run(svc, "sql 'SELECT range AS n FROM range(120)'")
    assert out[-1] == "# 121 lines, showing 60 -> out 1" and out[0] == "n"
    assert run(svc, "out 1 | tail 1") == ["n", "119"]


def test_repeated_error_lines_are_deduped(svc):
    out = run(svc, "pub nope; pub nope")
    assert out.count("# error: pub: unknown publication id: nope") == 1


def test_guard_allows_quoted_backslash_forms():
    engine.check_script("search carbon | sort -t$'\\t' -k2,2nr")   # guard only: the sort stage itself has no -t


@pytest.mark.parametrize("sortargs, first", [
    ("-t$'\\t' -k2,2nr", "c3"), ("-k2 -n -r", "c3"), ("-k2,2n", "c0"), ("-rn -k2", "c3"), ("-u -k1,1", "c0"),
])
def test_sort_stage_bash_tsv_forms(svc, sortargs, first):
    out = run(svc, f"search carbon | sort {sortargs}")
    assert out[0].startswith("id\t") and out[1].startswith(first + "\t"), out
    if "n" in sortargs and "u" not in sortargs:
        years = [int(r.split("\t")[1]) for r in out[1:]]
        assert years == sorted(years, reverse="r" in sortargs)


def test_sort_stage_rejects_other_separators(svc):
    assert "only tab-separated" in "\n".join(run(svc, "search carbon | sort -t, -k2"))

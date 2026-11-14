"""Grounding (query v2 P6): cite + check tags, run(input=) via engine, MCP and CLI. Tmp corpus only."""
from __future__ import annotations

import io
import time

import duckdb

import pytest

from paperclaw_mcp import cli, engine, server
from paperclaw_mcp.query import QueryService

from test_search_index import add

TEXT = "\n".join([
    "[L1] Carbon budgets for stranded assets", "[L2] The remaining carbon budget is small and",
    "[L3] shrinking every single year, which is a se-", "[L4] rious problem for all utilities.",
    "[L5] Methods", "[L6] We use “fleet turnover” models — simple ones."]
    + [f"[L{i}] filler line {i}" for i in range(7, 31)]) + "\n"


@pytest.fixture
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.delenv("PAPERCLAW_OVERFLOW_DIR", raising=False)
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.delenv("PAPERCLAW_SEARCH_DATABASE", raising=False)
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(tmp_path / "corpus.duckdb"))
    add(tmp_path, "rev_a", "Carbon budgets", TEXT, [])
    con = duckdb.connect(str(tmp_path / "corpus.duckdb"))
    try:
        con.execute("CREATE TABLE legacy_papers (paper_id VARCHAR, raw_text VARCHAR)")
        con.execute("INSERT INTO legacy_papers VALUES ('old', ?)", ["Legacy text about fisheries decline\nand the collapse of cod stocks in the north sea.\n"])
        con.execute("INSERT INTO publications(publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('legacy_pub_old', 'legacy:old', 'Old', '[]', 2000, 'legacy_owned', '{}')")
    finally:
        con.close()
    assert cli.main(["index"]) == 0
    return QueryService(tmp_path / "corpus.duckdb")


def run(svc, script, text=None):
    return engine.execute(script, "K", svc, text)[0].splitlines()


def check(svc, text):
    return run(svc, "check", text)


def test_cite_check_roundtrip_and_problems(svc):
    cited = run(svc, "passages carbon --top 2 | cite -")
    assert cited[0] == "src\ttag" and len(cited) >= 3
    tags = [ln.split("\t")[1] for ln in cited[1:] if ln.startswith("pub_")]
    assert len(tags) == 2 and all(t.startswith("{src:pub_rev_a:L") for t in tags)
    out = check(svc, "Findings.\n\n" + "\n".join(tags))
    assert [ln.split("\t")[1] for ln in out[1:3]] == ["yes", "yes"] and out[-1].startswith("# 2 tags: 2 ok, 0 problems")

    def problem(tag):
        return check(svc, tag)[1].split("\t")[1:]
    assert problem('{src:pub_rev_a:L2-L2 "totally made up"}')[1] == "quote not found"
    assert problem('{src:pub_rev_a:L10-L11 "remaining carbon budget is small"}')[1] == "quote found at L2, outside L10-L11"
    assert problem('{src:pub_nope:L1 "x"}')[1] == "unknown publication"
    assert problem('{src:pub_rev_a:L999 "x"}')[1] == "line out of range (n_lines 30)"
    assert problem("{src:pub_rev_a:L1}") == ["yes", "no quote"]
    assert problem('{src:pub_rev_a:L2-L4 "shrinking every single year, which is a serious problem"}')[0] == "yes"   # hyphen break
    assert problem('{src:pub_rev_a:L6 "\'fleet turnover\' models - simple"}')[0] == "yes"                          # curly quotes, dash
    bad = run(svc, "cite pub_nope:L1 pub_rev_a:L99")
    assert bad[1] == "pub_nope:L1\t" and any("n_lines 30" in ln for ln in bad)


def test_untagged_paragraphs_and_input_paths(svc, tmp_path, monkeypatch):
    long_ = "This paragraph makes a long claim about carbon budgets without any tag at all, which is a problem."
    text = f"# Heading that is long enough to look like prose but starts with a hash sign right here today\n\nShort line.\n\n{long_}\n\n" \
           '{src:pub_rev_a:L1 "Carbon budgets for stranded assets"} fine.\n'
    out = check(svc, text)
    assert [ln.split("\t")[1:] for ln in out[1:-1]] == [["yes", ""], ["no", "no tag"]]
    assert out[-1] == "# 1 tags: 1 ok, 0 problems, 0 malformed; 1 untagged paragraphs"

    tool = server.query_server()._tool_manager.get_tool("run").fn
    assert tool("check", input=text).splitlines()[1].split("\t")[1] == "yes"
    assert tool(["check"], input=text).splitlines()[0].startswith("## [1/1] check")
    assert tool("check", input="x" * 200_001).startswith("# error: input is 200001")

    f = tmp_path / "answer.txt"
    f.write_text(text, encoding="utf-8")
    cap = io.StringIO()
    monkeypatch.setattr("sys.stdout", cap)
    assert cli.main(["run", "check", "--input", str(f)]) == 0
    assert "\tyes\t" in cap.getvalue()
    heredoc = run(svc, "check <<'EOF'\n{src:pub_rev_a:L1 \"Carbon budgets for stranded assets\"}\nEOF")
    assert heredoc[1].split("\t")[1] == "yes", heredoc


def test_check_is_fast_and_capped(svc):
    tags = " ".join('{src:pub_rev_a:L2 "remaining carbon budget is small"}' for _ in range(1000))
    text = (tags + " {src:" * 20_000 + " {" * 20_000)[:199_000]
    t0 = time.time()
    out = run(svc, "check", text)
    assert time.time() - t0 < 5
    assert run(svc, "out 1 | grep 'only the first'")
    t0 = time.time()
    run(svc, "check", "{src:" * 40_000)
    assert time.time() - t0 < 5


def test_input_goes_to_the_first_command_only(svc):
    text = '{src:pub_rev_a:L2 "remaining carbon budget is small"}'
    out = engine.run_scripts("search a | check", None, svc, text)
    assert "# input unused" in out
    out = engine.run_scripts("grep a", None, svc, "hello a")
    assert out.startswith("# error: input goes to the first command")
    assert engine.run_scripts("check | head 1", None, svc, text).splitlines()[1].split("\t")[1] == "yes"


def test_malformed_tags_reported(svc):
    long_q = "x" * 301
    rows = {r.split("\t")[0][:40]: r.split("\t")[2] for r in check(svc, "\n".join([
        '{src:pub_rev_a:S1 "abc def ghi"}', '{src:pub_rev_a "abc def ghi"}', f'{{src:pub_rev_a:L1 "{long_q}"}}',
        '{src:pub_rev_a:L1 "unterminated', '{src:pub_rev_a:L1 oops}']))[1:-1]}
    probs = list(rows.values())
    assert probs[0] == "needs a line locator" and probs[1] == "needs a line locator"
    assert probs[2] == "quote too long (max 300)" and probs[3] == "malformed tag"
    assert probs[4].startswith("malformed tag (expected")
    assert ", 1 malformed" in check(svc, "{src:pub_rev_a:L1 oops}")[-1]


def test_malformed_display_stops_at_its_own_tag(svc):
    out = check(svc, 'sec: {src:legacy_pub_x:Sabc "x"}\n\nnoline: {src:legacy_pub_x "x"}')
    rows = [ln.split("\t") for ln in out[1:3]]
    assert [r[0] for r in rows] == ['{src:legacy_pub_x:Sabc "x"}', '{src:legacy_pub_x "x"}']
    assert [r[1] for r in rows] == ["no", "no"]


def test_check_cap_notes_are_visible(svc):
    tags = " ".join('{src:pub_rev_a:L2 "remaining carbon budget is small"}' for _ in range(520))
    lines = run(svc, "check", tags)
    assert lines[-1] == "# only the first 500 tags checked"
    assert lines[-2].startswith("# 500 tags: 500 ok, 0 problems")
    assert lines[-3].startswith("# 503 lines, showing 60 -> out ")


def test_accuracy_rules(svc):
    def one(tag):
        return check(svc, tag)[1].split("\t")[1:]
    assert one('{src:pub_rev_a:L6 "\u201cfleet turnover\u201d models"}')[0] == "yes"
    assert one('{src:pub_rev_a:L2-L4 "remaining carbon budget ... which is a serious"}')[0] == "yes"       # ellipsis + hyphen join
    assert one('{src:pub_rev_a:L2 "remaining carbon budget ... fleet turnover"}')[1] != ""                  # parts exist, but not within the range
    assert one('{src:pub_rev_a:L2-L3 "carbon budget is small and shrinking every single year"}') == ["yes", ""]
    assert one('{src:pub_rev_a:L2 "carbon budget is small and shrinking every single year"}')[1] == "quote runs past the range: found at L2-L3"
    assert one('{src:pub_rev_a:L2 "shrinking every single year, which is a serious"}')[1] == "quote found at L3-L4, outside L2"
    assert one('{src:pub_rev_a:L5 "Methods"}')[1] == "quote too short (min 3 words or 15 chars)"
    cited = run(svc, "cite pub_rev_a:L5 pub_rev_a:L1-L4")
    assert cited[1].endswith("L5}") and "check" not in cited[1]
    assert all(r[0] == "yes" for r in (ln.split("\t")[1:] for ln in check(svc, "\n".join(c.split("\t")[1] for c in cited[1:3]))[1:3]))


def test_legacy_pub_and_cite_head_recipe(svc):
    cited = run(svc, "cite pub_legacy_nope:L1 legacy_pub_old:L1-L2")
    tag = cited[2].split("\t")[1]
    assert tag.startswith("{src:legacy_pub_old:L1-L2 ")
    assert check(svc, tag)[1].split("\t")[1] == "yes"
    assert check(svc, '{src:legacy_pub_old:L2 "collapse of cod stocks"}')[1].split("\t")[1] == "yes"
    assert len(run(svc, "passages carbon --top 9 | head 5 | cite -")) >= 2


ABSTRACT = ("Carbon budgets shrink every year. " + "Utilities that delay fleet turnover face stranded assets. " * 40
            + "We conclude that early retirement is cheapest.")


def test_abstract_source_read_and_check(svc, tmp_path):
    con = duckdb.connect(str(tmp_path / "corpus.duckdb"))
    try:
        con.execute("UPDATE publications SET abstract = ? WHERE publication_id = 'pub_rev_a'", [ABSTRACT])
    finally:
        con.close()
    out = run(svc, "read pub_rev_a:abstract")
    body = [ln.split("\t") for ln in out[1:] if not ln.startswith("# ")]
    assert out[0] == "part\ttext" and len(body) >= 2 and all(len(t) <= 1500 for _, t in body)
    assert " ".join(t for _, t in body) == " ".join(ABSTRACT.split())          # the whole abstract, no cut
    assert any('tag as {src:pub_rev_a:abstract "quote"}' in ln for ln in out)
    good = '{src:pub_rev_a:abstract "Utilities that delay fleet turnover face stranded assets"}'
    bad = '{src:pub_rev_a:abstract "utilities love stranded assets forever"}'
    res = check(svc, good + "\n\n" + bad)
    assert res[1].split("\t")[1] == "yes" and res[2].split("\t")[1:] == ["no", "quote not found"]
    assert run(svc, "cite pub_rev_a:abstract")[1] == "pub_rev_a:abstract\t{src:pub_rev_a:abstract}"
    assert "has no abstract" in " ".join(run(svc, "read legacy_pub_old:abstract"))


def test_cite_piped_from_read(svc):
    out = run(svc, "read pub_rev_a:L2-L4 | cite -")
    assert out[0] == "src\ttag" and out[1].startswith("pub_rev_a:L2-L4\t{src:pub_rev_a:L2-L4 ")
    assert check(svc, out[1].split("\t")[1])[1].split("\t")[1] == "yes"
    err = " ".join(run(svc, "sql 'select publication_id from papers' | cite -"))
    assert "cite: piped table has no src column; use cite PUB:L12-L14" in err


def test_column_alias_and_unknown_column_message(svc):
    ok = run(svc, "sql 'select publication_id, year from papers' | where \"id == 'pub_rev_a'\" | cols id")
    assert ok[0] == "publication_id" and ok[1] == "pub_rev_a"
    assert run(svc, "search carbon | sort publication_id")[0].startswith("id\t")          # id <-> publication_id, silent
    for stage in ("sort", "count_by", "unique"):
        err = " ".join(run(svc, f"search carbon | {stage} cited_id"))
        assert f"{stage}: unknown column 'cited_id'; columns: id," in err
    for expr in ("zz > 1", "r.zz > 1"):
        assert "where: unknown column 'zz'; columns: id," in " ".join(run(svc, f"search carbon | where '{expr}'"))
    assert "cols: unknown column 'zz'; columns: " in " ".join(run(svc, "search carbon | cols zz"))
    assert "ids: unknown column 'zz'; columns: " in " ".join(run(svc, "search carbon | ids zz"))

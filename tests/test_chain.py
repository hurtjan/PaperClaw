import pytest

from paperclaw_mcp import chain as C
from paperclaw_mcp.chain import ChainError, apply_chain

H = ["src", "page", "text", "value"]
ROWS = [
    ("S1", 3, "Scope 1 emissions", "12,300"),
    ("S2", 10, "Scope 2 market-based", "1.2 Mio"),
    ("S3", 10, "Draft note", "(450)"),
    ("S4", 55, "Scope 3 upstream", "n/a"),
    ("S5", 60, "scope 3 downstream", "2.000"),
]


def run(chain, rows=ROWS, header=H):
    h, r = apply_chain(chain, list(header), [list(x) for x in rows])
    return h, [tuple(x) for x in r]


def col(chain, rows=ROWS, header=H, i=0):
    return [r[i] for r in run(chain, rows, header)[1]]


# --- steps ---------------------------------------------------------------------

def test_empty_chain_passthrough():
    assert run("") == (H, ROWS)


def test_slices_and_index():
    assert col("[:2]") == ["S1", "S2"]
    assert col("[-2:]") == ["S4", "S5"]
    assert col("[::2]") == ["S1", "S3", "S5"]
    assert col("[1:3]") == ["S2", "S3"]
    assert col("head(2)[1:]") == ["S2"]
    assert col("[0]") == ["S1"]
    assert col("[-1]") == ["S5"]


def test_head_tail():
    assert col("head(2)") == ["S1", "S2"]
    assert col("tail(2)") == ["S4", "S5"]
    assert col("tail(0)") == []
    assert len(run("head()")[1]) == 5


def test_grep_variants():
    assert col("grep('Scope')") == ["S1", "S2", "S4"]
    assert col("grep('scope', i=True)") == ["S1", "S2", "S4", "S5"]
    assert col("grep('scope', i=True, v=True)") == ["S3"]
    assert col("grep('S1|S5')") == ["S1", "S5"]
    assert col("grep('^S2', col='src')") == ["S2"]
    assert col("grep('^10$', col=2)") == ["S2", "S3"]
    assert col("grep('3\\tScope')") == ["S1"]      # tab-joined fields
    assert col("grep(pattern='Draft')") == ["S3"]


def test_grep_bad_regex_and_col():
    with pytest.raises(ChainError, match="regex"):
        run("grep('(')")
    with pytest.raises(ChainError, match="Columns"):
        run("grep('x', col='nope')")


def test_count():
    assert run("count()") == (["n"], [(5,)])
    assert run("grep('zzz').count()") == (["n"], [(0,)])


def test_cols():
    h, rows = run("cols('page', 1)[:1]")
    assert h == ["page", "src"] and rows == [(3, "S1")]
    with pytest.raises(ChainError):
        run("cols('nope')")
    with pytest.raises(ChainError):
        run("cols(9)")
    with pytest.raises(ChainError):
        run("cols()")


def test_width():
    h, rows = run("width(8)[:2]")
    assert rows[0][2] == "Scope..."
    assert all(len(f) <= 8 for r in rows for f in r if isinstance(f, str))
    assert rows[0][1] == 3                          # ints untouched
    assert run("width(2)[:1]")[1][0][2] == "Sc"
    with pytest.raises(ChainError):
        run("width(0)")


def test_where():
    assert col("where(r.page > 50)") == ["S4", "S5"]
    assert col("where(r.page > 50 and 'Scope 3' in r.text)") == ["S4"]
    assert col("where(r.page == 10 or r.src == 'S1')") == ["S1", "S2", "S3"]
    assert col("where(not r.page < 50)") == ["S4", "S5"]
    assert col("where(r[2] >= 10 and r[2] <= 55)") == ["S2", "S3", "S4"]
    assert col("where('scope' in lower(r.text))") == ["S1", "S2", "S4", "S5"]
    assert col("where(upper(r.src) == 'S1')") == ["S1"]
    assert col("where(r.src not in ('S1', 'S2'))") == ["S3", "S4", "S5"]
    assert col("where(r.page * 2 - 1 > 100)") == ["S4", "S5"]
    assert col("where(len(r.text) < 11)") == ["S3"]
    assert col("where(1 < r.page < 11)") == ["S1", "S2", "S3"]


def test_where_num():
    assert col("where(num(r.value) > 1000)") == ["S1", "S2", "S5"]
    assert col("where(num(r.value) < 0)") == ["S3"]
    # unreadable value: None compares False in both directions, never crashes
    assert "S4" not in col("where(num(r.value) > 0)")
    assert "S4" not in col("where(num(r.value) < 1e99)")
    assert col("where(num(r.value) / num(r.page) > 1000)") == ["S1", "S2"]
    assert col("where(r.value > 1000)") == ["S1", "S2", "S5"]   # text side read as number


def test_where_division_by_zero_drops_row():
    assert col("where(1 / (r.page - 3) > 0)") == ["S2", "S3", "S4", "S5"]


def test_sort():
    assert col("sort('page')") == ["S1", "S2", "S3", "S4", "S5"]
    assert col("sort('-page')") == ["S5", "S4", "S2", "S3", "S1"]   # stable on ties
    assert col("sort(-num(r.value))") == ["S2", "S1", "S5", "S3", "S4"]  # unreadable last
    assert col("sort(num(r.value))") == ["S3", "S5", "S1", "S2", "S4"]
    assert col("sort('text')[:1]") == ["S3"]
    with pytest.raises(ChainError, match="Columns"):
        run("sort('nope')")


def test_sort_missing_field_goes_last():
    rows = [("a", 2), ("b",), ("c", 1)]
    assert col("sort(r[2])", rows, ["x", "y"]) == ["c", "a", "b"]


def test_unique_and_count_by():
    assert col("unique('page')") == ["S1", "S2", "S4", "S5"]
    assert run("count_by('page')") == (["page", "n"], [(3, 1), (10, 2), (55, 1), (60, 1)])
    h, rows = run("count_by('page').sort('-n')[:1]")
    assert rows == [(10, 2)]
    assert run("count_by(2)")[0] == ["page", "n"]
    with pytest.raises(ChainError):
        run("unique('nope')")


def test_combined():
    h, rows = run("grep('scope', i=True).where(r.page > 5).sort('-page').cols('src', 'page')[:2]")
    assert h == ["src", "page"] and rows == [("S5", 60), ("S4", 55)]
    assert col("[:4].grep('Scope').count()") == [3]
    assert col("grep('Scope 2|Draft').count_by('page').sort('-n')[:1]") == [10]


def test_bare_first_call_and_leading_slice():
    assert col("grep('S1')") == ["S1"]
    assert col("  [:1]  ") == ["S1"]


def test_registry_plugin():

    seen = []

    def twice(columns, rows, args, context):
        seen.append((args, context))
        return columns, rows * 2

    C.register_step("twice_test", twice)

    try:
        assert len(run("twice_test()")[1]) == 10
        assert apply_chain("twice_test(1, 'a')", H, [list(r) for r in ROWS], "CTX")
        assert seen[-1] == ([1, "a"], "CTX")
    finally:
        del C.STEPS["twice_test"]


def test_bad_arguments():
    for bad in ("head('x')", "head(1, 2, 3)", "grep()", "grep(1)", "count(5)", "tail(i=1)"):
        with pytest.raises(ChainError):
            run(bad)


# --- missing fields ----------------------------------------------------------------

def test_missing_index_skips_row():
    rows = [("a", 1, "x"), ("b",), ("c", 3, "z")]
    h = ["x", "y", "z"]
    assert col("where(r[2] > 0)", rows, h) == ["a", "c"]
    assert col("where(r.y > 0)", rows, h) == ["a", "c"]
    assert col("where(r[3] == 'z')", rows, h) == ["c"]
    assert col("grep('1', col='y')", rows, h) == ["a"]
    assert col("unique('z')", rows, h) == ["a", "c"]


def test_unknown_column_is_an_error_with_hint():
    with pytest.raises(ChainError, match="Columns: src, page"):
        run("where(r.nope > 1)")


# --- rejected constructs -------------------------------------------------------------

@pytest.mark.parametrize("bad", [
    "().__class__.__subclasses__()",
    "__import__('os').system('x')",
    "where(r.__dict__)",
    "where(r.__class__ == 1)",
    "[x for x in r]",
    "where([x for x in r])",
    "where((x for x in r))",
    "lambda: 1",
    "where(lambda: 1)",
    "sort(lambda r: r)",
    "open('/etc/passwd')",
    "where(open('f'))",
    "where(eval('1'))",
    "where(exec('1'))",
    "where(compile('1', 'x', 'eval'))",
    "where(getattr(r, 'x'))",
    "where(str(r.page))",
    "where(print(1))",
    "import os",
    "__builtins__",
    "grep('x').__class__",
    "grep('x').__len__()",
    "grep(*['x'])",
    "where(*r)",
    "grep(**{'i': 1})",
    "where(r.text.upper())",
    "where(r.page.real)",
    "where(r)",
    "where(os)",
    "where(r['page'] > 1)",
    "where(r[0] > 1)",
    "where(r[1:2] > 1)",
    "where(r[-1] > 1)",
    "where(r[x] > 1)",
    "where(x := 1)",
    "where(r.page is None)",
    "where(r.page ** 2)",
    "where([r.page, 2])",
    "where([[1], 2])",
    "where({1: 2})",
    "where(None)",
    "where(True)",
    "where(1 if r.page else 2)",
    "where(f'{r.page}')",
    "where(b'x')",
    "where(r.page // 2)",
    "where(~r.page)",
    "head(r.page)",
    "grep(num('1'))",
    "head(1) + head(2)",
    "head(1); head(2)",
    "[1, 2]",
    "[x for x in r][:1]",
    "5",
    "'abc'",
    "foo",
    "foo.head(1)",
    "head(1).foo",
    "head(1)[1:2, 3]",
    "head(1)['a']",
    "nosuchstep()",
    "context(3)",
    "ROOT.head(1)",
    "cols(__x)",
    "head(__x=1)",
    "where(",
    "head(1)\nhead(2)",
    "x" * 3000,
])
def test_rejected(bad):
    with pytest.raises(ChainError):
        run(bad)


def test_error_messages_have_hints():
    with pytest.raises(ChainError, match="Steps:"):
        run("open('x')")
    with pytest.raises(ChainError, match="comprehensions"):
        run("[x for x in r]")
    with pytest.raises(ChainError, match="__"):
        run("().__class__.__subclasses__()")


def test_no_eval_in_source():
    import re
    from pathlib import Path

    
    src = Path(C.__file__).read_text(encoding="utf-8")
    assert not re.search(r"(?<![.\w])(eval|exec|compile)\(", src)


# --- hardening (verifier findings) -----------------------------------------------------

def test_catastrophic_regex_finishes_fast():
    import time
    rows = [("a" * 32 + "!",)] * 3
    for pat in ("(a+)+$", "(a|aa)+$", "(a*)*b"):
        t0 = time.monotonic()
        try:
            assert run(f"grep('{pat}')", rows, ["text"])[1] == []
        except ChainError as e:
            assert "too slow" in str(e)
        assert time.monotonic() - t0 < 5


def test_regex_timeout_gives_chain_error(monkeypatch):
    monkeypatch.setattr(C, "REGEX_BUDGET", 0.0)
    with pytest.raises(ChainError, match="too slow"):
        run("grep('S1')")


def test_regex_budget_is_per_chain_and_normal_grep_unaffected():
    assert col("grep('S[12]')") == ["S1", "S2"]
    assert col("grep('S1').grep('S1')") == ["S1"]


def test_string_multiplication_blocked():
    for bad in ("where('a' * 1000 * 1000 * 100 == 1)", "where(3 * 'a' == 1)",
                "where(r.text * 3 == 'a')"):
        with pytest.raises(ChainError, match="string"):
            run(bad)


def test_string_concat_capped(monkeypatch):
    monkeypatch.setattr(C, "MAX_STR", 5)
    with pytest.raises(ChainError, match="longer"):
        run("where('abcd' + 'efgh' == 'a')")
    # small concatenation still works
    assert col("where(r.src + r.src == 'S1S1')") == ["S1"]


def test_none_cells_do_not_crash():
    rows = [["a", None], ["b", 5], ["c", "{\"k\": 1}"]]
    h = ["x", "y"]
    assert col("where(r.y > 1)", rows, h) == ["b"]
    assert col("sort(r.y)", rows, h)[0] == "b"
    assert col("grep('k')", rows, h) == ["c"]
    assert col("where(num(r.y) > 1)", rows, h) == ["b"]
    assert col("where(len(r.y) == 0)", rows, h) == ["a"]
    assert col("unique('y').count()", rows, h) == [3]
    assert tuple(run("count_by('y')", rows, h)[1][0]) == (None, 1)


def test_list_literal_in():
    assert col("where(r.src in ['S1', 'S5'])") == ["S1", "S5"]
    assert col("where(r.page not in [10, 3])") == ["S4", "S5"]
    assert col("where(r.src in [])") == []

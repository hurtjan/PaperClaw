"""Session state (query v2 P4): read/search logs per key, unread/progress/searches, start + pruning. Tmp corpus only."""
from __future__ import annotations

import os
import time

import pytest

from paperclaw_mcp import cli, engine, server
from paperclaw_mcp.query import QueryService

from test_search_index import add

TEXT = "\n".join(f"[L{i}] line {i} carbon" for i in range(1, 41)) + "\n"


@pytest.fixture
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.delenv("PAPERCLAW_OVERFLOW_DIR", raising=False)
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.delenv("PAPERCLAW_SEARCH_DATABASE", raising=False)
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(tmp_path / "corpus.duckdb"))
    add(tmp_path, "rev_a", "Carbon budgets", TEXT, [])
    return QueryService(tmp_path / "corpus.duckdb")


def run(svc, script, key="K"):
    return engine.run_script(script, key, svc).splitlines()


def test_read_log_unread_progress_and_isolation(svc):
    run(svc, "read pub_rev_a:L1-L10")
    run(svc, "context pub_rev_a:L22 -n 3")                      # shows L19-L25
    run(svc, "read pub_rev_a:L20-L25")
    out = run(svc, "unread pub_rev_a")
    assert out[1] == "pub_rev_a\tL11-L18, L26-L40\t23\t40", out
    prog = run(svc, "progress")
    assert prog[0].startswith("publication_id\tn_lines\tn_read\tpct")
    assert prog[1].split("\t")[:4] == ["pub_rev_a", "40", "17", "42"]
    assert run(svc, "progress pub_rev_a")[1].split("\t")[2] == "17"
    other = run(svc, "unread pub_rev_a", key="other")
    assert other[1] == "pub_rev_a\tL1-L40\t40\t40"
    assert len(run(svc, "progress", key="other")) == 1          # header only


def test_search_log_start_prune_and_mcp(svc, tmp_path):
    assert cli.main(["index"]) == 0
    run(svc, "passages carbon")
    run(svc, "search carbon")
    lines = run(svc, "searches")
    assert lines[0] == "ts\tcmd\tquery\tn_hits\ttop_ids" and len(lines) == 3
    assert lines[1].split("\t")[1:3] == ["search", "carbon"] and lines[2].split("\t")[1] == "passages"
    assert len(run(svc, "searches --last 1")) == 2

    root = tmp_path / "tmp" / "paperclaw"
    run(svc, "read pub_rev_a:L1", key="default")
    stale = root / "qdeadbeef"
    stale.mkdir(parents=True)
    (stale / "meta.json").write_text('{"label": "", "created": "2020-01-01T00:00:00Z"}')
    old = time.time() - 8 * 86400
    for p in (stale / "meta.json", stale):
        os.utime(p, (old, old))
    for p in (root / "default" / "reads.tsv", root / "default"):
        os.utime(p, (old, old))
    out = run(svc, "start --label 'my work'")
    key = out[1].split("\t")[0]
    assert out[0] == "key\tlabel" and key.startswith("q") and len(key) == 9 and out[1].endswith("my work")
    assert f"pass key={key}" in out[-1]
    assert (root / key / "meta.json").is_file() and not stale.exists() and (root / "default").is_dir()

    tool = server.query_server()._tool_manager.get_tool("start").fn
    assert tool("lbl").splitlines()[0] == "key\tlabel"
    assert any(d.name != key and d.name.startswith("q") for d in root.iterdir())


def test_unwritable_session_dir_does_not_fail_read(svc, tmp_path):
    (tmp_path / "tmp").mkdir(exist_ok=True)
    (tmp_path / "tmp" / "paperclaw").write_text("a file, not a directory")
    out = run(svc, "read pub_rev_a:L1-L2")
    assert out[1] == "L1\tline 1 carbon" and not any(ln.startswith("# error") for ln in out)


def test_start_keeps_the_callers_key_and_prunes_others(svc, tmp_path):
    root = tmp_path / "tmp" / "paperclaw"
    old = time.time() - 30 * 86400
    for name in ("kC", "kOld"):
        (root / name).mkdir(parents=True)
        os.utime(root / name, (old, old))
    out = run(svc, "start --label x", key="kC")
    assert out[0] == "key\tlabel"
    assert (root / "kC").is_dir() and not (root / "kOld").exists()

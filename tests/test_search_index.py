"""Full-text sidecar: build, ranked search / passages / outline / read / context / section through `run`, stale detection,
fallback without an index, `paperclaw index` refused inside run. Tmp corpus only (never data/*.duckdb)."""
from __future__ import annotations

import json

import pytest

from paperclaw_mcp import cli, engine, search_index
from paperclaw_mcp.commands import REGISTRY
from paperclaw_mcp.query import QueryService

from test_corpus_finalization import _write
from test_finalize_links import _finalize, _paper

TEXT_A = "\n".join(f"[L{i}] {t}" for i, t in enumerate([
    "Carbon budgets for stranded assets", "Introduction", "The remaining carbon budget is small.",
    "Methods", "We fit a model of fleet turnover.", "Results", "Stranded assets reach trillions.", "Conclusion"], 1)) + "\n"
TEXT_B = "[L1] Fisheries paper\n[L2] Cod stocks collapsed in the north sea.\n[L3] Nothing about money.\n"


@pytest.fixture
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.delenv("PAPERCLAW_SEARCH_DATABASE", raising=False)
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(tmp_path / "corpus.duckdb"))
    add(tmp_path, "rev_a", "Carbon budgets", TEXT_A, [("sec_intro", "Intro", 1, ["L2", "L3"]), ("sec_res", "Results", 1, ["L6", "L7"])])
    return QueryService(tmp_path / "corpus.duckdb")


def add(tmp_path, rev, title, text, sections):
    _paper(tmp_path, rev, title=title)
    art = tmp_path / "artifacts" / rev
    s = json.loads((art / "structure.records.json").read_text())
    s["sections"] = [{"section_id": i, "heading": h, "role": "body", "level": lv, "source_units": u} for i, h, lv, u in sections]
    _write(art, "structure.records.json", s)
    (art / "normalized.txt").write_text(text, encoding="utf-8")
    _finalize(tmp_path, rev)


def run(svc, script):
    return engine.run_script(script, "k", svc).splitlines()


def test_ranked_search_passages_and_navigation(svc, tmp_path):
    assert run(svc, "search carbon")[0].split("\t")[-1] == "title"           # no sidecar: today's columns
    assert run(svc, "passages 'carbon budget'")[-1].startswith("# index missing")
    assert cli.main(["index"]) == 0
    assert (tmp_path / "search.duckdb").is_file() and not (tmp_path / "search.duckdb.tmp").exists()

    assert run(svc, "search carbon")[0].endswith("\tscore")
    out = run(svc, "passages 'remaining budget' --top 3")
    assert out[0] == "id\tsrc\tsection\theading\tsnippet\tscore"
    assert out[1].startswith("pub_rev_a\tpub_rev_a:L3\tsec_intro\tIntro\tThe remaining carbon budget")
    add(tmp_path, "rev_b", "Fisheries", TEXT_B, [])
    assert run(svc, "passages 'carbon budget'")[-1].startswith("# index stale")      # new paper -> stale, still answers
    assert cli.main(["index"]) == 0
    assert all("rev_b" not in ln for ln in run(svc, "passages stranded --in pub_rev_a"))
    assert [ln.split("\t")[0] for ln in run(svc, "passages cod stocks")[1:]] == ["pub_rev_b"]
    by_pub = run(svc, "passages assets --by-pub")
    assert by_pub[0].endswith("\tscore\thits") and by_pub[1].endswith("\t2") and len(by_pub) == 2
    assert run(svc, "passages assets --count")[1].startswith("pub_rev_a\t2\t")

    assert run(svc, "outline pub_rev_a") == ["section_id\tlevel\theading\tlines\tn_lines", "sec_intro\t1\tIntro\tL2-L3\t2",
                                             "sec_res\t1\tResults\tL6-L7\t2"]
    out = run(svc, "read pub_rev_a:L2 --lines 2")
    assert out[:3] == ["line\ttext", "L2\tIntroduction", "L3\tThe remaining carbon budget is small."]
    assert "# next: read pub_rev_a:L4" in out
    assert run(svc, "read pub_rev_a:L7-L8")[1:] == ["L7\tStranded assets reach trillions.", "L8\tConclusion",
                                                    "# pub_rev_a: 8 lines, source pipeline, revision rev_a"]
    ctx = run(svc, "context pub_rev_a:L5 -n 1")
    assert [ln.split("\t")[0] for ln in ctx[1:4]] == ["L4", "L5", "L6"] and "# center L5" in ctx
    assert run(svc, "section pub_rev_a sec_res")[1:3] == ["L6\tResults", "L7\tStranded assets reach trillions."]
    assert run(svc, "read pub_rev_a:Ssec_intro")[1] == "L2\tIntroduction"
    # the guide recipe: passages -> ids -> summaries
    assert run(svc, 'passages "carbon budget" --top 5 | ids | summaries -')[0].startswith("scope\t")
    assert run(svc, "passages assets --top 1 | ids src | read -")[1].startswith("L")
    assert any("not allowed" in ln or "unknown command" in ln for ln in run(svc, "index"))
    assert any("unknown command" in ln for ln in run(svc, "paperclaw index"))


def test_parse_src_and_registry():
    assert search_index.parse_src("p")["start"] is None
    assert search_index.parse_src("p:L12-L30")["end"] == 30
    assert search_index.parse_src("p:Ssec_1")["section_id"] == "sec_1"
    with pytest.raises(ValueError):
        search_index.parse_src("p:xyz")
    assert {"passages", "outline", "read", "context", "section"} <= set(REGISTRY)


def test_locator_guards_outline_note_and_section_locator(svc, tmp_path):
    add(tmp_path, "rev_b", "Fisheries", TEXT_B, [])                       # a paper with no sections stored
    assert any("start at L1" in ln for ln in run(svc, "read pub_rev_a:L0"))
    assert any("start at L1" in ln for ln in run(svc, "read pub_rev_a:L0-L5"))
    assert any("no sections stored for pub_rev_b" in ln for ln in run(svc, "outline pub_rev_b"))
    assert run(svc, "section pub_rev_a:Ssec_res") == run(svc, "section pub_rev_a sec_res")
    assert any("unknown section: bogus" in ln for ln in run(svc, "section pub_rev_a:Sbogus"))
    assert any("section needs" in ln for ln in run(svc, "section pub_rev_a"))
    assert any("unknown section" in ln for ln in run(svc, "read pub_rev_a:Sbogus"))
    assert any("no stored text" in ln for ln in run(svc, "read nope:L1"))


"""CLI golden parity: every subcommand with its main flags prints the same TSV/JSON before and after the registry refactor.
Record with PAPERCLAW_WRITE_GOLDEN=1 (only when the output is meant to change)."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from paperclaw_mcp import cli

GOLDEN = Path(__file__).parent / "fixtures" / "cli_golden.json"

CASES = [
    ["schema", "--py", 'where(r.kind == "table")[:3]'],
    ["sql", "SELECT publication_id, state FROM publications ORDER BY 1"],
    ["sql", "SELECT publication_id, state FROM publications ORDER BY 1", "--json", "--max-rows", "1"],
    ["sql", "SELECT publication_id FROM publications ORDER BY 1", "--py", "[:1]"],
    ["sql", "DROP TABLE publications"],
    ["search", "target"], ["search", "target", "rev", "--limit", "5", "--json"], ["search", "target", "--no-stubs"],
    ["search", "target", "--py", 'cols("id")'],
    ["pub", "pub_rev_1"], ["pub", "pub_target", "--json"], ["pub", "nope"], ["pub", "pub_target", "--py", 'cols("title")'],
    ["citations", "pub_rev_1"], ["citations", "pub_rev_1", "--json"],
    ["refs", "pub_rev_1"], ["refs", "pub_rev_1", "--contexts"], ["refs", "pub_rev_1", "--contexts", "--json"],
    ["cited-by", "pub_target"], ["cited-by", "pub_target", "--contexts"], ["cited-by", "pub_target", "--contexts", "--with-contexts-only"],
    ["cited-by", "pub_target", "--printed-only", "--json"], ["cited-by", "pub_target", "--no-s2", "--limit", "1", "--offset", "0"],
    ["rank"], ["rank", "pub_rev_1", "--limit", "3"], ["rank", "pub_target", "--reverse", "--no-stubs", "--json"],
    ["related", "pub_rev_1"], ["related", "pub_rev_1", "--method", "coupling", "--no-s2", "--limit", "5"],
    ["summaries", "pub_rev_1"], ["summaries", "pub_rev_1", "--json"], ["analysis", "pub_rev_1"], ["analysis", "pub_rev_1", "--kind", "x"],
    ["text", "pub_rev_1"], ["text", "pub_rev_1", "--lines", "L1-L2"], ["text", "pub_rev_1", "--json"],
    ["text", "pub_rev_1", "--lines", "1", "--section", "s"],
]


def _store(con, publication_id, revision_id, text):
    from paperclaw_mcp.corpus import store_publication_text

    store_publication_text(con, publication_id, revision_id, "primary", "pipeline", None, text)


def _corpus(tmp_path: Path):
    from test_citation_contexts import _finalized

    service = _finalized(tmp_path)
    with service.store._connection() as con:
        con.execute("INSERT INTO publications (publication_id, representative_revision_id, title, authors, year, state, manifest) "
                    "VALUES ('pub_target', 'rev_t', 'Target', '[]', 2020, 'ready', '{}')")
        con.execute("INSERT INTO reference_links(link_id, reference_id, publication_id, method, origin, confidence, status) "
                    "VALUES ('l1', 'ref_1', 'pub_target', 'doi', 'auto', 'exact', 'accepted')")
        _store(con, "pub_rev_1", "rev_1", "".join(f"[L{i}] line {i} x\n" for i in range(1, 8)))
    return service


def test_cli_output_matches_golden(tmp_path, monkeypatch, capsys):
    service = _corpus(tmp_path)
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(service.path))
    got = {}
    for argv in CASES:
        rc = cli.main(list(argv))
        cap = capsys.readouterr()
        got[" ".join(argv)] = {"rc": rc, "out": cap.out, "err": cap.err.replace(str(tmp_path), "<tmp>")}
    if os.environ.get("PAPERCLAW_WRITE_GOLDEN"):
        GOLDEN.write_text(json.dumps(got, indent=1, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
        pytest.skip("golden recorded")
    assert got == json.loads(GOLDEN.read_text(encoding="utf-8"))

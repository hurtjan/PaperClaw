import asyncio

from paperclaw_mcp import server as srv
from test_query_service import _corpus


def test_query_tools_return_one_compact_text_and_no_structured_content(tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    _corpus(tmp_path / "data" / "corpus.duckdb")
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    s = srv.query_server()
    assert {t.name for t in asyncio.run(s.list_tools())} == {"guide", "run", "start"}
    for name, args in (("guide", {}), ("run", {"script": "search wind"}), ("start", {})):
        result = asyncio.run(s.call_tool(name, args))
        assert not isinstance(result, tuple)
        assert len(result) == 1 and isinstance(result[0].text, str)
    rows = asyncio.run(s.call_tool("run", {"script": "search wind"}))[0].text.splitlines()
    assert rows[0].startswith("id\t") or "\t" in rows[0]
    assert rows[1].startswith("pub_1\t") and len(rows) == 2

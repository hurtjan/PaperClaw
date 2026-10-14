import asyncio
import json

from paperclaw_mcp import server as srv
from test_query_service import _corpus


def test_query_tools_return_one_compact_text_and_no_structured_content(tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    _corpus(tmp_path / "data" / "corpus.duckdb")
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    s = srv.query_server()
    result = asyncio.run(s.call_tool("search", {"query": ["wind", "nomatch"]}))
    assert not isinstance(result, tuple)
    assert len(result) == 1
    data = json.loads(result[0].text)
    assert data["rows"][0][0] == "pub_1" and data["total"] == 1
    assert "\n" not in result[0].text and ", " not in result[0].text.replace("Wind Systems", "")

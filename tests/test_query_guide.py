import asyncio
from importlib.resources import files

from paperclaw_mcp import server as srv


def _guide_text() -> str:
    return files("paperclaw_mcp").joinpath("prompts", "query.md").read_text(encoding="utf-8")


def _server(tmp_path, monkeypatch):
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    return srv.query_server()


def test_guide_tool_returns_packaged_markdown(tmp_path, monkeypatch):
    s = _server(tmp_path, monkeypatch)
    result = asyncio.run(s.call_tool("guide", {}))
    text = "".join(getattr(c, "text", "") for c in (result[0] if isinstance(result, tuple) else result))
    assert text.strip() == _guide_text().strip()


def test_instructions_equal_guide(tmp_path, monkeypatch):
    assert _server(tmp_path, monkeypatch).instructions == _guide_text()


def test_guide_mentions_every_tool(tmp_path, monkeypatch):
    s = _server(tmp_path, monkeypatch)
    names = [t.name for t in asyncio.run(s.list_tools())]
    assert "guide" in names
    text = _guide_text()
    for name in names:
        assert f"`{name}(" in text, name

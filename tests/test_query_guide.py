import asyncio
import json

from paperclaw_mcp import server as srv
from paperclaw_mcp.commands import REGISTRY
from paperclaw_mcp.corpus import CorpusStore
from paperclaw_mcp.guide import guide_text, topics


def _server(tmp_path, monkeypatch):
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    return srv.query_server()


def test_guide_tool_returns_brief_and_topics(tmp_path, monkeypatch):
    s = _server(tmp_path, monkeypatch)

    def call(args):
        result = asyncio.run(s.call_tool("guide", args))
        return "".join(getattr(c, "text", "") for c in (result[0] if isinstance(result, tuple) else result))
    assert call({}).strip() == guide_text().strip()
    assert call({"topic": "graph"}).strip() == guide_text("graph").strip()
    assert call({"topic": "nope"}).startswith("unknown topic nope; topics: commands")


def test_instructions_point_to_guide(tmp_path, monkeypatch):
    ins = _server(tmp_path, monkeypatch).instructions
    assert "call the `guide` tool first" in ins.lower() and len(ins.splitlines()) <= 6
    assert "key" in ins and "ask the user" in ins


def test_guide_mentions_every_tool(tmp_path, monkeypatch):
    names = [t.name for t in asyncio.run(_server(tmp_path, monkeypatch).list_tools())]
    assert sorted(names) == ["guide", "run", "start"]
    for name in names:
        assert f"`{name}(" in guide_text(), name


def test_brief_cap_and_topics_resolve():
    brief = guide_text()
    assert len(brief.splitlines()) <= 60 and len(brief) <= 6000
    assert "## topic" not in brief
    for t in topics():
        assert f"`guide(\"<topic>\")`" in brief and t in brief
        assert guide_text(t).startswith(f"## topic: {t}")
    assert set(topics()) == {"commands", "graph", "text", "sql", "chains", "ids", "session", "cite"}


def test_commands_topic_lists_every_registry_command():
    text = guide_text("commands")
    assert "{{COMMANDS}}" not in text
    for name, cmd in REGISTRY.items():
        assert f"| `{name}` |" in text, name
        assert all(c in text for c in list(cmd.columns)[:1])
    assert "`--lines X`" not in text and "[--limit X]" in text


def _content_text(result) -> str:
    if isinstance(result, tuple):
        blocks, structured = result
        assert not structured, structured
    else:
        blocks = result
    return "".join(getattr(b, "text", "") for b in blocks)


def test_coordinator_and_query_tools_return_plain_json_text(tmp_path, monkeypatch):
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    (tmp_path / "data").mkdir()
    with CorpusStore(tmp_path / "data" / "corpus.duckdb")._connection():
        pass
    coordinator = _content_text(asyncio.run(srv.coordinator_server().call_tool("ingest_status", {})))
    assert coordinator.startswith("{") and "structuredContent" not in coordinator
    assert set(json.loads(coordinator)) != {"result"}
    query = srv.query_server()
    for name, args in (("guide", {}), ("run", {"script": "search wind"}), ("start", {})):
        text = _content_text(asyncio.run(query.call_tool(name, args)))
        assert text and "structuredContent" not in text and not text.startswith('{"result"')


def test_run_tool_description_covers_registry():
    import asyncio
    from paperclaw_mcp import server
    from paperclaw_mcp.commands import REGISTRY

    tools = asyncio.run(server.query_server().list_tools())
    desc = next(t.description for t in tools if t.name == "run")
    assert [n for n in REGISTRY if n not in desc] == []

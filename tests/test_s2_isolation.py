"""The query path has no S2 network path; S2 is reachable only from s2_fetch / scripts/s2_fetch.py."""
from __future__ import annotations

import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest

from paperclaw_mcp.query import QueryService

from s2_helpers import body, make_service, paper, seed


def test_query_tools_never_open_a_connection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = seed(tmp_path)
    service, _ = make_service(tmp_path, lambda r: [paper("S2A", "Alpha Study of Things", doi="10.1001/a") for _ in body(r)["ids"]] if "batch" in r.full_url else 404)
    service.run("resolve")

    def forbidden(*args, **kwargs):
        raise AssertionError("network used by a query tool")

    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    monkeypatch.setattr("socket.socket.connect", forbidden)
    query = QueryService(store.path)
    query.schema()
    query.search("Alpha")
    assert query.publication("pub_a")["external"]["s2"]["s2_id"] == "S2A"
    query.cited_by("pub_a")
    query.references("pub_c")
    query.citations("pub_c")
    query.summaries("pub_a")
    query.analysis("pub_a")
    query.sql("SELECT * FROM s2_records")


def test_importing_servers_does_not_load_the_s2_client() -> None:
    code = (
        "import sys; import paperclaw_mcp.query, paperclaw_mcp.server, paperclaw_mcp.service, paperclaw_mcp.corpus; "
        "assert 'paperclaw_mcp.s2' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_only_s2_and_its_entry_points_reference_s2() -> None:
    root = Path(__file__).resolve().parents[1] / "src" / "paperclaw_mcp"
    offenders = [
        p.name for p in root.glob("*.py")
        if p.name != "s2.py" and ("from .s2 " in p.read_text() or "import s2" in p.read_text())
    ]
    assert offenders == ["service_runs.py"]  # lazily, inside s2_fetch only
    text = (root / "service_runs.py").read_text()
    assert text.count("from .s2 import") == 1 and "def s2_fetch" in text
